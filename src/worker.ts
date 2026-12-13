import { mkdtemp, rename, rm } from "node:fs/promises";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import { setTimeout as delay } from "node:timers/promises";
import { config, prepareStorage } from "./config.ts";
import {
  claimJob, db, finishJob, priorities, reapExpiredJobs, renewLease, type Claim, type JobOutcome,
} from "./db.ts";
import { encode, MediaTimeout, rejectedMedia } from "./media.ts";
import { checkpointRendition, finalizeRendition } from "./rendition.ts";
import { encoderFingerprint, InvalidSegment } from "./segments.ts";
import { openSourceCache } from "./source-cache.ts";
import { downloadObject, uploadObject } from "./storage.ts";
import { StorageFailure } from "./storage-retry.ts";

let stopping = false;
const stop = () => { stopping = true; };
process.once("SIGINT", stop);
process.once("SIGTERM", stop);

function trackLease(claim: Claim, requestedAt: number) {
  const lease = new AbortController();
  const stopHeartbeat = new AbortController();
  let timer: NodeJS.Timeout;

  const setDeadline = (sentAt: number) => {
    clearTimeout(timer);
    // Count from the request, since network delay reduces the usable lease time.
    const remaining = sentAt + config.leaseMs - performance.now() - 250;
    if (remaining <= 0) {
      lease.abort();
    } else {
      timer = setTimeout(() => lease.abort(), remaining);
    }
  };
  setDeadline(requestedAt);

  const heartbeat = (async () => {
    while (!lease.signal.aborted) {
      try {
        await delay(config.heartbeatMs, undefined, { signal: stopHeartbeat.signal });
      } catch {
        break;
      }
      if (lease.signal.aborted) break;

      const sentAt = performance.now();
      try {
        if (!(await renewLease(claim))) {
          lease.abort();
        } else if (!stopHeartbeat.signal.aborted && !lease.signal.aborted) {
          setDeadline(sentAt);
        }
      } catch (error) {
        // A failed heartbeat does not extend the last confirmed deadline.
        console.error("Could not renew lease " + claim.id, error);
      }
    }
  })();

  return {
    signal: lease.signal,
    async close() {
      stopHeartbeat.abort();
      clearTimeout(timer);
      await heartbeat;
    },
  };
}

function outcomeForError(error: unknown, stage: string, input: string, output: string): JobOutcome {
  const failure = error as { code?: string | number; stderr?: string };
  const stderr = failure.stderr?.trim();
  if (error instanceof InvalidSegment) return { state: "failed", retryable: false, error: error.message };
  if (error instanceof MediaTimeout) return { state: "failed", retryable: true, error: error.message };
  if (error instanceof StorageFailure) return { state: "failed", retryable: error.retryable, error: error.message };
  if (failure.code === "ENOSPC" || failure.code === "EDQUOT" || /no space left|disk quota exceeded/i.test(stderr ?? "")) {
    return { state: "failed", retryable: true, error: "The worker ran out of conversion scratch space." };
  }
  const encoderRejectedMedia = (stage === "encoding" || stage === "checkpointing") && rejectedMedia(error);
  return {
    state: "failed",
    retryable: !encoderRejectedMedia,
    error: encoderRejectedMedia && stderr
      ? stderr.replaceAll(input, "(uploaded video)").replaceAll(output, "(MP4 output)").slice(0, 450)
      : "The worker could not finish " + stage + " the video.",
  };
}

const sourceCache = await openSourceCache(config.sourceCache.directory, config.sourceCache.maxBytes).catch((error: unknown) => {
  console.warn("Source cache unavailable. Using worker scratch space.", error);
  return undefined;
});

async function processJob(claim: Claim, requestedAt: number, fingerprint: string) {
  const lease = trackLease(claim, requestedAt);
  const attemptDeadline = AbortSignal.timeout(config.attemptTimeoutMs);
  const signal = AbortSignal.any([lease.signal, attemptDeadline]);
  let directory: string | undefined;
  let downloaded = "";
  let encoded = "";
  let input = claim.input_path;
  let stage = "preparing";
  console.log(
    "Claim " + claim.dispatch_number + " for " + claim.id + " attempt " + claim.attempt_count
    + " (" + priorities[claim.priority] + (claim.aged_dispatch ? ", overdue" : "") + ")",
  );

  try {
    let outcome: JobOutcome;
    try {
      signal.throwIfAborted();
      directory = await mkdtemp(join(config.paths.work, claim.id + "-"));
      downloaded = join(directory, "input");
      encoded = join(directory, "output.mp4");

      if (claim.storage_backend === "s3") {
        stage = "downloading";
        if (sourceCache) {
          input = await sourceCache.get(claim.input_path, downloaded, signal, claim.input_sha256);
        } else {
          input = downloaded;
          await downloadObject(claim.input_path, input, signal);
        }
      }

      if (claim.run_kind === "encode") {
        stage = "checkpointing";
        await checkpointRendition(claim, input, encoded, fingerprint, signal);
        return;
      }

      if (claim.run_kind === "assemble") {
        stage = "assembling";
        await finalizeRendition(claim, input, directory, encoded, signal);
      } else {
        stage = "encoding";
        await encode(input, encoded, signal, claim.target_height);
      }
      signal.throwIfAborted();

      stage = "publishing";
      let output: string;
      if (claim.storage_backend === "s3") {
        output = "outputs/" + claim.id + "/" + claim.lease_token + ".mp4";
        await uploadObject(output, encoded, "video/mp4", signal);
      } else {
        output = join(config.paths.outputs, claim.id + "-" + claim.lease_token + ".mp4");
        await rename(encoded, output);
      }
      signal.throwIfAborted();
      outcome = { state: "succeeded", output };
    } catch (error) {
      if (lease.signal.aborted) {
        console.log("Abandoned " + claim.id + " after losing its lease.");
        return;
      }
      console.error("Job " + claim.id + " failed during " + stage, error);
      const reason = attemptDeadline.aborted ? new MediaTimeout("The conversion attempt", config.attemptTimeoutMs) : error;
      outcome = outcomeForError(reason, stage, input, encoded);
    }

    if (lease.signal.aborted || !(await finishJob(claim, outcome))) {
      console.log("Discarded result from an expired claim for " + claim.id);
      return;
    }
    console.log("Recorded " + outcome.state + " for " + claim.id);
  } finally {
    await lease.close();
    if (directory) {
      try {
        await rm(directory, { recursive: true, force: true });
      } catch (error) {
        console.error("Could not clean up worker scratch space", error);
      }
    }
  }
}

try {
  await prepareStorage();
  const fingerprint = await encoderFingerprint();
  console.log(config.workerId + " started with one encoding slot.");
  while (!stopping) {
    try {
      await reapExpiredJobs();
      const requestedAt = performance.now();
      const job = await claimJob(fingerprint);
      if (job) {
        await processJob(job, requestedAt, fingerprint);
      } else {
        await delay(500);
      }
    } catch (error) {
      console.error("Worker queue operation failed", error);
      await delay(1000);
    }
  }
} finally {
  await db.end();
}
