import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { rm } from "node:fs/promises";
import { join } from "node:path";
import { commitCheckpoint, readCheckpoints, retiredAttempts, type Claim } from "./db.ts";
import { assembleSegments, encodeSegment, InvalidSegment, segmentFilename } from "./segments.ts";
import { downloadObject, removeUnreferencedSegments, uploadObject } from "./storage.ts";

async function checksum(path: string, signal: AbortSignal) {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(path, { signal })) hash.update(chunk);
  return hash.digest("hex");
}

async function checkpointManifest(claim: Claim, signal: AbortSignal) {
  const retired = await retiredAttempts(claim.id);
  const manifest = await readCheckpoints(claim.id);
  if (manifest.length !== claim.segments_done || manifest.some((row, i) => row.segment_index !== i)) {
    throw new InvalidSegment("The committed segment manifest has a gap.");
  }

  const referenced = new Set(manifest.map((row) => row.object_key));
  try {
    for (const token of retired) {
      await removeUnreferencedSegments("segments/" + claim.id + "/" + token + "/", referenced, signal);
    }
  } catch (error) {
    console.warn("Could not clean up retired segment objects for " + claim.id, error);
  }
  signal.throwIfAborted();
  return manifest;
}

export async function checkpointRendition(
  claim: Claim, input: string, output: string, fingerprint: string, signal: AbortSignal,
) {
  const plan = claim.segment_plan;
  if (!plan) throw new InvalidSegment("The rendition has no segment plan.");
  const manifest = await checkpointManifest(claim, signal);
  console.log(
    "Rendition " + claim.id + " starts at segment " + (manifest.length + 1)
    + " of " + claim.segment_total + " on attempt " + claim.attempt_count,
  );
  for (let index = manifest.length; index < claim.segment_total; index++) {
    await encodeSegment(input, output, plan, claim.target_height, index, signal);
    const sha256 = await checksum(output, signal);
    const objectKey = "segments/" + claim.id + "/" + claim.lease_token + "/" + segmentFilename(index);
    await uploadObject(objectKey, output, "video/mp4", signal);
    signal.throwIfAborted();

    const phase = await commitCheckpoint(claim, { segment_index: index, object_key: objectKey, sha256 }, fingerprint);
    if (!phase) {
      console.log("Discarded uncommitted segment from expired claim " + claim.id);
      return;
    }
    console.log("Committed segment " + (index + 1) + "/" + claim.segment_total + " for " + claim.id);
    if (phase === "assemble") return;
    await rm(output);
  }
}

export async function finalizeRendition(
  claim: Claim, source: string, directory: string, output: string, signal: AbortSignal,
) {
  const plan = claim.segment_plan;
  if (!plan) throw new InvalidSegment("The rendition has no segment plan.");
  const manifest = await checkpointManifest(claim, signal);
  if (manifest.length !== claim.segment_total) {
    throw new InvalidSegment("The rendition is missing committed segments.");
  }

  for (const checkpoint of manifest) {
    const path = join(directory, segmentFilename(checkpoint.segment_index));
    await downloadObject(checkpoint.object_key, path, signal);
    if (await checksum(path, signal) !== checkpoint.sha256) {
      throw new InvalidSegment("A committed segment failed its checksum check.");
    }
  }
  await assembleSegments(source, directory, output, plan, claim.target_height, signal);
}
