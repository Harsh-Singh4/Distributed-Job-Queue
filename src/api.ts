import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm, stat } from "node:fs/promises";
import { basename, join, win32 } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";
import express, { type ErrorRequestHandler, type Response } from "express";
import multer from "multer";
import { canReadOwner, purgeExpiredSessions } from "./accounts.ts";
import { closeAdmission, isAdmissionUnavailable, limitMutation } from "./admission.ts";
import { authRoutes, requireAccount, securityHeaders, verifyRequestOrigin } from "./security.ts";
import { config, prepareStorage } from "./config.ts";
import { db, enqueueRenditions, findJob, findSubmission, priorities, publicJob, queueMetrics, recentJobs, retryJob, type Job } from "./db.ts";
import { parseOutputSettings, prepareVideo, uploadFileName } from "./intake.ts";
import { fileSha256, InvalidVideo, MediaTimeout } from "./media.ts";
import { checkClientCapacity, QuotaExceeded, withClientQuota } from "./quota.ts";
import { deleteObject, downloadObject, readObject, uploadObject } from "./storage.ts";
import { StorageFailure } from "./storage-retry.ts";
import {
  assembleUpload, confirmedUploadParts, findUploadSession, multipartKey, multipartSubmissionKey, openMultipartUpload,
  partCount, partSize, purgeExpiredUploads, registerUpload, rejectUpload, signPart, UploadProblem,
} from "./upload-sessions.ts";

await prepareStorage();
const app = express();
app.disable("x-powered-by");
app.use(securityHeaders);
if (config.api.trustedProxy) app.set("trust proxy", config.api.trustedProxy);
app.use((_request, response, next) => {
  response.set("X-Queue-Replica", config.api.instance);
  next();
});

let draining = false;
let databaseProbe: Promise<boolean> | undefined;

app.get("/livez", (_request, response) => {
  response.set("Cache-Control", "no-store").json({ status: "alive" });
});

app.get("/readyz", async (_request, response) => {
  if (!draining) {
    // Share the in-flight probe so slow database connections cannot pile up.
    databaseProbe ??= db.query("SELECT 1 FROM queue_scheduler WHERE id = 1")
      .then((result) => result.rowCount === 1, () => false)
      .finally(() => { databaseProbe = undefined; });
    const ready = await Promise.race([databaseProbe, delay(750, false, { ref: false })]);
    if (ready && !draining) {
      response.set("Cache-Control", "no-store").json({ status: "ready" });
      return;
    }
  }
  response.set("Cache-Control", "no-store").status(503).json({ status: "unavailable" });
});
const idPattern = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;

const upload = multer({
  dest: config.paths.incoming,
  limits: { fileSize: config.maxUploadBytes, files: 1, fields: 2, parts: 4, fieldSize: 64, fieldNameSize: 32 },
});

app.use(verifyRequestOrigin);
app.use("/auth", authRoutes);
app.use(["/jobs", "/uploads", "/queue"], (_request, response, next) => {
  response.set("Cache-Control", "no-store");
  next();
}, requireAccount);

const limitSubmission = limitMutation("submission");
const limitPart = limitMutation("part");

function submissionFingerprint(sha256: string, fileName: string, heights: number[], priority: string) {
  return createHash("sha256").update(JSON.stringify([sha256, fileName, heights, priority])).digest("hex");
}

function acceptedSubmission(response: Response, jobs: Job[]) {
  const renditions = jobs.map(publicJob);
  response.location("/jobs/" + renditions[0].id).status(202).json({ ...renditions[0], renditions });
}

async function replaySubmission(response: Response, submission: { key: string; fingerprint: string }) {
  const existing = await findSubmission(submission.key);
  if (!existing || !canReadOwner(response.locals.account, existing.jobs[0].client_id)) return false;
  if (existing.fingerprint !== submission.fingerprint) {
    response.status(409).json({ error: "This idempotency key was already used for a different upload." });
  } else {
    response.set("Idempotency-Replayed", "true");
    acceptedSubmission(response, existing.jobs);
  }
  return true;
}

async function discardStagedUpload(key: string) {
  await deleteObject(key, AbortSignal.timeout(3000)).catch((error: unknown) => {
    console.error("Could not remove an unqueued upload", error);
  });
}

app.post("/jobs", limitSubmission, upload.single("video"), async (request, response) => {
  const file = request.file;
  if (!file) {
    response.status(400).json({ error: "Choose one video to upload." });
    return;
  }

  const clientId: string = response.locals.clientId;
  const id = randomUUID();
  const inputKey = "inputs/" + id;
  try {
    const { requestedHeights, priority } = parseOutputSettings(request.body?.heights, request.body?.priority);
    const fileName = uploadFileName(file.originalname);
    const key = request.get("Idempotency-Key");
    if (key !== undefined && !/^[A-Za-z0-9._~-]{1,128}$/.test(key)) {
      response.status(400).json({ error: "Use an idempotency key of 1 to 128 letters, digits, dots, underscores, tildes, or hyphens." });
      return;
    }

    const sha256 = await fileSha256(file.path);
    let submission: { key: string; fingerprint: string } | undefined;
    if (key !== undefined) {
      const fingerprint = submissionFingerprint(sha256, fileName, requestedHeights, priority);
      submission = { key: clientId + "/" + key, fingerprint };
      if (await replaySubmission(response, submission)) return;
      if (response.locals.account.role === "admin" && await replaySubmission(response, { key, fingerprint })) return;
    }

    const { heights, plan } = await prepareVideo(file.path, requestedHeights);
    try {
      await checkClientCapacity(db, clientId, file.size, heights.length);
    } catch (error) {
      if (error instanceof QuotaExceeded && submission && await replaySubmission(response, submission)) return;
      throw error;
    }
    await uploadObject(inputKey, file.path, "application/octet-stream", AbortSignal.timeout(120_000), { sha256 });
    const jobs = await withClientQuota(clientId, async (connection) => {
      if (submission && await findSubmission(submission.key, connection)) return [];
      await checkClientCapacity(connection, clientId, file.size, heights.length);
      return enqueueRenditions(
        id, fileName, inputKey, heights, plan, priority, submission, undefined, { clientId, bytes: file.size, connection },
      );
    }).catch(async (error: unknown) => {
      if (error instanceof QuotaExceeded) await discardStagedUpload(inputKey);
      throw error;
    });
    if (submission && jobs.length === 0) {
      // Acknowledged replay. This request's staged input is unreferenced.
      await discardStagedUpload(inputKey);
      if (!(await replaySubmission(response, submission))) throw new Error("The accepted upload could not be found.");
      return;
    }
    acceptedSubmission(response, jobs);
  } finally {
    await rm(file.path, { force: true }).catch((error: unknown) => {
      console.error("Could not clean up temporary upload", error);
    });
  }
});

app.param("uploadId", (_request, _response, next, value: string) => {
  if (!idPattern.test(value)) {
    next(new UploadProblem(404, "Upload session not found."));
    return;
  }
  next();
});

app.put("/uploads/:uploadId", limitSubmission, express.json({ limit: "4kb" }), async (request, response) => {
  const id = request.params.uploadId;
  const { fileName, bytes, heights, priority } = request.body ?? {};
  if (typeof fileName !== "string" || !Number.isSafeInteger(bytes) || bytes < 1 || bytes > config.maxUploadBytes) {
    throw new UploadProblem(400, "Choose a video between 1 byte and 512 MiB.");
  }
  const settings = parseOutputSettings(heights, priority);
  const session = await registerUpload(
    id, uploadFileName(fileName), bytes, settings.requestedHeights, settings.priority, response.locals.clientId,
  );
  const existing = await findSubmission(multipartSubmissionKey(id));
  const parts = existing ? null : await confirmedUploadParts(await openMultipartUpload(session));
  const count = partCount(session);
  const uploaded = parts === null
    ? Array.from({ length: count }, (_, i) => i + 1)
    : parts.map((part) => part.PartNumber);
  response.json({ partSize, partCount: count, uploaded });
});

app.post("/uploads/:uploadId/parts/:part", limitPart, async (request, response) => {
  if (!/^[1-9][0-9]?$/.test(request.params.part)) throw new UploadProblem(400, "Invalid part number.");
  const session = await openMultipartUpload(await findUploadSession(request.params.uploadId, response.locals.clientId));
  response.json({ url: await signPart(session, Number(request.params.part)) });
});

app.post("/uploads/:uploadId/complete", limitSubmission, async (request, response) => {
  const clientId: string = response.locals.clientId;
  const id = request.params.uploadId;
  const original = await findUploadSession(id, clientId);
  const key = multipartSubmissionKey(id);
  const previous = await findSubmission(key);
  if (previous) {
    response.set("Idempotency-Replayed", "true");
    acceptedSubmission(response, previous.jobs);
    return;
  }

  const session = await openMultipartUpload(original);
  const inputKey = multipartKey(session);
  await assembleUpload(session);
  const work = await mkdtemp(join(config.paths.incoming, "multipart-"));
  const path = join(work, "input");
  try {
    await downloadObject(inputKey, path, AbortSignal.timeout(120_000));
    if ((await stat(path)).size !== session.byte_size) throw new Error("The assembled upload is incomplete.");
    const sha256 = await fileSha256(path);
    const { heights, plan } = await prepareVideo(path, session.heights);
    const priority = priorities[session.priority];
    const fingerprint = submissionFingerprint(sha256, session.file_name, session.heights, priority);
    const jobs = await withClientQuota(clientId, async (connection) => {
      const current = await findUploadSession(id, clientId, connection);
      if (await findSubmission(key, connection)) return [];
      await checkClientCapacity(connection, clientId, current.client_id ? 0 : current.byte_size, heights.length);
      return enqueueRenditions(
        session.source_id, session.file_name, inputKey, heights, plan, priority, { key, fingerprint }, { id, sha256 },
        { clientId, bytes: session.byte_size, connection },
      );
    });
    if (jobs.length > 0) {
      acceptedSubmission(response, jobs);
    } else if (!(await replaySubmission(response, { key, fingerprint }))) {
      throw new UploadProblem(410, "This upload is no longer active. Start a new upload.");
    }
  } catch (error) {
    if (error instanceof InvalidVideo) {
      await rejectUpload(session).catch((cleanupError: unknown) => {
        console.warn("Could not discard rejected upload " + id, cleanupError);
      });
    }
    throw error;
  } finally {
    await rm(work, { recursive: true, force: true }).catch((error: unknown) => {
      console.error("Could not clean up multipart validation files", error);
    });
  }
});

app.get("/jobs", async (_request, response) => {
  response.json((await recentJobs(response.locals.clientId, response.locals.account.role === "admin")).map(publicJob));
});

app.get("/queue/metrics", async (_request, response) => {
  if (response.locals.account.role !== "admin") {
    response.status(403).json({ error: "Administrator access is required." });
    return;
  }
  response.json(await queueMetrics());
});

app.get("/jobs/:id", async (request, response) => {
  const job = idPattern.test(request.params.id) ? await findJob(request.params.id) : null;
  if (!job || !canReadOwner(response.locals.account, job.client_id)) {
    response.status(404).json({ error: "Job not found." });
    return;
  }
  response.json(publicJob(job));
});

app.post("/jobs/:id/retry", limitSubmission, async (request, response) => {
  const id = request.params.id;
  const clientId: string = response.locals.clientId;
  const job = idPattern.test(id) ? await findJob(id) : undefined;
  if (!job || !canReadOwner(response.locals.account, job.client_id)) {
    response.status(404).json({ error: "Job not found." });
    return;
  }
  if (job.state !== "failed") {
    response.status(409).json({ error: "Only failed jobs can be queued again." });
    return;
  }
  const queued = job.client_id !== clientId ? await retryJob(id) : await withClientQuota(clientId, async (connection) => {
    if ((await findJob(id, connection))?.state !== "failed") return undefined;
    await checkClientCapacity(connection, clientId, job.source_bytes ?? 0, 1, job.upload_id);
    return retryJob(id, connection);
  });
  if (queued) {
    response.location("/jobs/" + queued.id).status(202).json(publicJob(queued));
  } else {
    response.status(409).json({ error: "Only failed jobs can be queued again." });
  }
});

app.get("/jobs/:id/output", async (request, response, next) => {
  const job = idPattern.test(request.params.id) ? await findJob(request.params.id) : null;
  if (!job || !canReadOwner(response.locals.account, job.client_id)) {
    response.status(404).json({ error: "Job not found." });
    return;
  }
  if (job.state !== "succeeded" || !job.output_path) {
    response.status(409).json({ error: "The output is not ready to download." });
    return;
  }

  const range = request.headers.range;
  if (range !== undefined && !/^bytes=(?:[0-9]{1,15}-[0-9]{0,15}|-[0-9]{1,15})$/.test(range)) {
    response.status(416).json({ error: "Request a single valid byte range." });
    return;
  }
  const filename = "video-" + job.id.slice(0, 8) + (job.upload_id ? "-" + job.target_height + "p" : "") + ".mp4";
  if (job.storage_backend === "local") {
    const storedName = win32.basename(basename(job.output_path));
    const path = config.api.legacyOutputDir ? join(config.api.legacyOutputDir, storedName) : job.output_path;
    response.download(path, filename, (error) => {
      if (error) next(error);
    });
    return;
  }

  const abort = new AbortController();
  const deadline = AbortSignal.timeout(config.storage.transferBudgetMs);
  const transfer = AbortSignal.any([abort.signal, deadline]);
  const disconnect = () => abort.abort();
  response.once("close", disconnect);
  try {
    const object = await readObject(job.output_path, transfer, range);
    response.attachment(filename).set("Accept-Ranges", "bytes");
    if (object.length !== undefined) response.set("Content-Length", String(object.length));
    if (object.range) response.status(206).set("Content-Range", object.range);
    if (request.method === "HEAD") {
      object.body.destroy();
      response.end();
    } else {
      await pipeline(object.body, response, { signal: transfer });
    }
  } catch (error) {
    if ((error as { name?: string }).name === "InvalidRange" && !response.headersSent) {
      response.status(416).json({ error: "This byte range is outside the video." });
    } else if (!abort.signal.aborted) {
      next(deadline.aborted ? new StorageFailure("stream the output", error, true, 1) : error);
    }
  } finally {
    response.off("close", disconnect);
  }
});

app.use(express.static(fileURLToPath(new URL("../public", import.meta.url))));

const handleError: ErrorRequestHandler = (error: unknown, _request, response, next) => {
  if (response.headersSent) {
    next(error);
    return;
  }
  if (error instanceof QuotaExceeded) {
    response.status(429).json({ code: error.code, error: error.message });
    return;
  }
  if (isAdmissionUnavailable(error)) {
    response.set("Retry-After", "2").status(503).json({ error: "Upload controls are temporarily unavailable. Try again shortly." });
    return;
  }
  if (error instanceof UploadProblem) {
    response.status(error.status).json({ error: error.message });
    return;
  }
  if ((error as { type?: string }).type === "entity.parse.failed") {
    response.status(400).json({ error: "The upload settings must be valid JSON." });
    return;
  }
  if ((error as { type?: string }).type === "entity.too.large") {
    response.status(413).json({ error: "The upload settings are too large." });
    return;
  }
  if (error instanceof StorageFailure) {
    if (error.retryable) response.set("Retry-After", "2");
    response.status(error.retryable ? 503 : 502).json({ error: error.message });
    return;
  }
  if (error instanceof MediaTimeout) {
    response.status(503).json({ error: error.message });
    return;
  }
  if (error instanceof InvalidVideo) {
    response.status(422).json({ error: error.message });
    return;
  }
  if (error instanceof multer.MulterError) {
    if (error.code === "LIMIT_FILE_SIZE") {
      response.status(413).json({ error: "The file exceeds the 512 MiB upload limit." });
    } else {
      response.status(400).json({ error: "Upload a single file using the video field." });
    }
    return;
  }

  // Busboy reports malformed multipart requests as ordinary errors.
  if (error instanceof Error && /^(Multipart:|Unexpected end of form)/.test(error.message)) {
    response.status(400).json({ error: "The upload was incomplete or invalid." });
    return;
  }

  console.error(error);
  response.status(500).json({ error: "The server could not complete this request." });
};

app.use(handleError);

const server = app.listen(config.port, config.api.bindHost, () => {
  console.log("Video queue " + config.api.instance + " listening on " + config.api.bindHost + ":" + config.port);
});

const uploadCleanup = setInterval(() => {
  void purgeExpiredUploads().catch((error: unknown) => console.error("Upload cleanup failed", error));
  void purgeExpiredSessions().catch((error: unknown) => console.error("Session cleanup failed", error));
}, 15 * 60_000).unref();

function stop() {
  draining = true;
  clearInterval(uploadCleanup);
  server.close(() => {
    closeAdmission();
    void db.end();
  });
}

process.once("SIGINT", stop);
process.once("SIGTERM", stop);
