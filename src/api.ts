import { createHash, randomUUID } from "node:crypto";
import { rm } from "node:fs/promises";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";
import express, { type ErrorRequestHandler, type Response } from "express";
import multer from "multer";
import { config, prepareStorage } from "./config.ts";
import { db, enqueueRenditions, findJob, findSubmission, priorities, publicJob, queueMetrics, recentJobs, retryJob, type Job } from "./db.ts";
import { fileSha256, InvalidVideo, probeVideo } from "./media.ts";
import { planSegments } from "./segments.ts";
import { deleteObject, readObject, uploadObject } from "./storage.ts";

await prepareStorage();
const app = express();
app.disable("x-powered-by");
const idPattern = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;

const upload = multer({
  dest: config.paths.incoming,
  limits: { fileSize: config.maxUploadBytes, files: 1, fields: 2, fieldSize: 64 },
});

app.use("/jobs", (_request, response, next) => {
  response.set("Cache-Control", "no-store");
  next();
});

function acceptedSubmission(response: Response, jobs: Job[]) {
  const renditions = jobs.map(publicJob);
  response.location("/jobs/" + renditions[0].id).status(202).json({ ...renditions[0], renditions });
}

async function replaySubmission(response: Response, submission: { key: string; fingerprint: string }) {
  const existing = await findSubmission(submission.key);
  if (!existing) return false;
  if (existing.fingerprint !== submission.fingerprint) {
    response.status(409).json({ error: "This idempotency key was already used for a different upload." });
  } else {
    response.set("Idempotency-Replayed", "true");
    acceptedSubmission(response, existing.jobs);
  }
  return true;
}

app.post("/jobs", upload.single("video"), async (request, response) => {
  const file = request.file;
  if (!file) {
    response.status(400).json({ error: "Choose one video to upload." });
    return;
  }

  const id = randomUUID();
  const inputKey = "inputs/" + id;
  try {
    const field: unknown = request.body?.heights;
    const requested = field === undefined ? ["720"] : typeof field === "string" ? field.split(",") : [];
    if (requested.length === 0 || requested.length > 4 || requested.some((value) => !/^(360|480|720|1080)$/.test(value))) {
      response.status(400).json({ error: "Choose at least one output height from 360p, 480p, 720p, and 1080p." });
      return;
    }

    const priority = priorities.find((value) => value === (request.body?.priority ?? "normal"));
    if (!priority) {
      response.status(400).json({ error: "Choose High, Normal, or Low priority." });
      return;
    }

    const requestedHeights = [...new Set(requested.map(Number))].sort((a, b) => a - b);
    const fileName = file.originalname.trim().slice(0, 255) || "Uploaded video";
    const key = request.get("Idempotency-Key");
    if (key !== undefined && !/^[A-Za-z0-9._~-]{1,128}$/.test(key)) {
      response.status(400).json({ error: "Use an idempotency key of 1 to 128 letters, digits, dots, underscores, tildes, or hyphens." });
      return;
    }

    const sha256 = await fileSha256(file.path);
    let submission: { key: string; fingerprint: string } | undefined;
    if (key !== undefined) {
      const fingerprint = createHash("sha256")
        .update(JSON.stringify([sha256, fileName, requestedHeights, priority])).digest("hex");
      submission = { key, fingerprint };
      if (await replaySubmission(response, submission)) return;
    }

    const source = await probeVideo(file.path);
    const sourceHeight = Math.floor(source.displayHeight / 2) * 2;
    const heights = [...new Set(requestedHeights.map((height) => Math.min(height, sourceHeight)))];
    const plan = await planSegments(file.path, source);
    await uploadObject(inputKey, file.path, "application/octet-stream", AbortSignal.timeout(120_000), { sha256 });
    const jobs = await enqueueRenditions(id, fileName, inputKey, heights, plan, priority, submission);
    if (submission && jobs.length === 0) {
      // Acknowledged conflict. This request's input is unreferenced and can be removed.
      await deleteObject(inputKey, AbortSignal.timeout(3000)).catch((error: unknown) => {
        console.error("Could not remove a duplicate staged upload", error);
      });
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

app.get("/jobs", async (_request, response) => {
  response.json((await recentJobs()).map(publicJob));
});

app.get("/queue/metrics", async (_request, response) => {
  response.set("Cache-Control", "no-store").json(await queueMetrics());
});

app.get("/jobs/:id", async (request, response) => {
  const job = idPattern.test(request.params.id) ? await findJob(request.params.id) : null;
  if (!job) {
    response.status(404).json({ error: "Job not found." });
    return;
  }
  response.json(publicJob(job));
});

app.post("/jobs/:id/retry", async (request, response) => {
  if (!idPattern.test(request.params.id)) {
    response.status(404).json({ error: "Job not found." });
    return;
  }
  const queued = await retryJob(request.params.id);
  if (queued) {
    response.location("/jobs/" + queued.id).status(202).json(publicJob(queued));
  } else if (await findJob(request.params.id)) {
    response.status(409).json({ error: "Only failed jobs can be queued again." });
  } else {
    response.status(404).json({ error: "Job not found." });
  }
});

app.get("/jobs/:id/output", async (request, response, next) => {
  const job = idPattern.test(request.params.id) ? await findJob(request.params.id) : null;
  if (!job) {
    response.status(404).json({ error: "Job not found." });
    return;
  }
  if (job.state !== "succeeded" || !job.output_path) {
    response.status(409).json({ error: "The output is not ready to download." });
    return;
  }

  const filename = "video-" + job.id.slice(0, 8) + (job.upload_id ? "-" + job.target_height + "p" : "") + ".mp4";
  if (job.storage_backend === "local") {
    response.download(job.output_path, filename, (error) => {
      if (error) next(error);
    });
    return;
  }

  const abort = new AbortController();
  const disconnect = () => abort.abort();
  response.once("close", disconnect);
  try {
    const object = await readObject(job.output_path, abort.signal, request.headers.range);
    response.attachment(filename).set("Accept-Ranges", "bytes");
    if (object.length !== undefined) response.set("Content-Length", String(object.length));
    if (object.range) response.status(206).set("Content-Range", object.range);
    if (request.method === "HEAD") {
      object.body.destroy();
      response.end();
    } else {
      await pipeline(object.body, response);
    }
  } catch (error) {
    if ((error as { name?: string }).name === "InvalidRange" && !response.headersSent) {
      response.status(416).json({ error: "This byte range is outside the video." });
    } else if (!abort.signal.aborted) {
      next(error);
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

const server = app.listen(config.port, "127.0.0.1", () => {
  console.log("Video queue listening on http://127.0.0.1:" + config.port);
});

function stop() {
  server.close(() => void db.end());
}

process.once("SIGINT", stop);
process.once("SIGTERM", stop);
