import { randomUUID } from "node:crypto";
import { rename, rm } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import express, { type ErrorRequestHandler } from "express";
import multer from "multer";
import { config, prepareStorage } from "./config.ts";
import { db, enqueue, findJob, publicJob, recentJobs } from "./db.ts";
import { InvalidVideo, probeVideo } from "./media.ts";

await prepareStorage();
const app = express();
app.disable("x-powered-by");
const idPattern = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;

const upload = multer({
  dest: config.paths.incoming,
  limits: { fileSize: config.maxUploadBytes, files: 1, fields: 0 },
});

app.use("/jobs", (_request, response, next) => {
  response.set("Cache-Control", "no-store");
  next();
});

app.post("/jobs", upload.single("video"), async (request, response) => {
  const file = request.file;
  if (!file) {
    response.status(400).json({ error: "Choose one video to upload." });
    return;
  }

  const id = randomUUID();
  const inputPath = join(config.paths.inputs, id + ".upload");
  try {
    await probeVideo(file.path);
    await rename(file.path, inputPath);
    const job = await enqueue(id, file.originalname.trim().slice(0, 255) || "Uploaded video", inputPath);
    response.location("/jobs/" + id).status(202).json(publicJob(job));
  } finally {
    await rm(file.path, { force: true }).catch((error: unknown) => {
      console.error("Could not clean up temporary upload", error);
    });
  }
});

app.get("/jobs", async (_request, response) => {
  response.json((await recentJobs()).map(publicJob));
});

app.get("/jobs/:id", async (request, response) => {
  const job = idPattern.test(request.params.id) ? await findJob(request.params.id) : null;
  if (!job) {
    response.status(404).json({ error: "Job not found." });
    return;
  }
  response.json(publicJob(job));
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

  response.download(job.output_path, "video-" + job.id.slice(0, 8) + ".mp4", (error) => {
    if (error) next(error);
  });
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
