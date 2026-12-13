import { rename, rm } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { config, prepareStorage } from "./config.ts";
import { claimJob, db, finishJob, type Job } from "./db.ts";
import { encode } from "./media.ts";

let stopping = false;
const stop = () => { stopping = true; };
process.once("SIGINT", stop);
process.once("SIGTERM", stop);

function encodingError(error: unknown, input: string, output: string) {
  const stderr = (error as { stderr?: string }).stderr?.trim();
  return stderr
    ? stderr.replaceAll(input, "(uploaded video)").replaceAll(output, "(MP4 output)").slice(0, 450)
    : "FFmpeg could not encode this video. Check the worker log for details.";
}

async function processJob(job: Job) {
  const temporary = join(config.paths.work, job.id + ".mp4");
  const output = join(config.paths.outputs, job.id + ".mp4");
  console.log("Encoding " + job.id);

  try {
    await encode(job.input_path, temporary);
    await rename(temporary, output);
  } catch (error) {
    console.error("Encoding failed for " + job.id, error);
    await rm(temporary, { force: true }).catch((cleanupError: unknown) => {
      console.error("Could not clean up temporary output", cleanupError);
    });
    await finishJob(job.id, { state: "failed", error: encodingError(error, job.input_path, temporary) });
    return;
  }

  await finishJob(job.id, { state: "succeeded", output });
  console.log("Completed " + job.id);
}

try {
  await prepareStorage();
  console.log("Video worker started with one encoding slot.");
  while (!stopping) {
    const job = await claimJob();
    if (job) {
      await processJob(job);
    } else {
      await delay(500);
    }
  }
} finally {
  await db.end();
}
