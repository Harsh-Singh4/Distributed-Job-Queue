import { existsSync } from "node:fs";
import { mkdir } from "node:fs/promises";
import { resolve } from "node:path";

if (existsSync(".env")) {
  process.loadEnvFile(".env");
}

const root = resolve(process.env.DATA_DIR ?? ".data");

export const config = {
  port: Number(process.env.PORT ?? 3000),
  databaseUrl:
    process.env.DATABASE_URL ?? "postgresql://video_queue:video_queue@127.0.0.1:5433/video_queue",
  ffmpeg: process.env.FFMPEG_PATH ?? "ffmpeg",
  ffprobe: process.env.FFPROBE_PATH ?? "ffprobe",
  maxUploadBytes: 512 * 1024 * 1024,
  paths: {
    incoming: resolve(root, "incoming"),
    inputs: resolve(root, "inputs"),
    work: resolve(root, "work"),
    outputs: resolve(root, "outputs"),
  },
};

export async function prepareStorage() {
  await Promise.all(Object.values(config.paths).map((path) => mkdir(path, { recursive: true })));
}
