import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { config } from "./config.ts";

const exec = promisify(execFile);
const inputOptions = ["-protocol_whitelist", "file,pipe", "-format_whitelist", "mov,matroska,webm"];

export class InvalidVideo extends Error {}

export async function probeVideo(input: string) {
  let stdout: string;
  try {
    ({ stdout } = await exec(config.ffprobe, [
      "-v", "error", ...inputOptions,
      "-select_streams", "V:0", "-show_entries", "stream=width,height",
      "-of", "json", input,
    ], { timeout: 15_000, windowsHide: true }));
  } catch (error) {
    if (typeof (error as NodeJS.ErrnoException).code === "string") {
      throw error;
    }
    throw new InvalidVideo("This file could not be read as an MP4, MOV, WebM, or MKV video.");
  }

  const { streams } = JSON.parse(stdout) as { streams?: Array<{ width: number; height: number }> };
  const video = streams?.[0];
  if (!video || video.width < 2 || video.height < 2) {
    throw new InvalidVideo("This file has no usable video track.");
  }
}

export async function encode(input: string, output: string, signal?: AbortSignal) {
  await exec(config.ffmpeg, [
    "-hide_banner", "-nostdin", "-v", "error", "-xerror", "-n",
    ...inputOptions, "-i", input,
    "-map", "0:V:0", "-map", "0:a:0?",
    "-vf", String.raw`scale=-2:min(720\,trunc(ih/2)*2)`,
    "-c:v", "libx264", "-preset", "medium", "-pix_fmt", "yuv420p",
    "-c:a", "aac", "-movflags", "+faststart", output,
  ], { windowsHide: true, signal });
}
