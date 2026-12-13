import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { promisify } from "node:util";
import { config } from "./config.ts";

const exec = promisify(execFile);
export const mediaInput = ["-protocol_whitelist", "file,pipe", "-format_whitelist", "mov,matroska,webm"];

export class InvalidVideo extends Error {}

export async function fileSha256(path: string, signal?: AbortSignal) {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(path, { signal })) hash.update(chunk);
  return hash.digest("hex");
}

type VideoStream = {
  width: number;
  height: number;
  r_frame_rate?: string;
  time_base?: string;
  color_transfer?: string;
  side_data_list?: Array<{ rotation?: number }>;
};

export async function ffprobe(args: string[], signal?: AbortSignal) {
  const { stdout } = await exec(config.ffprobe, ["-v", "error", ...args], {
    timeout: 15_000, maxBuffer: 8 * 1024 * 1024, windowsHide: true, signal,
  });
  return stdout;
}

export async function ffmpeg(args: string[], signal?: AbortSignal) {
  await exec(config.ffmpeg, ["-hide_banner", "-nostdin", "-v", "error", "-xerror", "-n", ...args], {
    windowsHide: true, signal,
  });
}

export async function probeVideo(input: string) {
  let stdout: string;
  try {
    stdout = await ffprobe([
      ...mediaInput, "-select_streams", "V:0",
      "-show_entries", "stream=width,height,r_frame_rate,time_base,color_transfer:stream_side_data=rotation:format=start_time",
      "-of", "json", input,
    ]);
  } catch (error) {
    if (typeof (error as NodeJS.ErrnoException).code === "string") throw error;
    throw new InvalidVideo("This file could not be read as an MP4, MOV, WebM, or MKV video.");
  }

  const { streams, format } = JSON.parse(stdout) as {
    streams?: VideoStream[];
    format?: { start_time?: string };
  };
  const video = streams?.[0];
  if (!video || !Number.isInteger(video.width) || !Number.isInteger(video.height)
      || video.width < 2 || video.height < 2) {
    throw new InvalidVideo("This file has no usable video track.");
  }
  const rotation = video.side_data_list?.find((value) => value.rotation !== undefined)?.rotation ?? 0;
  return {
    displayHeight: Math.abs(rotation) % 180 === 90 ? video.width : video.height,
    video,
    startTime: format?.start_time,
  };
}

export function scaleVideo(height: number) {
  return "scale=-2:min(" + height + "\\,trunc(ih/2)*2)";
}

export const h264 = ["-c:v", "libx264", "-preset", "medium", "-pix_fmt", "yuv420p"];

export async function encode(input: string, output: string, signal?: AbortSignal, height = 720) {
  await ffmpeg([
    ...mediaInput, "-i", input, "-map", "0:V:0", "-map", "0:a:0?",
    "-vf", scaleVideo(height), ...h264, "-c:a", "aac", "-movflags", "+faststart", output,
  ], signal);
}
