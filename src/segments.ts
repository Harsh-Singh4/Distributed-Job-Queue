import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import { config } from "./config.ts";
import { ffmpeg, ffprobe, h264, mediaInput, probeVideo, scaleVideo } from "./media.ts";

export type SegmentPlan = {
  profile: "cfr-h264-v1";
  numerator: number;
  denominator: number;
  frames: number;
  framesPerSegment: number;
};

function rational(value?: string) {
  const [n, d] = value?.split("/").map(Number) ?? [];
  return Number.isSafeInteger(n) && Number.isSafeInteger(d) && n > 0 && d > 0 ? [n, d] as const : null;
}

export async function planSegments(input: string, source: Awaited<ReturnType<typeof probeVideo>>): Promise<SegmentPlan | null> {
  const rate = rational(source.video.r_frame_rate);
  const timeBase = rational(source.video.time_base);
  if (!rate || !timeBase || !Number.isFinite(Number(source.startTime)) || rate[0] > 1_000_000
      || rate[0] / rate[1] > 120 || /^(smpte2084|arib-std-b67)$/.test(source.video.color_transfer ?? "")) {
    return null;
  }

  // Inspect packet PTS, rather than treating a container's advertised frame rate as proof of CFR.
  let packetTimes: number[];
  try {
    const text = await ffprobe([
      ...mediaInput, "-select_streams", "V:0", "-show_packets", "-show_entries", "packet=pts",
      "-of", "compact=p=0:nk=1", input,
    ]);
    if (!text.trim()) return null;
    packetTimes = text.trim().split(/\r?\n/).map((line) => Number(line.split("|", 1)[0])).sort((a, b) => a - b);
  } catch {
    return null;
  }

  const [numerator, denominator] = rate;
  const tickSeconds = timeBase[0] / timeBase[1];
  const step = denominator / numerator / tickSeconds;
  const first = packetTimes[0];
  if (packetTimes.length === 0 || step <= 1
      || Math.abs(first * tickSeconds - Number(source.startTime)) > tickSeconds * 1.01
      || packetTimes.some((pts, i) => !Number.isSafeInteger(pts)
          || (i > 0 && pts <= packetTimes[i - 1])
          || Math.abs(pts - first - i * step) > 1.01)) {
    return null;
  }

  return {
    profile: "cfr-h264-v1",
    numerator,
    denominator,
    frames: packetTimes.length,
    framesPerSegment: Math.max(1, Math.round(30 * numerator / denominator)),
  };
}

export function segmentCount(plan: SegmentPlan) {
  return Math.ceil(plan.frames / plan.framesPerSegment);
}

function framesInSegment(plan: SegmentPlan, index: number) {
  return Math.min(plan.framesPerSegment, plan.frames - index * plan.framesPerSegment);
}

export async function encoderFingerprint() {
  const { stdout } = await promisify(execFile)(config.ffmpeg, ["-version"], { timeout: 5000, windowsHide: true });
  return createHash("sha256").update(stdout.replaceAll("\r", "")).digest("hex");
}

type StreamInfo = {
  codec_type: string; codec_name: string; nb_frames?: string; height?: number;
  start_time?: string; duration?: string;
};

async function inspect(path: string, signal?: AbortSignal) {
  const result = await ffprobe([
    ...mediaInput, "-show_entries", "stream=codec_type,codec_name,nb_frames,height,start_time,duration",
    "-of", "json", path,
  ], signal);
  return (JSON.parse(result) as { streams: StreamInfo[] }).streams;
}

export async function encodeSegment(input: string, output: string, plan: SegmentPlan, height: number, index: number, signal?: AbortSignal) {
  if (plan.profile !== "cfr-h264-v1") throw new Error("Unsupported checkpoint profile.");
  const first = index * plan.framesPerSegment;
  const frames = framesInSegment(plan, index);
  const filter = [
    "trim=start_frame=" + first + ":end_frame=" + (first + frames),
    "settb=expr=1/" + plan.numerator,
    "setpts=N*" + plan.denominator,
    scaleVideo(height),
  ].join(",");

  // Decode from the source start for exact frame ranges, then encode only the selected range.
  await ffmpeg([
    ...mediaInput, "-i", input, "-map", "0:V:0", "-an", "-vf", filter,
    "-frames:v", String(frames), "-fps_mode", "passthrough",
    "-enc_time_base", plan.denominator + ":" + plan.numerator,
    ...h264, "-x264-params", "open-gop=0", "-video_track_timescale", String(plan.numerator),
    output,
  ], signal);

  const video = (await inspect(output, signal)).find((stream) => stream.codec_type === "video");
  if (video?.codec_name !== "h264" || Number(video.nb_frames) !== frames || video.height !== height) {
    throw new InvalidSegment("The encoded segment does not match its frame range.");
  }
}

export function segmentFilename(index: number) {
  return "segment-" + index + ".mp4";
}

export class InvalidSegment extends Error {}

export async function assembleSegments(source: string, directory: string, output: string, plan: SegmentPlan, height: number, signal?: AbortSignal) {
  const manifest = join(directory, "segments.ffconcat");
  const frameSeconds = plan.denominator / plan.numerator;
  const durations = Array.from({ length: segmentCount(plan) }, (_, index) =>
    "file " + segmentFilename(index) + "\nduration " + (framesInSegment(plan, index) * frameSeconds).toFixed(9),
  );
  await writeFile(manifest, "ffconcat version 1.0\n" + durations.join("\n") + "\n", { flag: "wx" });

  await ffmpeg([
    "-protocol_whitelist", "file,pipe", "-f", "concat", "-safe", "1", "-i", manifest,
    ...mediaInput, "-i", source, "-map", "0:v:0", "-map", "1:a:0?",
    "-c:v", "copy", "-c:a", "aac", "-t", (plan.frames * frameSeconds).toFixed(9),
    "-video_track_timescale", String(plan.numerator), "-movflags", "+faststart", output,
  ], signal);

  const tracks = await inspect(output, signal);
  const video = tracks.find((stream) => stream.codec_type === "video");
  const audio = tracks.find((stream) => stream.codec_type === "audio");
  const sourceHasAudio = (await inspect(source, signal)).some((stream) => stream.codec_type === "audio");
  if (video?.codec_name !== "h264" || Number(video.nb_frames) !== plan.frames || video.height !== height
      || Math.abs(Number(video.duration) - plan.frames * frameSeconds) > frameSeconds
      || sourceHasAudio !== Boolean(audio) || (audio && audio.codec_name !== "aac")) {
    throw new InvalidSegment("The assembled MP4 did not pass stream, frame-count, and duration checks.");
  }

  await ffmpeg([...mediaInput, "-i", output, "-map", "0:V:0", "-map", "0:a:0?", "-f", "null", "-"], signal);
}
