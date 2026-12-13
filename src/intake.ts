import { priorities } from "./db.ts";
import { probeVideo } from "./media.ts";
import { planSegments } from "./segments.ts";
import { UploadProblem } from "./upload-sessions.ts";

export function parseOutputSettings(heights: unknown, priorityField: unknown) {
  const requested = heights === undefined ? ["720"] : typeof heights === "string" ? heights.split(",") : [];
  if (requested.length === 0 || requested.length > 4 || requested.some((value) => !/^(360|480|720|1080)$/.test(value))) {
    throw new UploadProblem(400, "Choose at least one output height from 360p, 480p, 720p, and 1080p.");
  }
  const priority = priorities.find((value) => value === (priorityField ?? "normal"));
  if (!priority) throw new UploadProblem(400, "Choose High, Normal, or Low priority.");
  const requestedHeights = [...new Set(requested.map(Number))].sort((a, b) => a - b);
  return { requestedHeights, priority };
}

export function uploadFileName(name: string) {
  return name.replace(/[\u0000-\u001f\u007f\u202a-\u202e\u2066-\u2069]/g, "").trim().slice(0, 255) || "Uploaded video";
}

export async function prepareVideo(path: string, requestedHeights: number[]) {
  const source = await probeVideo(path);
  const sourceHeight = Math.floor(source.displayHeight / 2) * 2;
  const heights = [...new Set(requestedHeights.map((height) => Math.min(height, sourceHeight)))];
  return { heights, plan: await planSegments(path, source) };
}
