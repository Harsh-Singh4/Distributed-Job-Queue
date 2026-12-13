import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import test from "node:test";
import { config } from "../src/config.ts";
import { encode, ffmpeg, ffprobe, mediaInput, probeVideo } from "../src/media.ts";
import { assembleSegments, encodeSegment, planSegments, segmentCount, segmentFilename } from "../src/segments.ts";

test("CFR segments preserve portrait orientation and audio sync; VFR uses a whole-file conversion", async () => {
  const directory = await mkdtemp(join(tmpdir(), "video-queue-media-"));
  try {
    const source = join(directory, "portrait.mp4");
    await ffmpeg([
      "-f", "lavfi", "-i", "testsrc2=size=240x360:rate=30:duration=4",
      "-f", "lavfi", "-i", "aevalsrc=exprs='if(between(t,1,1.15)+between(t,2,2.15),0.45*sin(2*PI*880*t),0)':s=48000:d=4",
      "-vf", "drawbox=x=40:y=40:w=80:h=80:color=black:t=fill,drawbox=x=40:y=40:w=80:h=80:color=white:t=fill:enable='between(t,1,1.15)+between(t,2,2.15)'",
      "-c:v", "libx264", "-c:a", "aac", source,
    ]);

    const sourceInfo = await probeVideo(source);
    assert.equal(sourceInfo.displayHeight, 360);
    const plan = await planSegments(source, sourceInfo);
    assert.ok(plan);
    assert.equal(plan.frames, 120);
    plan.framesPerSegment = 60;
    for (let index = 0; index < segmentCount(plan); index++) {
      await encodeSegment(source, join(directory, segmentFilename(index)), plan, 360, index);
    }

    const output = join(directory, "assembled.mp4");
    await assembleSegments(source, directory, output, plan, 360);
    const assembled = await probeVideo(output);
    assert.equal(assembled.video.width, 240);
    assert.equal(assembled.video.height, 360);

    const run = promisify(execFile);
    const raw = async (args: string[]) => (await run(
      config.ffmpeg, ["-v", "error", "-i", output, ...args, "pipe:1"],
      { encoding: "buffer", maxBuffer: 1_000_000, windowsHide: true },
    )).stdout;
    const frames = await raw(["-map", "0:v:0", "-vf", "crop=2:2:60:60,format=gray", "-an", "-c:v", "rawvideo", "-f", "rawvideo"]);
    const sound = await raw(["-map", "0:a:0", "-vn", "-ac", "1", "-ar", "48000", "-f", "s16le"]);
    assert.equal(frames.length, 120 * 4);
    const flashes: number[] = [];
    let bright = false;
    for (let i = 0; i < 120; i++) {
      const visible = frames[i * 4] > 180;
      if (visible && !bright) flashes.push(i / 30);
      bright = visible;
    }
    const beeps: number[] = [];
    let lastLoud = -48000;
    for (let i = 0; i < sound.length / 2; i++) {
      if (Math.abs(sound.readInt16LE(i * 2)) <= 2000) continue;
      if (i - lastLoud > 12000) beeps.push(i / 48000);
      lastLoud = i;
    }
    assert.deepEqual(flashes, [1, 2], "the second flash is at the segment join");
    assert.equal(beeps.length, 2);
    assert.ok(flashes.every((time, i) => Math.abs(time - beeps[i]) < 1 / 30));

    const irregular = join(directory, "vfr.mp4");
    await ffmpeg([
      "-f", "lavfi", "-i", "testsrc2=size=320x240:rate=30:duration=1",
      "-vf", "select='not(between(n,5,10))'", "-fps_mode", "passthrough", "-c:v", "libx264", irregular,
    ]);
    assert.equal(await planSegments(irregular, await probeVideo(irregular)), null);
    const fallback = join(directory, "fallback.mp4");
    await encode(irregular, fallback, undefined, 240);
    assert.equal((await probeVideo(fallback)).displayHeight, 240);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("fractional-rate segments keep exact timestamps even with a shorter last segment", async () => {
  const directory = await mkdtemp(join(tmpdir(), "video-queue-fractional-"));
  try {
    const source = join(directory, "source.mp4");
    await ffmpeg(["-f", "lavfi", "-i", "testsrc2=size=320x240:rate=30000/1001:duration=3.6", "-c:v", "libx264", source]);
    const plan = await planSegments(source, await probeVideo(source));
    assert.ok(plan);
    assert.equal(plan.numerator, 30000);
    assert.equal(plan.denominator, 1001);
    plan.framesPerSegment = 33;
    for (let index = 0; index < segmentCount(plan); index++) {
      await encodeSegment(source, join(directory, segmentFilename(index)), plan, 240, index);
    }

    const output = join(directory, "assembled.mp4");
    await assembleSegments(source, directory, output, plan, 240);
    const timestamps = (await ffprobe([
      ...mediaInput, "-select_streams", "V:0", "-show_packets", "-show_entries", "packet=pts",
      "-of", "compact=p=0:nk=1", output,
    ])).trim().split(/\r?\n/).map((line) => Number(line.split("|", 1)[0])).sort((a, b) => a - b);
    assert.equal(timestamps.length, plan.frames);
    assert.ok(timestamps.every((pts, i) => pts === i * 1001));
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
