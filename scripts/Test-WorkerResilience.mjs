import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { openAsBlob } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";

const [fixture] = process.argv.slice(2);
assert.ok(fixture, "Pass a short video fixture that can encode within eight seconds.");
const base = process.env.QUEUE_DEMO_URL ?? "http://127.0.0.1:3000";
const run = promisify(execFile);
const suffix = randomUUID().slice(0, 8);
const proxy = "queue-storage-fault-" + suffix;
const worker = "queue-worker-fault-" + suffix;
const work = await mkdtemp(join(tmpdir(), "queue-resilience-"));
const video = await openAsBlob(fixture, { type: "video/mp4" });
const compose = ["compose", "--profile", "workers"];

const proxyCode = `
import { createServer, request } from "node:http";
let failures = 3;
createServer((incoming, outgoing) => {
  const input = incoming.method === "GET" && incoming.url.includes("/inputs/");
  if (input && failures > 0) {
    failures--;
    console.log("Injected 503 " + incoming.url);
    outgoing.writeHead(503, { "Content-Type": "application/xml" });
    outgoing.end("<Error><Code>SlowDown</Code></Error>");
    return;
  }
  const upstream = request({
    hostname: "storage", port: 8333, method: incoming.method, path: incoming.url, headers: incoming.headers,
  }, (reply) => {
    if (input) console.log("Forwarded " + reply.statusCode + " " + incoming.url);
    outgoing.writeHead(reply.statusCode, reply.headers);
    reply.on("error", () => outgoing.destroy());
    reply.pipe(outgoing);
  });
  upstream.on("error", () => outgoing.destroy());
  outgoing.on("close", () => upstream.destroy());
  incoming.pipe(upstream);
}).listen(8333, "0.0.0.0");
`;
const encoder = `#!/bin/sh
if [ "$1" != "-version" ] && [ -f /drill/arm-watchdog ] && [ ! -f /tmp/watchdog-pid ]; then
  echo "$$" > /tmp/watchdog-pid
  exec node -e 'process.on("SIGTERM", () => {}); setInterval(() => {}, 1000)'
fi
exec /usr/local/bin/ffmpeg "$@"
`;

async function docker(...args) {
  const result = await run("docker", args, { windowsHide: true });
  return result.stdout.trim();
}

function query(sql) {
  return docker("compose", "exec", "-T", "db", "psql", "-U", "video_queue", "-d", "video_queue", "-Atc", sql);
}

async function waitFor(check, description, limit = 60_000) {
  const deadline = Date.now() + limit;
  do {
    const value = await check();
    if (value) return value;
    await delay(300);
  } while (Date.now() < deadline);
  throw new Error("Timed out waiting for " + description);
}

async function submit(cookie, name, priority = "normal") {
  const form = new FormData();
  form.append("video", video, name);
  form.append("priority", priority);
  form.append("heights", "360");
  const response = await fetch(base + "/jobs", {
    method: "POST", body: form, headers: { Cookie: cookie, "Idempotency-Key": randomUUID() },
  });
  const result = await response.json();
  assert.equal(response.status, 202, JSON.stringify(result));
  assert.match(result.id, /^[0-9a-f-]{36}$/i);
  return result.id;
}

async function ready(id) {
  const job = await waitFor(async () => {
    const response = await fetch(base + "/jobs/" + id);
    const status = await response.json();
    assert.notEqual(status.state, "failed", JSON.stringify(status));
    return status.state === "succeeded" && status;
  }, "a completed conversion");
  const output = await fetch(base + "/jobs/" + id + "/output", { method: "HEAD" });
  assert.equal(output.status, 200);
  assert.ok(Number(output.headers.get("Content-Length")) > 0);
  return job;
}

async function attempts(id) {
  return JSON.parse(await query(`
    SELECT coalesce(json_agg(a ORDER BY a.dispatch_number), '[]'::json)
    FROM (SELECT dispatch_number, state, error FROM job_attempts WHERE job_id = '${id}'::uuid) AS a
  `));
}

let restoreWorkers = false;
let startedProxy = false;
let startedWorker = false;
try {
  assert.equal(await query("SELECT count(*) FROM jobs WHERE state IN ('queued', 'running')"), "0",
    "Run this drill when the local queue is idle.");
  await writeFile(join(work, "proxy.mjs"), proxyCode);
  await writeFile(join(work, "encoder.sh"), encoder);

  const response = await fetch(base + "/clients", { method: "POST" });
  assert.equal(response.status, 204, await response.text());
  const cookie = response.headers.get("Set-Cookie")?.split(";")[0];
  assert.ok(cookie);

  restoreWorkers = true;
  await docker(...compose, "stop", "worker-a", "worker-b");
  await docker(
    "run", "--rm", "-d", "--network", "distributed-video-queue_default", "--name", proxy,
    "--volume", work + ":/drill:ro", "--entrypoint", "node", "distributed-video-queue:local", "/drill/proxy.mjs",
  );
  startedProxy = true;
  await docker(
    ...compose, "run", "--rm", "-d", "--no-deps", "--name", worker, "--volume", work + ":/drill:ro",
    "-e", "S3_ENDPOINT=http://" + proxy + ":8333", "-e", "FFMPEG_PATH=/tmp/ffmpeg-drill",
    "-e", "FFMPEG_TIMEOUT_MS=8000", "-e", "WORKER_ID=" + worker, "--entrypoint", "/bin/sh", "worker-a",
    "-c", "cp /drill/encoder.sh /tmp/ffmpeg-drill && chmod 700 /tmp/ffmpeg-drill && exec node --import tsx src/worker.ts",
  );
  startedWorker = true;
  await waitFor(async () => (await docker("logs", worker)).includes("started with one encoding slot"), "the drill worker");
  const limits = JSON.parse(await docker("inspect", "--format", "{{json .HostConfig}}", worker));
  assert.ok(limits.NanoCpus > 0 && limits.Memory > 0 && limits.PidsLimit > 0);
  assert.ok(limits.Tmpfs["/tmp/video-queue/work"].includes("size="));

  const storageJob = await submit(cookie, "storage-recovery-" + suffix + ".mp4");
  await ready(storageJob);
  const storageAttempts = await attempts(storageJob);
  assert.match(storageAttempts[0].error, /Object storage could not download an object/);
  assert.equal(storageAttempts.at(-1).state, "succeeded");
  const storageLog = await docker("logs", proxy);
  assert.equal(storageLog.split("\n").filter((line) => line.includes("Injected 503")).length, 3);
  assert.match(storageLog, /Forwarded 200/);
  console.log("Storage: three failed requests exhausted one job attempt. The next attempt produced a download.");

  await writeFile(join(work, "arm-watchdog"), "");
  const stuck = await submit(cookie, "hung-encoder-" + suffix + ".mp4", "high");
  await waitFor(() => docker("exec", worker, "test", "-f", "/tmp/watchdog-pid")
    .then(() => true, () => false), "the injected hang");
  const next = await submit(cookie, "worker-slot-released-" + suffix + ".mp4");
  await ready(next);
  await ready(stuck);
  const failedAttempt = (await attempts(stuck))[0];
  const nextAttempt = (await attempts(next))[0];
  assert.equal(failedAttempt.state, "failed");
  assert.match(failedAttempt.error, /FFmpeg exceeded its runtime limit of 8 seconds/);
  assert.ok(Number(nextAttempt.dispatch_number) > Number(failedAttempt.dispatch_number));
  await docker("exec", worker, "sh", "-c", 'test ! -d "/proc/$(cat /tmp/watchdog-pid)"');
  console.log("Watchdog: the hung child exited after eight seconds. The same worker finished the next job and retried the interrupted conversion.");
  console.log("Docker enforced CPU, memory, PID, and scratch-space limits on the drill worker.");
} finally {
  const results = await Promise.allSettled([
    startedWorker ? docker("stop", worker) : undefined,
    startedProxy ? docker("stop", proxy) : undefined,
  ]);
  try {
    if (restoreWorkers) await docker(...compose, "up", "-d", "--no-build", "worker-a", "worker-b");
  } finally {
    await rm(work, { recursive: true, force: true });
  }
  for (const result of results) {
    if (result.status === "rejected") console.warn(result.reason.message);
  }
}
