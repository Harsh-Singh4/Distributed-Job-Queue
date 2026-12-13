import assert from "node:assert/strict";
import { demoSession } from "./demo-session.mjs";

const base = process.env.QUEUE_DEMO_URL ?? "https://127.0.0.1:3000";
const count = Number(process.argv[2] ?? 240);
const lanes = Number(process.argv[3] ?? 12);
assert.ok(Number.isInteger(count) && count > 0 && count <= 2000);
assert.ok(Number.isInteger(lanes) && lanes > 0 && lanes <= 32);
const cookie = await demoSession(base);
const timings = [];
const replicas = new Set();
const start = performance.now();
let submitted = 0;
await Promise.all(Array.from({ length: lanes }, async () => {
  while (submitted++ < count) {
    const began = performance.now();
    const response = await fetch(base + "/jobs", { headers: { Cookie: cookie }, signal: AbortSignal.timeout(10_000) });
    assert.equal(response.status, 200);
    assert.ok(Array.isArray(await response.json()));
    timings.push(performance.now() - began);
    replicas.add(response.headers.get("X-Queue-Replica"));
  }
}));
const seconds = (performance.now() - start) / 1000;
timings.sort((a, b) => a - b);
const percentile = (p) => Math.round(timings[Math.ceil(p * count) - 1] * 10) / 10;
assert.equal(timings.length, count);
console.log(JSON.stringify({ requests: count, concurrency: lanes, p50Ms: percentile(0.5),
  p95Ms: percentile(0.95), maxMs: percentile(1), perSecond: Math.round(count / seconds), replicas: [...replicas] }, null, 2));
