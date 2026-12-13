import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { openAsBlob } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";

const run = promisify(execFile);
const [fixture] = process.argv.slice(2);
assert.ok(fixture, "Pass a 720p or larger video over 8 MiB to exercise both renditions and multipart resume.");
const base = process.env.QUEUE_DEMO_URL ?? "http://127.0.0.1:3000";
const video = await openAsBlob(fixture, { type: "application/octet-stream" });
assert.ok(video.size > 8 * 1024 * 1024, "The fixture must span at least two upload parts.");
const replicas = new Set(["api-a", "api-b"]);

async function observedReplicas(count) {
  const seen = new Set();
  const deadline = Date.now() + 20_000;
  while (Date.now() < deadline) {
    const response = await fetch(base + "/readyz", { signal: AbortSignal.timeout(2000) }).catch(() => undefined);
    const replica = response?.headers.get("X-Queue-Replica");
    if (response?.ok && replicas.has(replica)) seen.add(replica);
    await response?.body?.cancel();
    if (seen.size >= count) return seen;
    await delay(250);
  }
  throw new Error("Only these API replicas responded to readiness checks: " + [...seen].join(", "));
}

async function json(response, status) {
  const data = await response.json();
  assert.equal(response.status, status, JSON.stringify(data));
  return data;
}

async function docker(...args) {
  const { stdout } = await run("docker", ["compose", "--profile", "api", ...args], { windowsHide: true });
  return stdout.trim();
}

await observedReplicas(2);
const client = await fetch(base + "/clients", { method: "POST" });
assert.equal(client.status, 204, await client.text());
const cookie = client.headers.get("Set-Cookie")?.split(";")[0];
assert.ok(cookie);
const id = randomUUID();
const uploadUrl = base + "/uploads/" + id;
const settings = JSON.stringify({
  fileName: "api-failover-" + id.slice(0, 8) + ".mp4",
  bytes: video.size,
  heights: "360,720",
  priority: "normal",
});
const session = () => fetch(uploadUrl, {
  method: "PUT", headers: { Cookie: cookie, "Content-Type": "application/json" }, body: settings,
});
const initial = await session();
const firstReplica = initial.headers.get("X-Queue-Replica");
assert.ok(replicas.has(firstReplica));
const survivor = [...replicas].find((name) => name !== firstReplica);
const { partSize, partCount, uploaded } = await json(initial, 200);
assert.deepEqual(uploaded, []);

async function sendPart(part) {
  const { url } = await json(await fetch(uploadUrl + "/parts/" + part, {
    method: "POST", headers: { Cookie: cookie },
  }), 200);
  const offset = (part - 1) * partSize;
  const result = await fetch(url, {
    method: "PUT", body: video.slice(offset, offset + partSize), signal: AbortSignal.timeout(90_000),
  });
  assert.equal(result.status, 200, await result.text());
}

await sendPart(1);
try {
  await docker("kill", "-s", "SIGKILL", firstReplica);
  const reachability = await observedReplicas(1);
  assert.deepEqual(reachability, new Set([survivor]));
  const reopened = await session();
  assert.equal(reopened.headers.get("X-Queue-Replica"), survivor);
  assert.deepEqual((await json(reopened, 200)).uploaded, [1]);
  console.log(firstReplica + " stopped. " + survivor + " found the first saved part.");

  for (let part = 2; part <= partCount; part++) await sendPart(part);

  const complete = () => fetch(uploadUrl + "/complete", {
    method: "POST", headers: { Cookie: cookie }, signal: AbortSignal.timeout(240_000),
  });
  const response = await complete();
  assert.equal(response.headers.get("X-Queue-Replica"), survivor);
  const result = await json(response, 202);
  const expected = result.renditions.map((job) => job.id);
  assert.deepEqual(result.renditions.map((job) => job.targetHeight), [360, 720]);
  const repeated = await complete();
  assert.equal(repeated.headers.get("Idempotency-Replayed"), "true");
  assert.deepEqual((await json(repeated, 202)).renditions.map((job) => job.id), expected);
  console.log("One upload queued both resolutions while " + firstReplica + " was down.");

  const deadline = Date.now() + 360_000;
  for (const jobId of expected) {
    for (;;) {
      const job = await json(await fetch(base + "/jobs/" + jobId), 200);
      assert.notEqual(job.state, "failed", JSON.stringify(job));
      if (job.state === "succeeded") break;
      assert.ok(Date.now() < deadline, JSON.stringify(job));
      await delay(1500);
    }
    const output = await fetch(base + "/jobs/" + jobId + "/output", { headers: { Range: "bytes=0-1023" } });
    assert.equal(output.headers.get("X-Queue-Replica"), survivor);
    assert.equal(output.status, 206);
    assert.equal((await output.arrayBuffer()).byteLength, 1024);
    console.log("Download available via " + survivor + " for " + jobId);
  }
} finally {
  await docker("start", firstReplica);
  await observedReplicas(2);
  console.log("Both API replicas are serving requests again.");
}
