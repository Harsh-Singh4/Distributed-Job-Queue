import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { openAsBlob } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { withQueue } from "./queue-fixture.ts";

async function loopbackPort() {
  const listener = createServer();
  listener.listen(0, "127.0.0.1");
  await once(listener, "listening");
  const address = listener.address();
  assert.ok(address && typeof address !== "string");
  listener.close();
  await once(listener, "close");
  return address.port;
}

test("two API processes share rate limits and enforce concurrent byte and job quotas", () => withQueue(async (queue) => {
  const { config } = await import("../src/config.ts");
  const { abortMultipartObject, deleteObject } = await import("../src/storage.ts");
  const { findUploadSession, multipartKey } = await import("../src/upload-sessions.ts");
  const scratch = await mkdtemp(join(tmpdir(), "queue-admission-test-"));
  const servers: ReturnType<typeof spawn>[] = [];
  const namespace = "admission-test-" + randomUUID();

  async function api() {
    const port = await loopbackPort();
    const server = spawn(process.execPath, ["--import", "tsx", "src/api.ts"], {
      windowsHide: true,
      env: {
        ...process.env,
        PORT: String(port),
        DATA_DIR: scratch,
        QUEUE_RATE_NAMESPACE: namespace,
        QUEUE_SUBMISSION_BURST: "6",
        QUEUE_SUBMISSIONS_PER_MINUTE: "1",
        QUEUE_CLIENT_ACTIVE_BYTES: "1048576",
        QUEUE_CLIENT_ACTIVE_JOBS: "2",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    servers.push(server);
    let diagnostic = "";
    server.stderr?.on("data", (chunk) => { diagnostic += chunk.toString(); });
    const root = "http://127.0.0.1:" + port;
    for (let attempt = 0; attempt < 100; attempt++) {
      const response = await fetch(root + "/").catch(() => undefined);
      if (response?.ok) {
        await response.body?.cancel();
        return root;
      }
      assert.equal(server.exitCode, null, diagnostic);
      await delay(100);
    }
    throw new Error("API did not start: " + diagnostic);
  }

  async function browser(root: string) {
    for (let attempt = 0; attempt < 10; attempt++) {
      const response = await fetch(root + "/clients", { method: "POST" });
      if (response.status === 503) {
        await delay(100);
        continue;
      }
      assert.equal(response.status, 204, await response.text());
      const cookie = response.headers.get("Set-Cookie")?.split(";")[0];
      assert.ok(cookie);
      return cookie;
    }
    throw new Error("Redis did not become ready");
  }

  async function register(root: string, cookie: string, bytes: number, forwarded = "") {
    const id = randomUUID();
    const response = await fetch(root + "/uploads/" + id, {
      method: "PUT",
      headers: { Cookie: cookie, "Content-Type": "application/json", "X-Forwarded-For": forwarded },
      body: JSON.stringify({ fileName: "admission-test.mp4", bytes, heights: "360" }),
    });
    return { id, status: response.status, wait: response.headers.get("Retry-After"), body: await response.json() };
  }

  try {
    const [first, second] = await Promise.all([api(), api()]);
    const [burstClient, peer, byteClient, jobClient] = await Promise.all([browser(first), browser(second), browser(first), browser(second)]);
    const burst = await Promise.all(Array.from({ length: 10 }, (_, i) =>
      register(i % 2 === 0 ? first : second, burstClient, 4, "192.0.2." + (i + 1))));
    assert.equal(burst.filter(({ status }) => status === 200).length, 6);
    const limited = burst.filter(({ status }) => status === 429);
    assert.equal(limited.length, 4);
    assert.ok(limited.every(({ body, wait }) => body.code === "rate_limited" && Number(wait) > 0));
    assert.equal((await register(second, peer, 4)).status, 200);
    console.log("Shared burst: 6 accepted, 4 rate-limited, peer accepted");

    const reservations = await Promise.all([first, second, first].map((root) => register(root, byteClient, 700_000)));
    assert.deepEqual(reservations.map(({ status }) => status).sort(), [200, 429, 429]);
    assert.ok(reservations.filter(({ status }) => status === 429).every(({ body }) => body.code === "active_bytes"));
    const reserved = reservations.find(({ status }) => status === 200)!;
    const inaccessible = await fetch(second + "/uploads/" + reserved.id + "/parts/1", {
      method: "POST", headers: { Cookie: peer },
    });
    assert.equal(inaccessible.status, 404);
    await inaccessible.body?.cancel();
    await queue.db.query("UPDATE multipart_uploads SET expires_at = now() - interval '1 second' WHERE id = $1", [reserved.id]);
    assert.equal((await register(second, byteClient, 700_000)).status, 200);

    const fixture = join(scratch, "fixture.mp4");
    await promisify(execFile)(config.ffmpeg, [
      "-v", "error", "-f", "lavfi", "-i", "color=black:size=1280x720:rate=24",
      "-t", "1", "-c:v", "libx264", "-preset", "ultrafast", "-threads", "2", "-pix_fmt", "yuv420p", fixture,
    ], { windowsHide: true });
    const video = await openAsBlob(fixture, { type: "video/mp4" });
    async function submit(root: string, cookie: string, token: string, heights = "360,720") {
      const form = new FormData();
      form.append("video", video, "admission-test.mp4");
      form.append("heights", heights);
      const response = await fetch(root + "/jobs", {
        method: "POST", headers: { Cookie: cookie, "Idempotency-Key": token }, body: form,
      });
      return { status: response.status, body: await response.json() };
    }
    const firstToken = randomUUID();
    const secondToken = randomUUID();
    const pair = await Promise.all([submit(first, jobClient, firstToken), submit(second, jobClient, secondToken)]);
    assert.deepEqual(pair.map(({ status }) => status).sort(), [202, 429]);
    assert.equal(pair.find(({ status }) => status === 429)?.body.code, "active_jobs");
    const winner = pair[0].status === 202 ? 0 : 1;
    const replay = await submit(second, jobClient, winner === 0 ? firstToken : secondToken);
    assert.equal(replay.status, 202);
    assert.equal(replay.body.id, pair[winner].body.id);
    assert.equal(replay.body.renditions.length, 2);
    assert.equal((await submit(second, peer, randomUUID(), "360")).status, 202);
    await queue.db.query("UPDATE jobs SET state = 'failed' WHERE id = $1", [replay.body.id]);
    assert.equal((await submit(first, jobClient, randomUUID(), "360")).status, 202);
    const retry = await fetch(second + "/jobs/" + replay.body.id + "/retry", { method: "POST", headers: { Cookie: jobClient } });
    assert.equal(retry.status, 429);
    assert.equal((await retry.json()).code, "active_jobs");
    console.log("Concurrent admissions: one byte reservation and one two-rendition publication won");
  } finally {
    await Promise.all(servers.map(async (server) => {
      if (server.exitCode === null && server.signalCode === null) {
        const exited = once(server, "exit");
        server.kill();
        await exited;
      }
    }));
    try {
      const sessions = await queue.db.query<{ id: string }>("SELECT id FROM multipart_uploads");
      for (const { id } of sessions.rows) {
        const session = await findUploadSession(id);
        if (session.storage_id) await abortMultipartObject(multipartKey(session), session.storage_id);
      }
      const objects = await queue.db.query<{ input_path: string }>("SELECT DISTINCT input_path FROM jobs");
      for (const { input_path } of objects.rows) await deleteObject(input_path, AbortSignal.timeout(10_000));
    } finally {
      await rm(scratch, { recursive: true, force: true });
    }
  }
}));
