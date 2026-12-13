import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { createServer, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

test("storage retries an interrupted transfer and bounds an outage", async () => {
  const root = await mkdtemp(join(tmpdir(), "queue-storage-fault-"));
  const counts = new Map<string, number>();
  const uploaded: string[] = [];
  let beganCancelledRead: () => void;
  const cancelledRead = new Promise<void>((resolve) => { beganCancelledRead = resolve; });
  function reject(response: ServerResponse, status: number, code: string) {
    response.writeHead(status, { "Content-Type": "application/xml" });
    response.end("<Error><Code>" + code + "</Code></Error>");
  }
  const server = createServer(async (request, response) => {
    const key = new URL(request.url ?? "/", "http://127.0.0.1").pathname.split("/").at(-1)!;
    const attempt = (counts.get(key) ?? 0) + 1;
    counts.set(key, attempt);
    if (key === "cancel") {
      beganCancelledRead();
    } else if (key === "recover" && attempt === 1) {
      response.writeHead(200, { "Content-Length": "6" });
      response.write("abc");
    } else if (key === "outage" || (key === "recover" && attempt === 2)) {
      reject(response, 503, "SlowDown");
    } else if (key === "missing") {
      reject(response, 404, "NoSuchKey");
    } else if (key === "put") {
      const chunks = [];
      for await (const chunk of request) chunks.push(chunk);
      uploaded.push(Buffer.concat(chunks).toString());
      if (attempt === 1) reject(response, 503, "SlowDown");
      else response.end();
    } else {
      response.writeHead(200, { "Content-Length": "6" }).end("abcdef");
    }
  });

  try {
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    process.env.S3_ENDPOINT = "http://127.0.0.1:" + address.port;
    process.env.S3_TRANSFER_TIMEOUT_MS = "800";
    process.env.S3_TRANSFER_BUDGET_MS = "4000";
    const { downloadObject, uploadObject } = await import("../src/storage.ts");
    const { StorageFailure } = await import("../src/storage-retry.ts");
    const uncancelled = new AbortController().signal;

    const path = join(root, "received");
    await downloadObject("recover", path, uncancelled);
    assert.equal(counts.get("recover"), 3);
    assert.equal(await readFile(path, "utf8"), "abcdef");

    const started = performance.now();
    await assert.rejects(downloadObject("outage", join(root, "outage"), uncancelled), (error) =>
      error instanceof StorageFailure && error.retryable && error.attempts === 3);
    assert.equal(counts.get("outage"), 3);
    assert.ok(performance.now() - started < 4000);

    await assert.rejects(downloadObject("missing", join(root, "missing"), uncancelled), (error) =>
      error instanceof StorageFailure && !error.retryable && error.name === "NoSuchKey");
    assert.equal(counts.get("missing"), 1);

    const parent = new AbortController();
    const cancelling = assert.rejects(downloadObject("cancel", join(root, "cancel"), parent.signal), { name: "AbortError" });
    await cancelledRead;
    parent.abort();
    await cancelling;
    assert.equal(counts.get("cancel"), 1);
    assert.deepEqual(await readdir(root), ["received"]);

    const source = join(root, "to-upload");
    await writeFile(source, "payload");
    await uploadObject("put", source, "application/octet-stream");
    assert.deepEqual(uploaded, ["payload", "payload"]);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await rm(root, { recursive: true, force: true });
  }
});

test("the media deadline forcibly stops a child and allows a subsequent invocation", async () => {
  const { MediaTimeout, runMediaTool } = await import("../src/media.ts");
  const started = performance.now();
  await assert.rejects(runMediaTool(
    process.execPath, ["-e", "process.on('SIGTERM', () => {}); setInterval(() => {}, 1000)"], "FFmpeg", 600,
  ), MediaTimeout);
  assert.ok(performance.now() - started < 4000);
  const next = await runMediaTool(process.execPath, ["-e", "console.log('ready')"], "FFmpeg", 4000);
  assert.equal(next.stdout.trim(), "ready");
});
