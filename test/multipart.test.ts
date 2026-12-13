import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { withQueue } from "./queue-fixture.ts";

test("signed parts survive a retry and only an active, complete upload can be published once", () => withQueue(async (queue) => {
  const multipart = await import("../src/upload-sessions.ts");
  const storage = await import("../src/storage.ts");
  const id = randomUUID();
  const size = multipart.partSize + 4;
  const input = await multipart.registerUpload(id, "fixture.mp4", size, [360, 720], "high");
  const session = await multipart.openMultipartUpload(input);
  const key = multipart.multipartKey(session);

  try {
    const first = await multipart.signPart(session, 1);
    assert.equal((await fetch(first, { method: "PUT", body: new Uint8Array(multipart.partSize) })).status, 200);

    const retry = await multipart.registerUpload(id, "fixture.mp4", size, [360, 720], "high");
    assert.equal(retry.storage_id, session.storage_id);
    assert.deepEqual((await multipart.confirmedUploadParts(session))?.map((part) => part.PartNumber), [1]);
    await assert.rejects(multipart.registerUpload(id, "fixture.mp4", size + 1, [360, 720], "high"), { status: 409 });
    await assert.rejects(multipart.assembleUpload(session), { status: 409 });
    assert.deepEqual(await queue.recentJobs(), []);

    const tail = await multipart.signPart(session, 2);
    assert.equal((await fetch(tail, { method: "PUT", body: "bad" })).status, 403);
    assert.equal((await fetch(tail, { method: "PUT", body: "tail" })).status, 200);
    await multipart.assembleUpload(session);
    await multipart.assembleUpload(session);
    assert.equal(await storage.objectSize(key), size);

    const submission = { key: multipart.multipartSubmissionKey(id), fingerprint: "1".repeat(64) };
    const publish = () => queue.enqueueRenditions(
      session.source_id, session.file_name, key, session.heights, null, "high", submission, { id, sha256: "2".repeat(64) },
    );
    const attempts = await Promise.all([publish(), publish()]);
    assert.deepEqual(attempts.map((result) => result.length).sort(), [0, 2]);
    const accepted = await queue.findSubmission(submission.key);
    assert.deepEqual(accepted?.jobs.map((job) => job.input_sha256), ["2".repeat(64), "2".repeat(64)]);

    await queue.db.query("UPDATE multipart_uploads SET expires_at = now() - interval '10 minutes' WHERE id = $1", [id]);
    await multipart.purgeExpiredUploads();
    assert.equal(await storage.objectSize(key), size, "expiry must preserve the source of queued jobs");
    assert.equal((await multipart.findUploadSession(id)).storage_id, null);

    const abandonedId = randomUUID();
    const abandoned = await multipart.openMultipartUpload(
      await multipart.registerUpload(abandonedId, "abandoned.mp4", 4, [360], "normal"),
    );
    try {
      const url = await multipart.signPart(abandoned, 1);
      assert.equal((await fetch(url, { method: "PUT", body: "part" })).status, 200);
      await queue.db.query("UPDATE multipart_uploads SET expires_at = now() - interval '10 minutes' WHERE id = $1", [abandonedId]);
      await multipart.purgeExpiredUploads();
      await assert.rejects(storage.listMultipartParts(multipart.multipartKey(abandoned), abandoned.storage_id), { name: "NoSuchUpload" });
    } finally {
      await storage.abortMultipartObject(multipart.multipartKey(abandoned), abandoned.storage_id);
    }
  } finally {
    await storage.abortMultipartObject(key, session.storage_id);
    await storage.deleteObject(key, AbortSignal.timeout(10_000));
  }
}));
