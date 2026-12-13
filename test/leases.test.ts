import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { promisify } from "node:util";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { Pool } from "pg";

test("lease ownership, expiration, fencing, and retry run atomically", async () => {
  if (existsSync(".env")) process.loadEnvFile(".env");
  const connectionString = process.env.DATABASE_URL
    ?? "postgresql://video_queue:video_queue@127.0.0.1:5433/video_queue";
  const admin = new Pool({ connectionString });
  const schema = "lease_test_" + randomUUID().replaceAll("-", "");
  let queue: typeof import("../src/db.ts") | undefined;

  try {
    await admin.query("CREATE SCHEMA " + schema);
    const isolatedUrl = new URL(connectionString);
    const options = isolatedUrl.searchParams.get("options");
    isolatedUrl.searchParams.set("options", [options, "-csearch_path=" + schema].filter(Boolean).join(" "));
    process.env.DATABASE_URL = isolatedUrl.toString();
    process.env.QUEUE_MAX_ATTEMPTS = "3";
    await promisify(execFile)(process.execPath, ["--import", "tsx", "src/setup.ts"]);
    queue = await import("../src/db.ts");

    const id = randomUUID();
    await queue.enqueue(id, "race.mp4", "unused-test-key");
    const claims = (await Promise.all([queue.claimJob(), queue.claimJob()])).filter(Boolean);
    assert.equal(claims.length, 1);
    const stale = claims[0];
    assert.equal(stale.id, id);

    await queue.db.query("UPDATE jobs SET lease_until = clock_timestamp() WHERE id = $1", [id]);
    const expirations = await Promise.all([queue.reapExpiredJobs(), queue.reapExpiredJobs()]);
    assert.equal(expirations[0] + expirations[1], 1);
    assert.equal(await queue.claimJob(), undefined, "respect the backoff");
    const expired = await queue.db.query(
      "SELECT state, finished_at FROM job_attempts WHERE lease_token = $1",
      [stale.lease_token],
    );
    assert.equal(expired.rows[0].state, "expired");
    assert.ok(expired.rows[0].finished_at);

    await queue.db.query("UPDATE jobs SET available_at = clock_timestamp() WHERE id = $1", [id]);
    const current = await queue.claimJob();
    assert.ok(current);
    assert.equal(current.attempt_count, 2);
    assert.notEqual(current.lease_token, stale.lease_token);
    assert.equal(await queue.renewLease(stale), false);
    assert.equal(await queue.finishJob(stale, { state: "succeeded", output: "old.mp4" }), false);
    assert.equal(await queue.finishJob(current, { state: "succeeded", output: "new.mp4" }), true);
    assert.equal((await queue.findJob(id))?.output_path, "new.mp4");

    const lockId = randomUUID();
    await queue.enqueue(lockId, "blocked.mp4", "unused-test-key");
    const blocked = await queue.claimJob();
    assert.ok(blocked);
    await queue.db.query(
      "UPDATE jobs SET lease_until = clock_timestamp() + interval '1 second' WHERE id = $1",
      [lockId],
    );
    const lock = await queue.db.connect();
    try {
      await lock.query("BEGIN");
      await lock.query("SELECT id FROM jobs WHERE id = $1 FOR UPDATE", [lockId]);
      const publication = queue.finishJob(blocked, { state: "succeeded", output: "late.mp4" });
      await delay(1150);
      await lock.query("COMMIT");
      assert.equal(await publication, false, "check the deadline after acquiring the row lock");
    } finally {
      await lock.query("ROLLBACK").catch(() => {});
      lock.release();
    }
    assert.equal(await queue.reapExpiredJobs(), 1);
    assert.equal((await queue.findJob(lockId))?.output_path, null);

    await queue.db.query(
      "UPDATE jobs SET available_at = clock_timestamp() + interval '1 hour' WHERE id = $1",
      [lockId],
    );
    const retryableId = randomUUID();
    await queue.enqueue(retryableId, "transient.mp4", "unused-test-key");
    const transient = await queue.claimJob();
    assert.ok(transient);
    assert.equal(await queue.finishJob(transient, {
      state: "failed", error: "Temporary storage failure", retryable: true,
    }), true);
    assert.equal((await queue.findJob(retryableId))?.state, "queued");
    assert.equal(await queue.claimJob(), undefined, "delay transient failures too");
    await queue.db.query("UPDATE jobs SET available_at = clock_timestamp() WHERE id = $1", [retryableId]);
    const permanent = await queue.claimJob();
    assert.ok(permanent);
    assert.equal(await queue.finishJob(permanent, {
      state: "failed", error: "Invalid media", retryable: false,
    }), true);
    assert.equal((await queue.findJob(retryableId))?.state, "failed");

    const failureId = randomUUID();
    await queue.enqueue(failureId, "failed.mp4", "unused-test-key");
    for (let attempt = 1; attempt <= 3; attempt++) {
      const failing = await queue.claimJob();
      assert.ok(failing);
      assert.equal(failing.id, failureId);
      assert.equal(failing.attempt_count, attempt);
      await queue.db.query("UPDATE jobs SET lease_until = clock_timestamp() WHERE id = $1", [failureId]);
      assert.equal(await queue.reapExpiredJobs(), 1);
      await queue.db.query("UPDATE jobs SET available_at = clock_timestamp() WHERE id = $1", [failureId]);
    }
    assert.equal((await queue.findJob(failureId))?.state, "failed");
    const retry = await queue.retryJob(failureId);
    assert.equal(retry?.state, "queued");
    assert.equal(retry?.attempt_count, 0);
    assert.equal(await queue.retryJob(failureId), undefined);
    const history = await queue.db.query("SELECT id FROM jobs WHERE id = $1", [failureId]);
    assert.equal(history.rowCount, 1);
    const attempts = await queue.db.query("SELECT state FROM job_attempts WHERE job_id = $1", [failureId]);
    assert.deepEqual(attempts.rows.map((row) => row.state), ["expired", "expired", "expired"]);

    await queue.db.query("UPDATE jobs SET available_at = clock_timestamp() + interval '1 hour' WHERE id = $1", [failureId]);
    const upload = randomUUID();
    const [low, high] = await queue.enqueueRenditions(upload, "renditions.mp4", "shared-input", [360, 720], {
      profile: "cfr-h264-v1", numerator: 30, denominator: 1, frames: 60, framesPerSegment: 30,
    });
    assert.deepEqual([low.target_height, high.target_height], [360, 720]);
    assert.equal(low.input_path, high.input_path);
    const lowClaim = await queue.claimJob("encoder-a");
    const firstHigh = await queue.claimJob("encoder-a");
    assert.ok(lowClaim && firstHigh);
    assert.equal(lowClaim.id, low.id);
    assert.equal(firstHigh.id, high.id);
    const segment0 = { segment_index: 0, object_key: "segment-first.mp4", sha256: "a".repeat(64) };
    const segment1 = { segment_index: 1, object_key: "segment-second.mp4", sha256: "b".repeat(64) };
    assert.equal(await queue.commitCheckpoint(firstHigh, segment1, "encoder-a"), undefined, "reject a gap");
    assert.equal(await queue.commitCheckpoint(firstHigh, segment0, "encoder-a"), "encode");
    await queue.db.query("UPDATE jobs SET lease_until = clock_timestamp() WHERE id = $1", [high.id]);
    assert.equal(await queue.reapExpiredJobs(), 1);
    await queue.db.query("UPDATE jobs SET available_at = clock_timestamp() WHERE id = $1", [high.id]);
    assert.equal(await queue.claimJob("encoder-b"), undefined, "keep the checkpoint encoder pinned");
    const resumed = await queue.claimJob("encoder-a");
    assert.ok(resumed);
    assert.equal(resumed.id, high.id);
    assert.equal(resumed.segments_done, 1);
    assert.equal(await queue.commitCheckpoint(firstHigh, segment1, "encoder-a"), undefined, "fence old checkpoint writes");
    assert.equal(await queue.commitCheckpoint(resumed, segment1, "encoder-a"), "assemble");
    const pendingAssembly = await queue.findJob(high.id);
    assert.equal(pendingAssembly?.state, "queued");
    assert.equal(pendingAssembly?.attempt_count, 0);
    const assembly = await queue.claimJob("encoder-b");
    assert.ok(assembly);
    assert.equal(assembly.id, high.id);
    assert.equal(assembly.run_kind, "assemble");
    assert.equal(await queue.finishJob(assembly, { state: "failed", error: "temporary read failure", retryable: true }), true);
    assert.deepEqual(await queue.readCheckpoints(high.id), [segment0, segment1]);
    await queue.db.query("UPDATE jobs SET available_at = clock_timestamp() WHERE id = $1", [high.id]);
    const assemblyRetry = await queue.claimJob("encoder-b");
    assert.ok(assemblyRetry);
    assert.equal(assemblyRetry.run_kind, "assemble");
    assert.equal(assemblyRetry.attempt_count, 2);
    assert.equal(await queue.finishJob(assemblyRetry, { state: "succeeded", output: "verified.mp4" }), true);
    assert.equal((await queue.findJob(high.id))?.state, "succeeded");
    assert.equal((await queue.findJob(low.id))?.segments_done, 0);
  } finally {
    await queue?.db.end();
    await admin.query("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
    await admin.end();
  }
});
