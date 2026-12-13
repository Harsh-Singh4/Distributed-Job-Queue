import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { withQueue } from "./queue-fixture.ts";

test("one idempotency key commits one complete upload under contention", () => withQueue(async (queue) => {
  const submission = { key: randomUUID(), fingerprint: "a".repeat(64) };
  const idA = randomUUID();
  const idB = randomUUID();

  const outcomes = await Promise.all([
    queue.enqueueRenditions(idA, "clip.mp4", "inputs/" + idA, [360, 720], null, "normal", submission),
    queue.enqueueRenditions(idB, "clip.mp4", "inputs/" + idB, [360, 720], null, "normal", submission),
  ]);
  assert.deepEqual(outcomes.map((jobs) => jobs.length).sort(), [0, 2]);

  const accepted = await queue.findSubmission(submission.key);
  assert.ok(accepted);
  const winner = outcomes.find((jobs) => jobs.length > 0)!;
  assert.deepEqual(accepted.jobs.map((job) => job.id), winner.map((job) => job.id));
  assert.equal(accepted.fingerprint, submission.fingerprint);
  assert.equal((await queue.recentJobs()).length, 2);

  const different = { ...submission, fingerprint: "b".repeat(64) };
  assert.deepEqual(await queue.enqueueRenditions(
    randomUUID(), "clip.mp4", "other-input", [480], null, "high", different,
  ), []);
  assert.equal((await queue.findSubmission(submission.key))?.fingerprint, submission.fingerprint);

  const failed = { ...submission, key: randomUUID() };
  await assert.rejects(queue.enqueueRenditions(
    randomUUID(), "invalid.mp4", "invalid-input", [360, 0], null, "normal", failed,
  ), { code: "23514" });
  assert.equal(await queue.findSubmission(failed.key), undefined);
  const retry = await queue.enqueueRenditions(
    randomUUID(), "clip.mp4", "valid-input", [360], null, "normal", failed,
  );
  assert.equal((await queue.findSubmission(failed.key))?.jobs[0].id, retry[0].id);
  assert.equal((await queue.recentJobs()).length, 3);
}));
