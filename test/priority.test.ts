import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import type { Claim, JobPriority } from "../src/db.ts";
import { withQueue } from "./queue-fixture.ts";

test("FIFO priority, one overdue slot in ten claims, and recovery retain queue invariants", (context) => withQueue(async (queue) => {
  async function clearScenario() {
    // This is the temporary schema created by withQueue.
    await queue.db.query("TRUNCATE job_submissions, job_segments, job_attempts, jobs; UPDATE queue_scheduler SET successful_claims = 0");
  }

  async function enqueue(priority: JobPriority, name: string) {
    return (await queue.enqueueRenditions(randomUUID(), name, "fixture", [720], null, priority))[0];
  }

  async function finish(claim: Claim) {
    assert.equal(await queue.finishJob(claim, { state: "succeeded", output: "output-" + claim.id }), true);
  }

  async function measure(aging: boolean) {
    await clearScenario();
    assert.equal(await queue.claimJob(undefined, aging), undefined);
    const first = await enqueue("normal", "first active job");
    const second = await enqueue("normal", "second active job");
    const activeA = await queue.claimJob(undefined, aging);
    const activeB = await queue.claimJob(undefined, aging);
    assert.ok(activeA && activeB);
    assert.equal(activeA.id, first.id);
    assert.equal(activeA.dispatch_number, "1", "an empty poll must not spend a dispatch slot");
    assert.equal(activeB.id, second.id);

    const low = await enqueue("low", "overdue");
    const delayed = await enqueue("low", "still in backoff");
    await queue.db.query(
      "UPDATE jobs SET created_at = now() - interval '6 minutes', available_at = now() - interval '6 minutes' WHERE id = $1",
      [low.id],
    );
    await queue.db.query(
      "UPDATE jobs SET created_at = now() - interval '1 hour', available_at = now() + interval '1 hour' WHERE id = $1",
      [delayed.id],
    );
    const normal = await enqueue("normal", "normal backlog");
    const olderHigh = await enqueue("high", "first high");
    const newerHigh = await enqueue("high", "second high");

    await finish(activeA);
    for (let dispatch = 3; dispatch <= 9; dispatch++) {
      const job = await queue.claimJob(undefined, aging);
      assert.ok(job);
      assert.equal(job.priority, 2);
      assert.equal(job.dispatch_number, String(dispatch));
      if (dispatch === 3) assert.equal(job.id, olderHigh.id);
      if (dispatch === 4) assert.equal(job.id, newerHigh.id);
      await finish(job);
      await enqueue("high", "sustained high arrivals");
    }
    assert.equal((await queue.findJob(activeB.id))?.state, "running", "new priority never preempts a running claim");
    await finish(activeB);
    await enqueue("high", "more high arrivals");

    const concurrent = await Promise.all([queue.claimJob(undefined, aging), queue.claimJob(undefined, aging)]);
    const pair = concurrent.sort((a, b) => Number(a.dispatch_number) - Number(b.dispatch_number));
    assert.deepEqual(pair.map((job) => job.dispatch_number), ["10", "11"]);
    assert.equal(pair[0].aged_dispatch, aging);
    if (aging) assert.equal(pair[0].id, low.id);
    else assert.equal(pair[0].priority, 2);
    assert.equal(pair[1].priority, 2);
    assert.equal(pair[1].aged_dispatch, false);
    await Promise.all(pair.map(finish));

    assert.equal((await queue.findJob(normal.id))?.state, "queued");
    assert.equal((await queue.findJob(delayed.id))?.state, "queued");
    const persistedLow = await queue.findJob(low.id);
    assert.equal(persistedLow?.state, aging ? "succeeded" : "queued");
    const metrics = await queue.queueMetrics();
    const lowMetrics = metrics.find((band) => band.priority === "low");
    assert.equal(lowMetrics?.runnable, aging ? 0 : 1);
    if (aging) assert.ok((lowMetrics?.p95FirstClaimMs ?? 0) >= 360_000);
    else assert.ok((lowMetrics?.oldestRunnableMs ?? 0) >= 360_000);

    await queue.db.query("UPDATE queue_scheduler SET successful_claims = 19 WHERE id = 1");
    const fallback = await queue.claimJob(undefined, false);
    assert.equal(fallback.aged_dispatch, false);
    assert.equal(fallback.priority, 2);
    if (aging) {
      // With the overdue task done, a reserved slot still serves ordinary eligible work.
      await queue.db.query("UPDATE queue_scheduler SET successful_claims = 29 WHERE id = 1");
      const ordinary = await queue.claimJob(undefined, true);
      assert.equal(ordinary.dispatch_number, "30");
      assert.equal(ordinary.aged_dispatch, false);
    }
    const rounded = metrics.map((band) => ({
      ...band,
      oldestRunnableMs: band.oldestRunnableMs === null ? null : Math.round(band.oldestRunnableMs),
      p95FirstClaimMs: band.p95FirstClaimMs === null ? null : Math.round(band.p95FirstClaimMs),
    }));
    console.log((aging ? "Aging on " : "Aging off") + " after 11 dispatches: " + JSON.stringify(rounded));
  }

  await measure(false);
  await measure(true);

  await clearScenario();
  const job = await enqueue("normal", "lost publish reply");
  const claim = await queue.claimJob();
  const actualQuery = queue.db.query.bind(queue.db);
  let dropped = false;
  const fault = context.mock.method(queue.db, "query", async (sql: string, args?: unknown[]) => {
    const result = await actualQuery(sql, args);
    if (!dropped && sql.includes("FROM settled")) {
      dropped = true;
      throw Object.assign(new Error("Lost database reply after commit"), { code: "08006" });
    }
    return result;
  });
  try {
    assert.equal(await queue.finishJob(claim, { state: "succeeded", output: "published-pointer" }), true);
  } finally {
    fault.mock.restore();
  }
  assert.equal(dropped, true);
  assert.equal((await queue.findJob(job.id))?.output_path, "published-pointer");

  const [segmented] = await queue.enqueueRenditions(randomUUID(), "temporary storage outage", "fixture", [720], {
    profile: "cfr-h264-v1", numerator: 30, denominator: 1, frames: 60, framesPerSegment: 30,
  });
  const encoding = await queue.claimJob("fixture-encoder");
  const saved = { segment_index: 0, object_key: "durable-segment", sha256: "a".repeat(64) };
  assert.equal(await queue.commitCheckpoint(encoding, saved, "fixture-encoder"), "encode");
  assert.equal(await queue.finishJob(encoding, { state: "failed", error: "Temporary storage failure", retryable: true }), true);
  assert.equal(await queue.claimJob("fixture-encoder"), undefined);
  await queue.db.query("UPDATE jobs SET available_at = statement_timestamp() WHERE id = $1", [segmented.id]);
  const resumed = await queue.claimJob("fixture-encoder");
  assert.equal(resumed.segments_done, 1);
  assert.deepEqual(await queue.readCheckpoints(segmented.id), [saved]);
  const reuse = await queue.db.query(
    "SELECT segments_at_claim FROM job_attempts WHERE job_id = $1 ORDER BY dispatch_number",
    [segmented.id],
  );
  assert.deepEqual(reuse.rows.map((row) => row.segments_at_claim), [0, 1]);
}));
