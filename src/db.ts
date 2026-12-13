import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { Pool, type PoolClient, type QueryResultRow } from "pg";
import { config } from "./config.ts";
import { segmentCount, type SegmentPlan } from "./segments.ts";

export type JobState = "queued" | "running" | "succeeded" | "failed";
export const priorities = ["low", "normal", "high"] as const;
export type JobPriority = typeof priorities[number];

export type Job = {
  id: string;
  file_name: string;
  input_path: string;
  input_sha256: string | null;
  client_id: string | null;
  source_bytes: number | null;
  output_path: string | null;
  storage_backend: "local" | "s3";
  preset: string;
  upload_id: string | null;
  target_height: number;
  run_kind: "whole" | "encode" | "assemble";
  segment_plan: SegmentPlan | null;
  segment_total: number;
  segments_done: number;
  encoder_fingerprint: string | null;
  state: JobState;
  created_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
  last_error: string | null;
  available_at: Date;
  worker_id: string | null;
  lease_token: string | null;
  attempt_count: number;
  priority: number;
  first_claimed_at: Date | null;
};

export type Claim = Job & {
  lease_token: string;
  worker_id: string;
  dispatch_number: string;
  aged_dispatch: boolean;
};

export const db = new Pool({
  connectionString: config.databaseUrl,
  connectionTimeoutMillis: 5000,
  statement_timeout: 5000,
  query_timeout: 6000,
});
db.on("error", (error) => console.error("Idle database connection failed", error.message));

// Each call runs one complete database transaction without file or network work.
async function queueQuery<T extends QueryResultRow>(sql: string, args: unknown[], connection?: PoolClient) {
  if (connection) return connection.query<T>(sql, args);
  for (let retry = 0; ; retry++) {
    try {
      return await db.query<T>(sql, args);
    } catch (error) {
      const code = (error as { code?: string }).code;
      if ((code !== "40P01" && code !== "40001") || retry === 2) throw error;
      await delay(25 * (retry + 1) + Math.floor(Math.random() * 25));
    }
  }
}

export async function enqueueRenditions(
  uploadId: string, fileName: string, inputKey: string, heights: number[], plan: SegmentPlan | null,
  priority: JobPriority = "normal", submission?: { key: string; fingerprint: string },
  multipart?: { id: string; sha256: string },
  admission?: { clientId: string; bytes: number; connection: PoolClient },
) {
  // A conflicting key skips the entire insert. A separate lookup can then see the winner.
  const result = await queueQuery<Job>(
    `WITH ready_upload AS (
       UPDATE multipart_uploads SET state = 'queued', client_id = COALESCE(client_id, $13::text)
       WHERE id = $12::uuid AND source_id = $1::uuid AND state = 'pending' AND expires_at > clock_timestamp()
         AND ($13::text IS NULL OR client_id IS NULL OR client_id = $13::text)
       RETURNING id
     ), registered AS (
       INSERT INTO job_submissions (submission_key, request_fingerprint, upload_id)
       SELECT $9::text, $10::text, $1::uuid
       WHERE $9::text IS NOT NULL AND ($12::uuid IS NULL OR EXISTS (SELECT 1 FROM ready_upload))
       ON CONFLICT (submission_key) DO NOTHING
       RETURNING upload_id
     )
     INSERT INTO jobs (
       id, upload_id, file_name, input_path, storage_backend, preset, created_at,
       target_height, run_kind, segment_plan, segment_total, priority, input_sha256, client_id, source_bytes
     )
     SELECT id, $1, $2, $3, 's3', 'mp4-' || height,
            clock_timestamp() + ord * interval '1 microsecond',
            height, CASE WHEN $6::jsonb IS NULL THEN 'whole' ELSE 'encode' END, $6, $7, $8, $11, $13, $14
     FROM unnest($4::uuid[], $5::int[]) WITH ORDINALITY AS renditions(id, height, ord)
     WHERE $9::text IS NULL OR EXISTS (SELECT 1 FROM registered)
     RETURNING *`,
    [uploadId, fileName, inputKey, heights.map((_, i) => i === 0 ? uploadId : randomUUID()), heights,
      plan === null ? null : JSON.stringify(plan), plan === null ? 0 : segmentCount(plan), priorities.indexOf(priority),
      submission?.key ?? null, submission?.fingerprint ?? null, multipart?.sha256 ?? null, multipart?.id ?? null,
      admission?.clientId ?? null, admission?.bytes ?? null],
    admission?.connection,
  );
  if (result.rows.length === 0) return [];
  const byHeight = new Map(result.rows.map((job) => [job.target_height, job]));
  return heights.map((height) => byHeight.get(height)!);
}

export async function findSubmission(key: string, connection: typeof db | PoolClient = db) {
  const { rows } = await connection.query<Job & { request_fingerprint: string }>(`
    SELECT jobs.*, submission.request_fingerprint
    FROM job_submissions AS submission
    JOIN jobs ON jobs.upload_id = submission.upload_id
    WHERE submission.submission_key = $1
    ORDER BY jobs.target_height
  `, [key]);
  return rows.length > 0 ? { fingerprint: rows[0].request_fingerprint, jobs: rows } : undefined;
}

export async function enqueue(id: string, fileName: string, inputKey: string) {
  return (await enqueueRenditions(id, fileName, inputKey, [720], null))[0];
}

export async function findJob(id: string, connection: typeof db | PoolClient = db) {
  const result = await connection.query<Job>("SELECT * FROM jobs WHERE id = $1", [id]);
  return result.rows[0];
}

export async function recentJobs(clientId?: string, includeLegacy = false) {
  const result = await db.query<Job>(`
    SELECT * FROM jobs WHERE $1::text IS NULL OR client_id = $1
      OR ($2 AND (client_id IS NULL OR client_id NOT LIKE 'account:%'))
    ORDER BY created_at DESC, id DESC LIMIT 25
  `, [clientId ?? null, includeLegacy]);
  return result.rows;
}

export async function claimJob(encoderFingerprint?: string, aging = config.queueAging) {
  // Serialize the short dispatch decision so both workers share one successful-claim count.
  const result = await queueQuery<Claim>(`
    WITH turn AS MATERIALIZED (
      SELECT successful_claims + 1 AS dispatch_number FROM queue_scheduler WHERE id = 1 FOR UPDATE
    ), candidate AS (
      SELECT jobs.id, turn.dispatch_number, lane.overdue
      FROM jobs CROSS JOIN turn
      CROSS JOIN LATERAL (
        SELECT $7::boolean AND turn.dispatch_number % 10 = 0
          AND jobs.available_at <= statement_timestamp() - $8::double precision * interval '1 millisecond' AS overdue
      ) AS lane
      WHERE state = 'queued' AND available_at <= statement_timestamp() AND attempt_count < $1
        AND ($2::boolean OR storage_backend = 's3')
        AND (run_kind <> 'encode' OR ($6::text IS NOT NULL
          AND (encoder_fingerprint IS NULL OR encoder_fingerprint = $6)))
      ORDER BY lane.overdue DESC,
        CASE WHEN lane.overdue THEN available_at END,
        CASE WHEN NOT lane.overdue THEN priority END DESC,
        created_at, jobs.id
      LIMIT 1 FOR UPDATE OF jobs SKIP LOCKED
    ), claimed AS (
      UPDATE jobs
      SET state = 'running', started_at = clock_timestamp(), finished_at = NULL,
          first_claimed_at = COALESCE(first_claimed_at, clock_timestamp()),
          worker_id = $3, lease_token = $4,
          lease_until = clock_timestamp() + $5::int * interval '1 millisecond',
          attempt_count = attempt_count + 1
      FROM candidate WHERE jobs.id = candidate.id
      RETURNING jobs.*, candidate.dispatch_number, candidate.overdue AS aged_dispatch
    ), counted AS (
      UPDATE queue_scheduler SET successful_claims = claimed.dispatch_number
      FROM claimed WHERE queue_scheduler.id = 1
    ), recorded AS (
      INSERT INTO job_attempts (
        job_id, lease_token, worker_id, started_at, dispatch_number, aged_dispatch, segments_at_claim
      )
      SELECT id, lease_token, worker_id, started_at, dispatch_number, aged_dispatch, segments_done FROM claimed
    )
    SELECT * FROM claimed
  `, [
    config.maxAttempts, config.localJobs, config.workerId, randomUUID(), config.leaseMs,
    encoderFingerprint ?? null, aging, config.overdueAfterMs,
  ]);
  return result.rows[0];
}

export async function queueMetrics() {
  const result = await db.query<{
    priority: number; runnable: number; oldest_runnable_ms: number | null; p95_first_claim_ms: number | null;
  }>(`
    SELECT bands.priority,
      count(jobs.id) FILTER (WHERE state = 'queued' AND available_at <= statement_timestamp())::int AS runnable,
      max(EXTRACT(epoch FROM statement_timestamp() - available_at) * 1000)
        FILTER (WHERE state = 'queued' AND available_at <= statement_timestamp())::float8 AS oldest_runnable_ms,
      percentile_cont(0.95) WITHIN GROUP (
        ORDER BY GREATEST(0, EXTRACT(epoch FROM first_claimed_at - created_at) * 1000)::float8
      ) FILTER (WHERE first_claimed_at IS NOT NULL) AS p95_first_claim_ms
    FROM (VALUES (0), (1), (2)) AS bands(priority)
    LEFT JOIN jobs ON jobs.priority = bands.priority
    GROUP BY bands.priority ORDER BY bands.priority DESC
  `);
  return result.rows.map((row) => ({
    priority: priorities[row.priority],
    runnable: row.runnable,
    oldestRunnableMs: row.oldest_runnable_ms,
    p95FirstClaimMs: row.p95_first_claim_ms,
  }));
}

export async function renewLease(claim: Claim) {
  const result = await queueQuery(`
    WITH locked AS MATERIALIZED (
      SELECT id, lease_until FROM jobs
      WHERE id = $1 AND state = 'running' AND lease_token = $2
      FOR UPDATE
    )
    UPDATE jobs
    SET lease_until = clock_timestamp() + $3::int * interval '1 millisecond'
    FROM locked WHERE jobs.id = locked.id AND locked.lease_until > clock_timestamp()
  `, [claim.id, claim.lease_token, config.leaseMs]);
  return result.rowCount === 1;
}

export async function reapExpiredJobs() {
  const result = await queueQuery(`
    WITH expired AS (
      SELECT id, lease_token FROM jobs
      WHERE state = 'running' AND lease_until <= clock_timestamp()
      ORDER BY lease_until, id
      LIMIT 25 FOR UPDATE SKIP LOCKED
    ), released AS (
      UPDATE jobs
      SET state = CASE WHEN attempt_count < $1 THEN 'queued' ELSE 'failed' END,
          available_at = clock_timestamp() + LEAST(30, attempt_count * 2) * (0.75 + random() * 0.25) * interval '1 second',
          finished_at = CASE WHEN attempt_count >= $1 THEN clock_timestamp() END,
          last_error = 'The worker lease expired before conversion finished.',
          lease_token = NULL, lease_until = NULL
      FROM expired
      WHERE jobs.id = expired.id AND jobs.lease_token = expired.lease_token
        AND jobs.lease_until <= clock_timestamp()
      RETURNING expired.lease_token, jobs.last_error
    )
    UPDATE job_attempts
    SET state = 'expired', finished_at = clock_timestamp(), error = released.last_error
    FROM released
    WHERE job_attempts.lease_token = released.lease_token AND job_attempts.state = 'running'
  `, [config.maxAttempts]);
  return result.rowCount ?? 0;
}

export type JobOutcome =
  | { state: "succeeded"; output: string }
  | { state: "failed"; error: string; retryable: boolean };

export async function finishJob(claim: Claim, outcome: JobOutcome) {
  const error = outcome.state === "failed" ? outcome.error : null;
  // Evaluate the deadline after acquiring the row lock, even if a lock holder did not update it.
  const settle = () => queueQuery(`
    WITH locked AS MATERIALIZED (
      SELECT id, lease_until FROM jobs
      WHERE id = $1 AND state = 'running' AND lease_token = $2
      FOR UPDATE
    ), settled AS (
      UPDATE jobs
      SET state = CASE WHEN $5::boolean AND attempt_count < $6 THEN 'queued' ELSE $3 END,
          available_at = clock_timestamp() + LEAST(30, attempt_count * 2) * (0.75 + random() * 0.25) * interval '1 second',
          finished_at = CASE WHEN NOT ($5::boolean AND attempt_count < $6) THEN clock_timestamp() END,
          output_path = $4, last_error = $7, lease_token = NULL, lease_until = NULL
      FROM locked WHERE jobs.id = locked.id AND locked.lease_until > clock_timestamp()
      RETURNING jobs.id
    )
    UPDATE job_attempts
    SET state = $3, finished_at = clock_timestamp(), error = $7
    FROM settled
    WHERE job_attempts.job_id = settled.id AND job_attempts.lease_token = $2
  `, [
    claim.id, claim.lease_token, outcome.state, outcome.state === "succeeded" ? outcome.output : null,
    outcome.state === "failed" && outcome.retryable, config.maxAttempts, error,
  ]);
  try {
    return (await settle()).rowCount === 1;
  } catch (error) {
    // A disconnect can hide a successful commit. The attempt-specific pointer is authoritative.
    if (outcome.state === "succeeded") {
      const persisted = await findJob(claim.id);
      if (persisted?.state === "succeeded" && persisted.output_path === outcome.output) return true;
    }
    throw error;
  }
}

export type Checkpoint = { segment_index: number; object_key: string; sha256: string };

export async function readCheckpoints(id: string) {
  const result = await db.query<Checkpoint>(
    "SELECT segment_index, object_key, sha256 FROM job_segments WHERE job_id = $1 ORDER BY segment_index",
    [id],
  );
  return result.rows;
}

export async function retiredAttempts(id: string) {
  const result = await db.query<{ lease_token: string }>(
    "SELECT lease_token FROM job_attempts WHERE job_id = $1 AND state IN ('failed', 'expired')",
    [id],
  );
  return result.rows.map(({ lease_token }) => lease_token);
}

export async function commitCheckpoint(claim: Claim, checkpoint: Checkpoint, fingerprint: string) {
  try {
    const result = await queueQuery<{ run_kind: "encode" | "assemble" }>(`
      WITH locked AS MATERIALIZED (
        SELECT id, lease_until, segments_done, segment_total, encoder_fingerprint FROM jobs
        WHERE id = $1 AND state = 'running' AND lease_token = $2 AND run_kind = 'encode'
        FOR UPDATE
      ), saved AS (
        INSERT INTO job_segments (job_id, segment_index, object_key, sha256)
        SELECT id, $3, $4, $5 FROM locked
        WHERE lease_until > clock_timestamp() AND segments_done = $3 AND $3 < segment_total
          AND (encoder_fingerprint IS NULL OR encoder_fingerprint = $6)
        ON CONFLICT (job_id, segment_index) DO NOTHING
        RETURNING job_id
      ), advanced AS (
        UPDATE jobs
        SET segments_done = segments_done + 1, encoder_fingerprint = $6,
            run_kind = CASE WHEN segments_done + 1 = segment_total THEN 'assemble' ELSE 'encode' END,
            state = CASE WHEN segments_done + 1 = segment_total THEN 'queued' ELSE 'running' END,
            available_at = CASE WHEN segments_done + 1 = segment_total THEN clock_timestamp() ELSE available_at END,
            attempt_count = CASE WHEN segments_done + 1 = segment_total THEN 0 ELSE attempt_count END,
            lease_token = CASE WHEN segments_done + 1 = segment_total THEN NULL ELSE lease_token END,
            lease_until = CASE WHEN segments_done + 1 = segment_total THEN NULL ELSE lease_until END
        FROM saved WHERE jobs.id = saved.job_id
        RETURNING jobs.id, jobs.run_kind
      ), settled AS (
        UPDATE job_attempts
        SET state = 'succeeded', finished_at = clock_timestamp()
        FROM advanced
        WHERE job_attempts.job_id = advanced.id AND lease_token = $2 AND advanced.run_kind = 'assemble'
      )
      SELECT run_kind FROM advanced
    `, [claim.id, claim.lease_token, checkpoint.segment_index, checkpoint.object_key, checkpoint.sha256, fingerprint]);
    return result.rows[0]?.run_kind;
  } catch (error) {
    // The commit may have succeeded before the worker lost the database reply.
    const result = await db.query<Checkpoint>(
      "SELECT segment_index, object_key, sha256 FROM job_segments WHERE job_id = $1 AND segment_index = $2",
      [claim.id, checkpoint.segment_index],
    );
    const saved = result.rows[0];
    if (saved?.object_key === checkpoint.object_key && saved.sha256 === checkpoint.sha256) {
      return checkpoint.segment_index + 1 === claim.segment_total ? "assemble" : "encode";
    }
    if (saved) return undefined;
    throw error;
  }
}

export async function retryJob(id: string, connection?: PoolClient) {
  const result = await queueQuery<Job>(`
    UPDATE jobs
    SET state = 'queued', available_at = clock_timestamp(), attempt_count = 0,
        worker_id = NULL, started_at = NULL, finished_at = NULL, last_error = NULL
    WHERE id = $1 AND state = 'failed'
    RETURNING *
  `, [id], connection);
  return result.rows[0];
}

export function publicJob(job: Job) {
  return {
    id: job.id,
    fileName: job.file_name,
    preset: job.preset,
    priority: priorities[job.priority],
    uploadId: job.upload_id,
    targetHeight: job.target_height,
    phase: job.run_kind,
    segmentsDone: job.segments_done,
    segmentTotal: job.segment_total,
    state: job.state,
    error: job.last_error,
    createdAt: job.created_at,
    startedAt: job.started_at,
    firstClaimedAt: job.first_claimed_at,
    finishedAt: job.finished_at,
    availableAt: job.available_at,
    attemptCount: job.attempt_count,
    workerId: job.worker_id,
    downloadUrl: job.state === "succeeded" ? "/jobs/" + job.id + "/output" : null,
  };
}
