import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { Pool, type QueryResultRow } from "pg";
import { config } from "./config.ts";

export type JobState = "queued" | "running" | "succeeded" | "failed";

export type Job = {
  id: string;
  file_name: string;
  input_path: string;
  output_path: string | null;
  storage_backend: "local" | "s3";
  preset: string;
  state: JobState;
  created_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
  last_error: string | null;
  available_at: Date;
  worker_id: string | null;
  lease_token: string | null;
  attempt_count: number;
};

export type Claim = Job & { lease_token: string; worker_id: string };

export const db = new Pool({
  connectionString: config.databaseUrl,
  connectionTimeoutMillis: 5000,
  statement_timeout: 5000,
  query_timeout: 6000,
});
db.on("error", (error) => console.error("Idle database connection failed", error.message));

// Each call runs one complete database transaction without file or network work.
async function queueQuery<T extends QueryResultRow>(sql: string, args: (string | number | boolean | null)[]) {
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

export async function enqueue(id: string, fileName: string, inputKey: string) {
  const result = await queueQuery<Job>(
    "INSERT INTO jobs (id, file_name, input_path, storage_backend) VALUES ($1, $2, $3, 's3') RETURNING *",
    [id, fileName, inputKey],
  );
  return result.rows[0];
}

export async function findJob(id: string) {
  const result = await db.query<Job>("SELECT * FROM jobs WHERE id = $1", [id]);
  return result.rows[0];
}

export async function recentJobs() {
  const result = await db.query<Job>("SELECT * FROM jobs ORDER BY created_at DESC, id DESC LIMIT 25");
  return result.rows;
}

export async function claimJob() {
  const result = await queueQuery<Claim>(`
    WITH candidate AS (
      SELECT id FROM jobs
      WHERE state = 'queued' AND available_at <= clock_timestamp() AND attempt_count < $1
        AND ($2::boolean OR storage_backend = 's3')
      ORDER BY created_at, id
      LIMIT 1 FOR UPDATE SKIP LOCKED
    ), claimed AS (
      UPDATE jobs
      SET state = 'running', started_at = clock_timestamp(), finished_at = NULL,
          worker_id = $3, lease_token = $4,
          lease_until = clock_timestamp() + $5::int * interval '1 millisecond',
          attempt_count = attempt_count + 1
      FROM candidate WHERE jobs.id = candidate.id
      RETURNING jobs.*
    ), recorded AS (
      INSERT INTO job_attempts (job_id, lease_token, worker_id, started_at)
      SELECT id, lease_token, worker_id, started_at FROM claimed
    )
    SELECT * FROM claimed
  `, [config.maxAttempts, config.localJobs, config.workerId, randomUUID(), config.leaseMs]);
  return result.rows[0];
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
          available_at = clock_timestamp() + LEAST(30, attempt_count * 2) * interval '1 second',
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
  const result = await queueQuery(`
    WITH locked AS MATERIALIZED (
      SELECT id, lease_until FROM jobs
      WHERE id = $1 AND state = 'running' AND lease_token = $2
      FOR UPDATE
    ), settled AS (
      UPDATE jobs
      SET state = CASE WHEN $5::boolean AND attempt_count < $6 THEN 'queued' ELSE $3 END,
          available_at = clock_timestamp() + LEAST(30, attempt_count * 2) * interval '1 second',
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
  return result.rowCount === 1;
}

export async function retryJob(id: string) {
  const result = await queueQuery<Job>(`
    UPDATE jobs
    SET state = 'queued', available_at = clock_timestamp(), attempt_count = 0,
        worker_id = NULL, started_at = NULL, finished_at = NULL, last_error = NULL
    WHERE id = $1 AND state = 'failed'
    RETURNING *
  `, [id]);
  return result.rows[0];
}

export function publicJob(job: Job) {
  return {
    id: job.id,
    fileName: job.file_name,
    preset: job.preset,
    state: job.state,
    error: job.last_error,
    createdAt: job.created_at,
    startedAt: job.started_at,
    finishedAt: job.finished_at,
    availableAt: job.available_at,
    attemptCount: job.attempt_count,
    workerId: job.worker_id,
    downloadUrl: job.state === "succeeded" ? "/jobs/" + job.id + "/output" : null,
  };
}
