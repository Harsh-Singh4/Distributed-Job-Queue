import { Pool } from "pg";
import { config } from "./config.ts";

export type JobState = "queued" | "running" | "succeeded" | "failed";

export type Job = {
  id: string;
  file_name: string;
  input_path: string;
  output_path: string | null;
  preset: string;
  state: JobState;
  created_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
  last_error: string | null;
};

export const db = new Pool({ connectionString: config.databaseUrl, connectionTimeoutMillis: 5000 });
db.on("error", (error) => console.error("Idle database connection failed", error.message));

export async function enqueue(id: string, fileName: string, inputPath: string) {
  const result = await db.query<Job>(
    "INSERT INTO jobs (id, file_name, input_path) VALUES ($1, $2, $3) RETURNING *",
    [id, fileName, inputPath],
  );
  return result.rows[0];
}

export async function findJob(id: string) {
  const result = await db.query<Job>("SELECT * FROM jobs WHERE id = $1", [id]);
  return result.rows[0];
}

export async function recentJobs() {
  const result = await db.query<Job>(
    "SELECT * FROM jobs ORDER BY created_at DESC, id DESC LIMIT 25",
  );
  return result.rows;
}

export async function claimJob() {
  const result = await db.query<Job>(`
    WITH candidate AS (
      SELECT id
      FROM jobs
      WHERE state = 'queued'
      ORDER BY created_at, id
      LIMIT 1
      FOR UPDATE SKIP LOCKED
    )
    UPDATE jobs
    SET state = 'running', started_at = now()
    FROM candidate
    WHERE jobs.id = candidate.id
    RETURNING jobs.*
  `);
  return result.rows[0];
}

type JobOutcome = { state: "succeeded"; output: string } | { state: "failed"; error: string };

export async function finishJob(id: string, outcome: JobOutcome) {
  const result = await db.query(
    `UPDATE jobs
     SET state = $2, output_path = $3, last_error = $4, finished_at = now()
     WHERE id = $1 AND state = 'running'`,
    [
      id,
      outcome.state,
      outcome.state === "succeeded" ? outcome.output : null,
      outcome.state === "failed" ? outcome.error : null,
    ],
  );
  if (result.rowCount !== 1) {
    throw new Error("Could not update the running job " + id);
  }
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
    downloadUrl: job.state === "succeeded" ? "/jobs/" + job.id + "/output" : null,
  };
}
