import { setTimeout as delay } from "node:timers/promises";
import { db } from "./db.ts";
import { prepareStorage } from "./config.ts";
import { checkBucket } from "./storage.ts";

try {
  await prepareStorage();
  for (let attempt = 0; ; attempt++) {
    try {
      await checkBucket();
      break;
    } catch (error) {
      if (attempt === 5) throw error;
      await delay(1000);
    }
  }

  await db.query(`
    CREATE TABLE IF NOT EXISTS jobs (
      id uuid PRIMARY KEY,
      file_name text NOT NULL,
      input_path text NOT NULL,
      output_path text,
      preset text NOT NULL DEFAULT 'mp4-720',
      state text NOT NULL DEFAULT 'queued'
        CHECK (state IN ('queued', 'running', 'succeeded', 'failed')),
      created_at timestamptz NOT NULL DEFAULT now(),
      started_at timestamptz,
      finished_at timestamptz,
      last_error text,
      CHECK ((state = 'succeeded') = (output_path IS NOT NULL))
    );

    ALTER TABLE jobs
      ADD COLUMN IF NOT EXISTS storage_backend text NOT NULL DEFAULT 'local'
        CHECK (storage_backend IN ('local', 's3')),
      ADD COLUMN IF NOT EXISTS available_at timestamptz NOT NULL DEFAULT now(),
      ADD COLUMN IF NOT EXISTS worker_id text,
      ADD COLUMN IF NOT EXISTS lease_token uuid,
      ADD COLUMN IF NOT EXISTS lease_until timestamptz,
      ADD COLUMN IF NOT EXISTS attempt_count int NOT NULL DEFAULT 0 CHECK (attempt_count >= 0);

    CREATE TABLE IF NOT EXISTS job_attempts (
      lease_token uuid PRIMARY KEY,
      job_id uuid NOT NULL REFERENCES jobs(id),
      worker_id text NOT NULL,
      started_at timestamptz NOT NULL,
      finished_at timestamptz,
      state text NOT NULL DEFAULT 'running' CHECK (state IN ('running', 'succeeded', 'failed', 'expired')),
      error text
    );
    CREATE INDEX IF NOT EXISTS job_attempts_by_job ON job_attempts (job_id, started_at);
    CREATE INDEX IF NOT EXISTS jobs_queue_order
      ON jobs (created_at, id) WHERE state = 'queued';
    CREATE INDEX IF NOT EXISTS jobs_expiring_leases
      ON jobs (lease_until, id) WHERE state = 'running';

    -- Stage 2 can leave an interrupted legacy job running without a lease.
    UPDATE jobs SET state = 'queued', started_at = NULL
    WHERE state = 'running' AND lease_token IS NULL;
  `);
  console.log("PostgreSQL job queue and private media bucket are ready.");
} finally {
  await db.end();
}
