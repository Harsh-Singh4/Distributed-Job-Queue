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
      ADD COLUMN IF NOT EXISTS attempt_count int NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
      ADD COLUMN IF NOT EXISTS upload_id uuid,
      ADD COLUMN IF NOT EXISTS target_height int NOT NULL DEFAULT 720 CHECK (target_height >= 2),
      ADD COLUMN IF NOT EXISTS run_kind text NOT NULL DEFAULT 'whole'
        CHECK (run_kind IN ('whole', 'encode', 'assemble')),
      ADD COLUMN IF NOT EXISTS segment_plan jsonb,
      ADD COLUMN IF NOT EXISTS segment_total int NOT NULL DEFAULT 0 CHECK (segment_total >= 0),
      ADD COLUMN IF NOT EXISTS segments_done int NOT NULL DEFAULT 0 CHECK (segments_done BETWEEN 0 AND segment_total),
      ADD COLUMN IF NOT EXISTS encoder_fingerprint text;

    CREATE TABLE IF NOT EXISTS job_segments (
      job_id uuid NOT NULL REFERENCES jobs(id),
      segment_index int NOT NULL CHECK (segment_index >= 0),
      object_key text NOT NULL,
      sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
      created_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (job_id, segment_index)
    );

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
