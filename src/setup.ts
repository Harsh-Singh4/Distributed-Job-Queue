import { db } from "./db.ts";
import { prepareStorage } from "./config.ts";
import { checkBucket, configureUploadCors } from "./storage.ts";

try {
  await prepareStorage();
  await checkBucket();

  await configureUploadCors();
  await db.query(`
    CREATE TABLE IF NOT EXISTS accounts (
      id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
      username text NOT NULL UNIQUE,
      role text NOT NULL CHECK (role IN ('admin', 'member')),
      password_hash text,
      enrollment_hash text,
      enrollment_expires_at timestamptz,
      session_epoch bigint NOT NULL DEFAULT 0,
      CHECK ((enrollment_hash IS NULL) = (enrollment_expires_at IS NULL)),
      CHECK ((password_hash IS NULL) <> (enrollment_hash IS NULL))
    );
    CREATE TABLE IF NOT EXISTS account_sessions (
      token_hash text PRIMARY KEY,
      account_id uuid NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      account_epoch bigint NOT NULL,
      expires_at timestamptz NOT NULL
    );
    CREATE INDEX IF NOT EXISTS account_sessions_by_account ON account_sessions (account_id);
    CREATE INDEX IF NOT EXISTS account_sessions_by_expiry ON account_sessions (expires_at);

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
      ADD COLUMN IF NOT EXISTS input_sha256 text CHECK (input_sha256 ~ '^[0-9a-f]{64}$'),
      ADD COLUMN IF NOT EXISTS client_id text,
      ADD COLUMN IF NOT EXISTS source_bytes integer CHECK (source_bytes > 0),
      ADD COLUMN IF NOT EXISTS target_height int NOT NULL DEFAULT 720 CHECK (target_height >= 2),
      ADD COLUMN IF NOT EXISTS run_kind text NOT NULL DEFAULT 'whole'
        CHECK (run_kind IN ('whole', 'encode', 'assemble')),
      ADD COLUMN IF NOT EXISTS segment_plan jsonb,
      ADD COLUMN IF NOT EXISTS segment_total int NOT NULL DEFAULT 0 CHECK (segment_total >= 0),
      ADD COLUMN IF NOT EXISTS segments_done int NOT NULL DEFAULT 0 CHECK (segments_done BETWEEN 0 AND segment_total),
      ADD COLUMN IF NOT EXISTS encoder_fingerprint text,
      ADD COLUMN IF NOT EXISTS priority smallint NOT NULL DEFAULT 1 CHECK (priority BETWEEN 0 AND 2),
      ADD COLUMN IF NOT EXISTS first_claimed_at timestamptz;

    CREATE TABLE IF NOT EXISTS multipart_uploads (
      id uuid PRIMARY KEY,
      source_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
      file_name text NOT NULL,
      byte_size integer NOT NULL CHECK (byte_size BETWEEN 1 AND 536870912),
      heights int[] NOT NULL,
      priority smallint NOT NULL CHECK (priority BETWEEN 0 AND 2),
      storage_id text,
      expires_at timestamptz NOT NULL DEFAULT now() + interval '24 hours'
    );
    ALTER TABLE multipart_uploads
      ADD COLUMN IF NOT EXISTS state text NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'queued', 'rejected', 'expired')),
      ADD COLUMN IF NOT EXISTS client_id text;
    CREATE INDEX IF NOT EXISTS multipart_uploads_pending_by_client
      ON multipart_uploads (client_id, expires_at) WHERE state = 'pending';
    CREATE INDEX IF NOT EXISTS multipart_uploads_by_expiry
      ON multipart_uploads (expires_at) WHERE storage_id IS NOT NULL;

    CREATE TABLE IF NOT EXISTS job_submissions (
      submission_key text PRIMARY KEY,
      request_fingerprint text NOT NULL CHECK (request_fingerprint ~ '^[0-9a-f]{64}$'),
      upload_id uuid NOT NULL UNIQUE REFERENCES jobs(id) DEFERRABLE INITIALLY DEFERRED
    );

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
    ALTER TABLE job_attempts
      ADD COLUMN IF NOT EXISTS dispatch_number bigint,
      ADD COLUMN IF NOT EXISTS aged_dispatch boolean NOT NULL DEFAULT false,
      ADD COLUMN IF NOT EXISTS segments_at_claim int;

    CREATE TABLE IF NOT EXISTS queue_scheduler (
      id int PRIMARY KEY CHECK (id = 1),
      successful_claims bigint NOT NULL DEFAULT 0
    );
    INSERT INTO queue_scheduler (id) VALUES (1) ON CONFLICT DO NOTHING;

    UPDATE jobs AS job SET first_claimed_at = history.first_started_at
    FROM (SELECT job_id, min(started_at) AS first_started_at FROM job_attempts GROUP BY job_id) AS history
    WHERE job.id = history.job_id AND job.first_claimed_at IS NULL;
    UPDATE jobs SET first_claimed_at = started_at
    WHERE first_claimed_at IS NULL AND started_at IS NOT NULL;

    CREATE INDEX IF NOT EXISTS job_attempts_by_job ON job_attempts (job_id, started_at);
    CREATE INDEX IF NOT EXISTS jobs_active_by_client
      ON jobs (client_id, upload_id) WHERE state IN ('queued', 'running');
    CREATE INDEX IF NOT EXISTS jobs_by_upload
      ON jobs (upload_id, target_height) WHERE upload_id IS NOT NULL;
    CREATE INDEX IF NOT EXISTS jobs_queue_order
      ON jobs (created_at, id) WHERE state = 'queued';
    CREATE INDEX IF NOT EXISTS jobs_runnable_by_time
      ON jobs (available_at) WHERE state = 'queued';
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
