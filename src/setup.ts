import { db } from "./db.ts";
import { prepareStorage } from "./config.ts";

try {
  await prepareStorage();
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
    CREATE INDEX IF NOT EXISTS jobs_queue_order
      ON jobs (created_at, id) WHERE state = 'queued';
  `);
  console.log("PostgreSQL job queue is ready.");
} finally {
  await db.end();
}
