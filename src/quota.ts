import type { PoolClient } from "pg";
import { config } from "./config.ts";
import { db } from "./db.ts";

export class QuotaExceeded extends Error {
  constructor(readonly code: "active_jobs" | "active_bytes", message: string) {
    super(message);
  }
}

export async function withClientQuota<T>(clientId: string, action: (connection: PoolClient) => Promise<T>) {
  const connection = await db.connect();
  let releaseError: Error | undefined;
  try {
    await connection.query("BEGIN ISOLATION LEVEL READ COMMITTED");
    // Only API admission takes this lock. Workers can still claim and finish jobs.
    await connection.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [clientId]);
    const result = await action(connection);
    await connection.query("COMMIT");
    return result;
  } catch (error) {
    try {
      await connection.query("ROLLBACK");
    } catch (rollbackError) {
      releaseError = rollbackError as Error;
    }
    throw error;
  } finally {
    connection.release(releaseError);
  }
}

export async function checkClientCapacity(
  connection: typeof db | PoolClient, clientId: string, bytes: number, jobs: number, sourceId?: string | null,
) {
  const { rows: [usage] } = await connection.query<{ bytes: string; jobs: string; has_source: boolean }>(`
    WITH active_sources AS (
      SELECT upload_id, max(source_bytes) AS bytes, count(*) AS jobs
      FROM jobs WHERE client_id = $1 AND state IN ('queued', 'running')
      GROUP BY upload_id
    )
    SELECT COALESCE(sum(bytes), 0) + (
             SELECT COALESCE(sum(byte_size), 0) FROM multipart_uploads
             WHERE client_id = $1 AND state = 'pending' AND expires_at > statement_timestamp()
           ) AS bytes,
           COALESCE(sum(jobs), 0) AS jobs,
           COALESCE(bool_or(upload_id = $2::uuid), false) AS has_source
    FROM active_sources
  `, [clientId, sourceId ?? null]);
  if (jobs > 0 && Number(usage.jobs) + jobs > config.clientActiveJobs) {
    throw new QuotaExceeded("active_jobs", "Your conversion queue is full. Wait for a job to finish, then try again.");
  }
  if (bytes > 0 && !usage.has_source && Number(usage.bytes) + bytes > config.clientActiveBytes) {
    throw new QuotaExceeded("active_bytes", "Your active uploads have reached their byte limit. Try again after a conversion finishes or a pending upload expires.");
  }
}
