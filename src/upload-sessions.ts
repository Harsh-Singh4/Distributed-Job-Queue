import type { PoolClient } from "pg";
import { db, priorities, type JobPriority } from "./db.ts";
import { checkClientCapacity, withClientQuota } from "./quota.ts";
import {
  abortMultipartObject, completeMultipartObject, createMultipartObject, deleteObject, listMultipartParts, objectSize, signedUploadPart,
} from "./storage.ts";

export const partSize = 8 * 1024 * 1024;

export class UploadProblem extends Error {
  constructor(readonly status: number, message: string) {
    super(message);
  }
}

export type UploadSession = {
  id: string;
  source_id: string;
  file_name: string;
  byte_size: number;
  client_id: string | null;
  heights: number[];
  priority: number;
  storage_id: string | null;
  state: "pending" | "queued" | "rejected" | "expired";
  expires_at: Date;
};

type OpenUpload = UploadSession & { storage_id: string };

export function multipartKey(session: UploadSession) {
  return "inputs/multipart/" + session.source_id;
}

export function multipartSubmissionKey(id: string) {
  return "multipart/" + id.toLowerCase();
}

export function partCount(session: UploadSession) {
  return Math.ceil(session.byte_size / partSize);
}

function ensureActive(session: UploadSession) {
  if (session.state === "rejected") throw new UploadProblem(422, "This upload could not be read as a video.");
  if (session.state === "expired" || session.expires_at.getTime() <= Date.now()) {
    throw new UploadProblem(410, "This upload expired. Start a new upload.");
  }
}

export async function findUploadSession(id: string, clientId?: string, connection: typeof db | PoolClient = db) {
  const { rows } = await connection.query<UploadSession>(`
    SELECT * FROM multipart_uploads WHERE id = $1
      AND ($2::text IS NULL OR client_id IS NULL OR client_id = $2)
  `, [id, clientId ?? null]);
  if (!rows[0]) throw new UploadProblem(404, "Upload session not found.");
  return rows[0];
}

export async function registerUpload(
  id: string, fileName: string, bytes: number, heights: number[], priority: JobPriority, clientId?: string,
) {
  const band = priorities.indexOf(priority);
  async function register(connection: typeof db | PoolClient) {
    const found = await connection.query<UploadSession>("SELECT * FROM multipart_uploads WHERE id = $1", [id]);
    let session = found.rows[0];
    if (!session) {
      if (clientId) await checkClientCapacity(connection, clientId, bytes, 0);
      const inserted = await connection.query<UploadSession>(`
        INSERT INTO multipart_uploads (id, file_name, byte_size, heights, priority, client_id)
        VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (id) DO NOTHING RETURNING *
      `, [id, fileName, bytes, heights, band, clientId ?? null]);
      session = inserted.rows[0] ?? await findUploadSession(id, clientId, connection);
    }
    if (clientId && session.client_id !== null && session.client_id !== clientId) {
      throw new UploadProblem(404, "Upload session not found.");
    }
    if (session.file_name !== fileName || session.byte_size !== bytes || session.priority !== band
      || session.heights.join(",") !== heights.join(",")) {
      throw new UploadProblem(409, "This upload session already belongs to a different file or settings.");
    }
    if (clientId && session.client_id === null && session.state === "pending" && session.expires_at.getTime() > Date.now()) {
      // A resume can adopt a pending session from before quota enforcement.
      await checkClientCapacity(connection, clientId, bytes, 0);
      const updated = await connection.query<UploadSession>(`
        UPDATE multipart_uploads SET client_id = $2 WHERE id = $1 AND client_id IS NULL AND state = 'pending'
        RETURNING *
      `, [id, clientId]);
      session = updated.rows[0] ?? await findUploadSession(id, clientId, connection);
    }
    return session;
  }
  return clientId ? withClientQuota(clientId, register) : register(db);
}

export async function openMultipartUpload(session: UploadSession): Promise<OpenUpload> {
  ensureActive(session);
  if (session.storage_id) return { ...session, storage_id: session.storage_id };

  const key = multipartKey(session);
  const candidate = await createMultipartObject(key);
  const { rowCount } = await db.query(`
    UPDATE multipart_uploads SET storage_id = $2
    WHERE id = $1 AND state = 'pending' AND storage_id IS NULL AND expires_at > clock_timestamp()
  `, [session.id, candidate]);
  if (rowCount === 1) return { ...session, storage_id: candidate };

  // The candidate is safe to discard after a definitive lost compare-and-set.
  await abortMultipartObject(key, candidate).catch((error: unknown) => {
    console.warn("Could not discard an unused multipart session " + session.id, error);
  });
  const current = await findUploadSession(session.id);
  ensureActive(current);
  if (!current.storage_id) throw new Error("Storage upload could not be initialized.");
  return { ...current, storage_id: current.storage_id };
}

function expectedPartBytes(session: UploadSession, part: number) {
  return Math.min(partSize, session.byte_size - ((part - 1) * partSize));
}

export function signPart(session: OpenUpload, part: number) {
  if (session.state !== "pending") throw new UploadProblem(409, "This upload is already queued.");
  if (!Number.isInteger(part) || part < 1 || part > partCount(session)) {
    throw new UploadProblem(400, "Part number is outside this upload.");
  }
  const seconds = Math.min(300, Math.floor((session.expires_at.getTime() - Date.now()) / 1000));
  if (seconds < 1) throw new UploadProblem(410, "This upload expired. Start a new upload.");
  return signedUploadPart(multipartKey(session), session.storage_id, part, expectedPartBytes(session, part), seconds);
}

async function sourceIsComplete(session: UploadSession) {
  const size = await objectSize(multipartKey(session));
  if (size === undefined) return false;
  if (size !== session.byte_size) throw new Error("The assembled upload has an unexpected length.");
  return true;
}

export async function confirmedUploadParts(session: OpenUpload) {
  try {
    const parts = await listMultipartParts(multipartKey(session), session.storage_id);
    return parts.flatMap((part) => {
      const number = part.PartNumber;
      if (number === undefined || number < 1 || number > partCount(session)
        || part.Size !== expectedPartBytes(session, number) || !part.ETag) return [];
      return [{ PartNumber: number, ETag: part.ETag }];
    }).sort((a, b) => a.PartNumber - b.PartNumber);
  } catch (error) {
    if ((error as Error).name !== "NoSuchUpload") throw error;
    if (await sourceIsComplete(session)) return null;
    throw new UploadProblem(410, "Storage no longer has this upload. Start a new upload.");
  }
}

export async function assembleUpload(session: OpenUpload) {
  const parts = await confirmedUploadParts(session);
  if (parts === null) return;
  if (parts.length !== partCount(session) || parts.some((part, index) => part.PartNumber !== index + 1)) {
    throw new UploadProblem(409, "Some video parts are missing. Resume the upload first.");
  }
  try {
    await completeMultipartObject(multipartKey(session), session.storage_id, parts);
  } catch (error) {
    if (!(await sourceIsComplete(session))) throw error;
  }
}

export async function rejectUpload(session: UploadSession) {
  const { rowCount } = await db.query(
    "UPDATE multipart_uploads SET state = 'rejected' WHERE id = $1 AND state = 'pending'", [session.id],
  );
  if (rowCount === 1) await deleteObject(multipartKey(session), AbortSignal.timeout(10_000));
}

export async function purgeExpiredUploads() {
  const { rows } = await db.query<OpenUpload>(`
    WITH expired AS (
      SELECT id FROM multipart_uploads
      WHERE expires_at <= clock_timestamp() - interval '5 minutes' AND storage_id IS NOT NULL
      ORDER BY expires_at LIMIT 20 FOR UPDATE SKIP LOCKED
    )
    UPDATE multipart_uploads AS upload
    SET state = CASE WHEN upload.state = 'pending' THEN 'expired' ELSE upload.state END
    FROM expired WHERE upload.id = expired.id RETURNING upload.*
  `);
  for (const session of rows) {
    try {
      await abortMultipartObject(multipartKey(session), session.storage_id);
      if (session.state !== "queued") await deleteObject(multipartKey(session), AbortSignal.timeout(10_000));
      await db.query("UPDATE multipart_uploads SET storage_id = NULL WHERE id = $1 AND storage_id = $2",
        [session.id, session.storage_id]);
    } catch (error) {
      console.warn("Could not clean up expired upload " + session.id, error);
    }
  }
}
