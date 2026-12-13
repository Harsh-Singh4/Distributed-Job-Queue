import { createHash, randomBytes, scrypt, timingSafeEqual } from "node:crypto";
import { db } from "./db.ts";

const params = { N: 32768, r: 8, p: 3, maxmem: 64 * 1024 * 1024 };
function derive(password: string, salt: Buffer) {
  return new Promise<Buffer>((resolve, reject) => {
    scrypt(password, salt, 32, params, (error, key) => error ? reject(error) : resolve(key));
  });
}
export const sessionLifetime = 12 * 60 * 60;
export type Account = { id: string; username: string; role: "admin" | "member" };
export const validUsername = /^[a-z0-9][a-z0-9_-]{2,31}$/;
export const validToken = /^[A-Za-z0-9_-]{43}$/;

export function strongPassword(value: unknown): value is string {
  return typeof value === "string" && [...value].length >= 14 && Buffer.byteLength(value) <= 256;
}

function digest(token: string) {
  return createHash("sha256").update(token).digest("hex");
}

export async function hashPassword(password: string) {
  const salt = randomBytes(16);
  const hash = await derive(password, salt);
  return salt.toString("hex") + "." + hash.toString("hex");
}

export async function verifyPassword(password: string, record: string | null) {
  const [salt, expected] = (record ?? "0".repeat(32) + "." + "0".repeat(64)).split(".");
  const actual = await derive(password, Buffer.from(salt, "hex"));
  return Boolean(record) && timingSafeEqual(actual, Buffer.from(expected, "hex"));
}

export async function provisionAccount(username: string, role: Account["role"], reset = false) {
  if (!validUsername.test(username)) throw new Error("Use 3 to 32 lowercase letters, numbers, underscores, or hyphens.");
  const token = randomBytes(32).toString("base64url");
  const result = reset ? await db.query(`
    WITH changed AS (
      UPDATE accounts SET password_hash = NULL, enrollment_hash = $2, session_epoch = session_epoch + 1,
        enrollment_expires_at = now() + interval '24 hours' WHERE username = $1 RETURNING id
    )
    DELETE FROM account_sessions WHERE account_id IN (SELECT id FROM changed)
    RETURNING account_id
  `, [username, digest(token)]) : await db.query(`
    INSERT INTO accounts (username, role, enrollment_hash, enrollment_expires_at)
    VALUES ($1, $3, $2, now() + interval '24 hours') RETURNING id
  `, [username, digest(token), role]);
  if (!reset && result.rowCount !== 1) throw new Error("The account could not be created.");
  if (reset) {
    const { rowCount } = await db.query("SELECT id FROM accounts WHERE username = $1 AND enrollment_hash = $2",
      [username, digest(token)]);
    if (rowCount !== 1) throw new Error("The account could not be reset.");
  }
  return token;
}

export async function loginAccount(username: string, password: string) {
  const { rows: [account] } = await db.query<Account & { password_hash: string | null }>(
    "SELECT id, username, role, password_hash FROM accounts WHERE username = $1", [username],
  );
  const valid = await verifyPassword(password, account?.password_hash ?? null);
  if (valid) return { id: account.id, username: account.username, role: account.role, proof: account.password_hash! };
}

export async function enrollAccount(username: string, token: string, password: string) {
  const code = digest(token);
  const eligible = await db.query(`
    SELECT id FROM accounts WHERE username = $1 AND enrollment_hash = $2 AND enrollment_expires_at > now()
  `, [username, code]);
  if (eligible.rowCount !== 1) return undefined;
  const proof = await hashPassword(password);
  const { rows: [account] } = await db.query<Account>(`
    UPDATE accounts SET password_hash = $3, enrollment_hash = NULL, enrollment_expires_at = NULL
    WHERE username = $1 AND enrollment_hash = $2 AND enrollment_expires_at > now()
    RETURNING id, username, role
  `, [username, code, proof]);
  return account ? { ...account, proof } : undefined;
}

export async function issueSession(account: Account & { proof: string }) {
  const token = randomBytes(32).toString("base64url");
  const { rowCount } = await db.query(`
    WITH verified AS MATERIALIZED (
      SELECT id, session_epoch FROM accounts WHERE id = $1 AND password_hash = $2 FOR UPDATE
    )
    INSERT INTO account_sessions (token_hash, account_id, account_epoch, expires_at)
    SELECT $3, id, session_epoch, now() + $4::int * interval '1 second' FROM verified
  `, [account.id, account.proof, digest(token), sessionLifetime]);
  return rowCount === 1 ? token : undefined;
}

export async function sessionAccount(token: string | undefined) {
  if (!token || !validToken.test(token)) return undefined;
  const { rows: [account] } = await db.query<Account>(`
    SELECT a.id, a.username, a.role FROM account_sessions s JOIN accounts a ON a.id = s.account_id
    WHERE s.token_hash = $1 AND s.expires_at > now() AND s.account_epoch = a.session_epoch AND a.password_hash IS NOT NULL
  `, [digest(token)]);
  return account;
}

export async function revokeSession(token: string | undefined) {
  if (token && validToken.test(token)) await db.query("DELETE FROM account_sessions WHERE token_hash = $1", [digest(token)]);
}

export function purgeExpiredSessions() {
  return db.query("DELETE FROM account_sessions WHERE expires_at <= now()");
}

export function accountOwner(account: Account) {
  return "account:" + account.id;
}

export function canReadOwner(account: Account, owner: string | null) {
  return owner === accountOwner(account) || (account.role === "admin" && !owner?.startsWith("account:"));
}
