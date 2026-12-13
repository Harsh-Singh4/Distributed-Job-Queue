import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { promisify } from "node:util";
import { Pool } from "pg";

export async function withQueue(check: (queue: typeof import("../src/db.ts")) => Promise<void>) {
  if (existsSync(".env")) process.loadEnvFile(".env");
  const connectionString = process.env.DATABASE_URL
    ?? "postgresql://video_queue:video_queue@127.0.0.1:5433/video_queue";
  const admin = new Pool({ connectionString, connectionTimeoutMillis: 5000 });
  const schema = "queue_test_" + randomUUID().replaceAll("-", "");
  let queue: typeof import("../src/db.ts") | undefined;

  try {
    await admin.query("CREATE SCHEMA " + schema);
    const isolatedUrl = new URL(connectionString);
    const options = isolatedUrl.searchParams.get("options");
    isolatedUrl.searchParams.set("options", [options, "-csearch_path=" + schema].filter(Boolean).join(" "));
    process.env.DATABASE_URL = isolatedUrl.toString();
    process.env.QUEUE_MAX_ATTEMPTS = "3";
    process.env.QUEUE_OVERDUE_AFTER_MS = "300000";
    await promisify(execFile)(process.execPath, ["--import", "tsx", "src/setup.ts"]);
    queue = await import("../src/db.ts");
    await check(queue);
  } finally {
    await queue?.db.end();
    try {
      await admin.query("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
    } finally {
      await admin.end();
    }
  }
}
