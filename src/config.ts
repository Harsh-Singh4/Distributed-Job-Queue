import { existsSync } from "node:fs";
import { mkdir } from "node:fs/promises";
import { hostname } from "node:os";
import { resolve } from "node:path";

if (existsSync(".env")) {
  process.loadEnvFile(".env");
}

function integerSetting(name: string, defaultValue: number, minimum = 1) {
  const value = Number(process.env[name] ?? defaultValue);
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new Error(name + " must be an integer of at least " + minimum + ".");
  }
  return value;
}

const port = integerSetting("PORT", 3000);
const root = resolve(process.env.DATA_DIR ?? ".data");
const leaseMs = integerSetting("QUEUE_LEASE_MS", 60_000);
const heartbeatMs = integerSetting("QUEUE_HEARTBEAT_MS", 15_000);

if (heartbeatMs * 2 >= leaseMs) {
  throw new Error("QUEUE_HEARTBEAT_MS must be less than half of QUEUE_LEASE_MS.");
}

export const config = {
  port,
  api: {
    bindHost: process.env.API_BIND_HOST ?? "127.0.0.1",
    publicPort: integerSetting("API_PUBLIC_PORT", port),
    publicOrigin: process.env.API_PUBLIC_ORIGIN,
    instance: process.env.API_INSTANCE ?? "standalone",
    trustedProxy: process.env.API_TRUSTED_PROXY,
    legacyOutputDir: process.env.API_LEGACY_OUTPUT_DIR,
  },
  databaseUrl:
    process.env.DATABASE_URL ?? "postgresql://video_queue:video_queue@127.0.0.1:5433/video_queue",
  ffmpeg: process.env.FFMPEG_PATH ?? "ffmpeg",
  ffprobe: process.env.FFPROBE_PATH ?? "ffprobe",
  ffmpegTimeoutMs: integerSetting("FFMPEG_TIMEOUT_MS", 600_000),
  attemptTimeoutMs: integerSetting("WORKER_ATTEMPT_TIMEOUT_MS", 30 * 60_000),
  storage: {
    requestTimeoutMs: integerSetting("S3_REQUEST_TIMEOUT_MS", 10_000),
    transferTimeoutMs: integerSetting("S3_TRANSFER_TIMEOUT_MS", 60_000),
    transferBudgetMs: integerSetting("S3_TRANSFER_BUDGET_MS", 120_000),
  },
  maxUploadBytes: 512 * 1024 * 1024,
  workerId: process.env.WORKER_ID ?? hostname() + ":" + process.pid,
  localJobs: process.env.QUEUE_LOCAL_JOBS !== "false",
  leaseMs,
  heartbeatMs,
  maxAttempts: integerSetting("QUEUE_MAX_ATTEMPTS", 3),
  queueAging: process.env.QUEUE_AGING_ENABLED !== "false",
  overdueAfterMs: integerSetting("QUEUE_OVERDUE_AFTER_MS", 300_000),
  sourceCache: {
    directory: resolve(process.env.SOURCE_CACHE_DIR ?? resolve(root, "source-cache")),
    maxBytes: integerSetting("SOURCE_CACHE_MAX_BYTES", 0, 0),
  },
  uploadEndpoint: process.env.S3_UPLOAD_ENDPOINT,
  redisUrl: process.env.REDIS_URL ?? "redis://127.0.0.1:6380",
  rateNamespace: process.env.QUEUE_RATE_NAMESPACE ?? "distributed-video-queue",
  submissionBurst: integerSetting("QUEUE_SUBMISSION_BURST", 6),
  submissionsPerMinute: integerSetting("QUEUE_SUBMISSIONS_PER_MINUTE", 6),
  clientActiveJobs: integerSetting("QUEUE_CLIENT_ACTIVE_JOBS", 8),
  clientActiveBytes: integerSetting("QUEUE_CLIENT_ACTIVE_BYTES", 2 * 1024 * 1024 * 1024),
  s3: {
    endpoint: process.env.S3_ENDPOINT ?? "http://127.0.0.1:8333",
    region: process.env.S3_REGION ?? "us-east-1",
    bucket: process.env.S3_BUCKET ?? "video-queue",
    credentials: {
      accessKeyId: process.env.S3_ACCESS_KEY_ID ?? "video-queue",
      secretAccessKey: process.env.S3_SECRET_ACCESS_KEY ?? "video-queue-local-secret",
    },
  },
  paths: {
    incoming: resolve(root, "incoming"),
    work: resolve(root, "work"),
    outputs: resolve(root, "outputs"),
  },
};

export async function prepareStorage() {
  await Promise.all(Object.values(config.paths).map((path) => mkdir(path, { recursive: true })));
}
