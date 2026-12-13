import { setTimeout as delay } from "node:timers/promises";
import { config } from "./config.ts";

export class StorageFailure extends Error {
  constructor(operation: string, cause: unknown, readonly retryable: boolean, readonly attempts: number) {
    super("Object storage could not " + operation + ".", { cause });
    // Keep S3 protocol errors recognizable to callers handling missing objects and ranges.
    this.name = cause instanceof Error ? cause.name : "StorageFailure";
  }
}

const transportCodes = new Set([
  "ECONNRESET", "ECONNREFUSED", "ENETUNREACH", "EHOSTUNREACH", "ETIMEDOUT", "EPIPE",
  "EAI_AGAIN", "ENOTFOUND", "ERR_STREAM_PREMATURE_CLOSE", "ERR_HTTP_CONTENT_LENGTH_MISMATCH",
]);
const transientNames = new Set(["RequestTimeout", "RequestTimeoutException", "TimeoutError", "SlowDown", "Throttling", "ThrottlingException"]);
const localFileCodes = new Set(["ENOSPC", "EDQUOT", "EACCES", "EPERM", "EEXIST", "ENOENT", "EISDIR", "EMFILE"]);

type Failure = { code?: string; name?: string; $metadata?: { httpStatusCode?: number } };

function isTransient(error: Failure) {
  const status = error?.$metadata?.httpStatusCode ?? 0;
  return status === 408 || status === 429 || status >= 500
    || transportCodes.has(error?.code ?? "") || transientNames.has(error?.name ?? "");
}

type Options = { signal?: AbortSignal; timeoutMs?: number; budgetMs?: number; attempts?: number };

export async function withStorage<T>(operation: string, action: (signal: AbortSignal) => Promise<T>, options: Options = {}) {
  const budget = AbortSignal.timeout(options.budgetMs ?? 30_000);
  const overall = options.signal ? AbortSignal.any([options.signal, budget]) : budget;
  const maxAttempts = options.attempts ?? 3;

  for (let attempt = 1; ; attempt++) {
    options.signal?.throwIfAborted();
    const deadline = AbortSignal.timeout(options.timeoutMs ?? config.storage.requestTimeoutMs);
    try {
      return await action(AbortSignal.any([overall, deadline]));
    } catch (error) {
      options.signal?.throwIfAborted();
      const fault = error as Failure;
      if (localFileCodes.has(fault?.code ?? "") && !fault.$metadata) throw error;
      const cause = budget.aborted ? budget.reason : deadline.aborted ? deadline.reason : error;
      const retryable = budget.aborted || deadline.aborted || isTransient(fault);
      if (!retryable || attempt >= maxAttempts || overall.aborted) {
        throw new StorageFailure(operation, cause, retryable, attempt);
      }

      const cap = Math.min(2000, 250 * 2 ** (attempt - 1));
      const jitter = Math.round(cap / 2 + Math.random() * cap / 2);
      console.warn("Storage could not " + operation + " on attempt " + attempt + "; retrying in " + jitter + " ms.");
      try {
        await delay(jitter, undefined, { signal: overall });
      } catch {
        options.signal?.throwIfAborted();
        throw new StorageFailure(operation, budget.reason, true, attempt);
      }
    }
  }
}

export function transferOptions(signal?: AbortSignal) {
  return { signal, timeoutMs: config.storage.transferTimeoutMs, budgetMs: config.storage.transferBudgetMs };
}
