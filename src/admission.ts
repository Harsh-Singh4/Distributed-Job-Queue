import { createHash } from "node:crypto";
import type { Request, RequestHandler } from "express";
import { createClient } from "redis";
import { config } from "./config.ts";

const redis = createClient({
  url: config.redisUrl,
  disableOfflineQueue: true,
  socket: { connectTimeout: 2000 },
});
redis.on("error", (error) => console.error("Rate limit store:", error.message));
void redis.connect().catch((error: unknown) => console.error("Could not connect to rate limit store", error));

const namespace = "{" + config.rateNamespace + "}";

class AdmissionUnavailable extends Error {
  constructor(cause: unknown) {
    super("Upload controls are temporarily unavailable. Try again shortly.", { cause });
  }
}

async function redisOperation<T>(action: (client: typeof redis) => Promise<T>) {
  try {
    return await action(redis.withAbortSignal(AbortSignal.timeout(1500)));
  } catch (error) {
    throw new AdmissionUnavailable(error);
  }
}

function peerIp(request: Request) {
  return "ip:" + (request.ip ?? request.socket.remoteAddress);
}

// Redis checks all applicable buckets before spending any tokens.
const takeTokens = `
  local time = redis.call('TIME')
  local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
  local available = {}
  local wait = 0
  for i, key in ipairs(KEYS) do
    local capacity = tonumber(ARGV[2*i-1])
    local period = tonumber(ARGV[2*i])
    local stored = redis.call('HMGET', key, 'tokens', 'at')
    local elapsed = math.max(0, now - (tonumber(stored[2]) or now))
    available[i] = math.min(capacity, (tonumber(stored[1]) or capacity) + elapsed / period)
    if available[i] < 1 then
      wait = math.max(wait, math.ceil((1 - available[i]) * period))
    end
  end
  if wait > 0 then return wait end
  for i, key in ipairs(KEYS) do
    redis.call('HSET', key, 'tokens', available[i] - 1, 'at', now)
    redis.call('PEXPIRE', key, math.ceil(tonumber(ARGV[2*i-1]) * tonumber(ARGV[2*i])))
  end
  return 0
`;

type Bucket = { scope: string; capacity: number; refillMs: number };

async function waitForTokens(buckets: Bucket[]) {
  return Number(await redisOperation((client) => client.eval(takeTokens, {
    keys: buckets.map(({ scope }) => namespace + ":rate:" + scope),
    arguments: buckets.flatMap(({ capacity, refillMs }) => [String(capacity), String(refillMs)]),
  })));
}

function rateLimited(response: Parameters<RequestHandler>[1], waitMs: number) {
  response.set("Retry-After", String(Math.max(1, Math.ceil(waitMs / 1000))));
  response.status(429).json({ code: "rate_limited", error: "Too many requests. Try again in a moment." });
}

export function limitMutation(kind: "submission" | "part"): RequestHandler {
  const capacity = kind === "part" ? 64 : config.submissionBurst;
  const refillMs = kind === "part" ? 1000 : 60_000 / config.submissionsPerMinute;
  return async (request, response, next) => {
    const ip = peerIp(request);
    const owner: string = response.locals.clientId;
    const buckets = [{ scope: kind + ":owner:" + owner, capacity, refillMs }];
    buckets.push({ scope: kind + ":network:" + ip, capacity: capacity * 10, refillMs: refillMs / 10 });
    const wait = await waitForTokens(buckets);
    if (wait > 0) {
      rateLimited(response, wait);
      return;
    }
    response.locals.clientId = owner;
    next();
  };
}

export const limitCredentials: RequestHandler = async (request, response, next) => {
  const username: unknown = request.body?.username;
  const account = createHash("sha256").update(typeof username === "string" ? username.slice(0, 64) : "").digest("hex");
  const wait = await waitForTokens([
    { scope: "auth:network:" + peerIp(request), capacity: 16, refillMs: 5000 },
    { scope: "auth:account:" + account, capacity: 8, refillMs: 30_000 },
  ]);
  if (wait > 0) rateLimited(response, wait);
  else next();
};

export function isAdmissionUnavailable(error: unknown) {
  return error instanceof AdmissionUnavailable;
}

export function closeAdmission() {
  if (redis.isOpen) redis.destroy();
}
