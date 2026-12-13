import { createHmac, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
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
const clientCookie = "video_queue_client";
let cookieSecret: string | undefined;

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

async function signClient(id: string) {
  if (!cookieSecret) {
    const key = namespace + ":client-cookie-secret";
    await redisOperation((client) => client.set(key, randomBytes(32).toString("hex"), { NX: true }));
    const secret = await redisOperation((client) => client.get(key));
    if (!secret) throw new AdmissionUnavailable("Missing client cookie secret");
    cookieSecret = secret;
  }
  return createHmac("sha256", cookieSecret).update(id).digest("base64url");
}

async function browserClient(request: Request) {
  const cookie = request.headers.cookie?.split(";").map((value) => value.trim())
    .find((value) => value.startsWith(clientCookie + "="))?.slice(clientCookie.length + 1);
  const match = cookie?.match(/^([a-f0-9-]{36})\.([A-Za-z0-9_-]{43})$/);
  if (!match) return undefined;
  const expected = await signClient(match[1]);
  if (!timingSafeEqual(Buffer.from(match[2]), Buffer.from(expected))) return undefined;
  return "browser:" + match[1];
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
    const owner = await browserClient(request) ?? ip;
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

export const createBrowserClient: RequestHandler = async (request, response) => {
  response.set("Cache-Control", "no-store");
  if (!(await browserClient(request))) {
    const wait = await waitForTokens([{ scope: "new-client:" + peerIp(request), capacity: 4, refillMs: 150_000 }]);
    if (wait > 0) {
      rateLimited(response, wait);
      return;
    }
    const id = randomUUID();
    response.cookie(clientCookie, id + "." + await signClient(id), {
      httpOnly: true, sameSite: "strict", secure: request.secure, maxAge: 30 * 24 * 60 * 60_000,
    });
  }
  response.status(204).end();
};

export function isAdmissionUnavailable(error: unknown) {
  return error instanceof AdmissionUnavailable;
}

export function closeAdmission() {
  if (redis.isOpen) redis.destroy();
}
