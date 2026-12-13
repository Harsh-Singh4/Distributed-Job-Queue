import express, { Router, type Request, type RequestHandler } from "express";
import {
  accountOwner, enrollAccount, issueSession, loginAccount, revokeSession, sessionAccount, sessionLifetime,
  strongPassword, validToken, validUsername,
} from "./accounts.ts";
import { limitCredentials } from "./admission.ts";
import { config } from "./config.ts";

const publicOrigin = new URL(config.api.publicOrigin ?? "http://127.0.0.1:" + config.api.publicPort);
const tls = publicOrigin.protocol === "https:";
if (!tls && !["127.0.0.1", "::1", "localhost"].includes(config.api.bindHost)) {
  throw new Error("A non-loopback API must use an HTTPS public origin.");
}
const origins = new Set([publicOrigin.origin]);
if (["localhost", "127.0.0.1"].includes(publicOrigin.hostname)) {
  const alias = new URL(publicOrigin);
  alias.hostname = publicOrigin.hostname === "localhost" ? "127.0.0.1" : "localhost";
  origins.add(alias.origin);
}
const cookieName = tls ? "__Host-video_queue_session" : "video_queue_dev_session";
const cookieOptions = { path: "/", httpOnly: true, secure: tls, sameSite: "strict" as const };
const uploadOrigin = new URL(config.uploadEndpoint ?? config.s3.endpoint).origin;

function token(request: Request) {
  const values = request.headers.cookie?.split(";").map((value) => value.trim())
    .filter((value) => value.startsWith(cookieName + "=")) ?? [];
  return values.length === 1 ? values[0].slice(cookieName.length + 1) : undefined;
}

export const securityHeaders: RequestHandler = (_request, response, next) => {
  response.set({
    "Content-Security-Policy": "default-src 'none'; base-uri 'none'; frame-ancestors 'none';"
      + " object-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; form-action 'self';"
      + " connect-src 'self' " + uploadOrigin,
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Permissions-Policy": "camera=(), microphone=(), geolocation=()",
    "Cross-Origin-Resource-Policy": "same-origin",
  });
  next();
};

export const verifyRequestOrigin: RequestHandler = (request, response, next) => {
  if (tls && !request.secure) {
    response.status(400).json({ error: "Use the HTTPS address for this queue." });
    return;
  }
  const origin = request.get("Origin");
  const fetchSite = request.get("Sec-Fetch-Site");
  if (!["GET", "HEAD", "OPTIONS"].includes(request.method)
    && ((origin !== undefined && !origins.has(origin)) || fetchSite === "cross-site" || fetchSite === "same-site")) {
    response.status(403).json({ error: "This request must come from the queue site." });
    return;
  }
  next();
};

export const requireAccount: RequestHandler = async (request, response, next) => {
  const account = await sessionAccount(token(request));
  if (!account) {
    response.status(401).json({ error: "Sign in to continue." });
    return;
  }
  response.locals.account = account;
  response.locals.clientId = accountOwner(account);
  next();
};

let authWork = 0;
function credentials(enroll: boolean): RequestHandler {
  return async (request, response) => {
    const { username, password, code } = request.body ?? {};
    if (typeof username !== "string" || !validUsername.test(username) || !strongPassword(password)
      || (enroll && (typeof code !== "string" || !validToken.test(code)))) {
      response.status(400).json({ error: "Enter a valid username and a password of at least 14 characters." });
      return;
    }
    if (authWork >= 4) {
      response.set("Retry-After", "2").status(429).json({ error: "Sign-in is busy. Try again shortly." });
      return;
    }
    authWork++;
    try {
      const account = enroll ? await enrollAccount(username, code, password) : await loginAccount(username, password);
      const session = account ? await issueSession(account) : undefined;
      if (!session) {
        response.status(401).json({ error: enroll ? "The setup code is invalid or expired." : "The username or password is incorrect." });
        return;
      }
      await revokeSession(token(request));
      response.cookie(cookieName, session, { ...cookieOptions, maxAge: sessionLifetime * 1000 });
      response.status(204).end();
    } finally {
      authWork--;
    }
  };
}

export const authRoutes = Router();
authRoutes.use((_request, response, next) => { response.set("Cache-Control", "no-store"); next(); });
authRoutes.post("/login", express.json({ limit: "2kb" }), limitCredentials, credentials(false));
authRoutes.post("/enroll", express.json({ limit: "2kb" }), limitCredentials, credentials(true));
authRoutes.get("/session", requireAccount, (_request, response) => { response.json(response.locals.account); });
authRoutes.post("/logout", async (request, response) => {
  await revokeSession(token(request));
  response.clearCookie(cookieName, cookieOptions);
  response.status(204).end();
});
