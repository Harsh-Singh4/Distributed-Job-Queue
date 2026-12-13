import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

export async function demoSession(base) {
  if (process.env.QUEUE_DEMO_SESSION_FILE) {
    const cookie = (await readFile(process.env.QUEUE_DEMO_SESSION_FILE, "utf8")).trim();
    assert.match(cookie, /^(?:__Host-video_queue_session|video_queue_dev_session)=[A-Za-z0-9_-]{43}$/);
    return cookie;
  }
  const { QUEUE_DEMO_USERNAME: username, QUEUE_DEMO_PASSWORD: password } = process.env;
  assert.ok(username && password, "Set QUEUE_DEMO_USERNAME and QUEUE_DEMO_PASSWORD for a test account.");
  const response = await fetch(base + "/auth/login", {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ username, password }),
  });
  assert.equal(response.status, 204, await response.text());
  const cookie = response.headers.get("Set-Cookie")?.split(";")[0];
  assert.ok(cookie);
  return cookie;
}
