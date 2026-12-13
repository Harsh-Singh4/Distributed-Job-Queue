import assert from "node:assert/strict";
import { createHash, randomUUID, X509Certificate } from "node:crypto";
import { copyFile, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

const [fixture] = process.argv.slice(2);
assert.ok(fixture, "Pass a video fixture larger than 8 MiB that renders quickly, and set QUEUE_BROWSER_CREDENTIALS_FILE.");
const credentials = JSON.parse(await readFile(process.env.QUEUE_BROWSER_CREDENTIALS_FILE, "utf8"));
const { chromium } = await import(process.env.PLAYWRIGHT_MODULE ?? "playwright-core");
const base = process.env.QUEUE_DEMO_URL ?? "https://127.0.0.1:3000";
const cert = new X509Certificate(await readFile(process.env.NODE_EXTRA_CA_CERTS ?? ".tls/localhost.pem"));
const pin = createHash("sha256").update(cert.publicKey.export({ type: "spki", format: "der" })).digest("base64");
const folder = await mkdtemp(join(tmpdir(), "queue-browser-qa-"));
const name = "browser-qa-" + randomUUID().slice(0, 8) + ".mp4";
const file = join(folder, name);
await copyFile(fixture, file);
const browser = await chromium.launch({ channel: "msedge", headless: true, args: ["--ignore-certificate-errors-spki-list=" + pin] });
try {
  const page = await browser.newPage({ acceptDownloads: true });
  await page.goto(base);
  assert.equal(new URL(page.url()).protocol, "https:");
  await page.getByLabel("Username").fill(credentials.username);
  await page.getByLabel("Password", { exact: true }).fill(credentials.password);
  await page.getByRole("button", { name: "Sign in", exact: true }).click();
  await page.getByRole("button", { name: "Sign out" }).waitFor();

  let hold;
  const blocked = new Promise((resolve) => { hold = resolve; });
  const parts = [];
  const statuses = [];
  page.on("response", (response) => {
    const url = new URL(response.url());
    if (url.pathname.startsWith("/uploads/") || url.searchParams.has("partNumber")) {
      statuses.push(response.request().method() + " " + (url.searchParams.get("partNumber") ?? url.pathname.split("/").at(-1)) + " " + response.status());
    }
  });
  await page.route((url) => url.searchParams.has("partNumber"), async (route) => {
    if (route.request().method() === "PUT") {
      const part = Number(new URL(route.request().url()).searchParams.get("partNumber"));
      parts.push(part);
      if (part === 2 && parts.filter((number) => number === 2).length === 1) {
        hold(route);
        return;
      }
    }
    await route.continue();
  });
  await page.locator("#video").setInputFiles(file);
  await page.getByRole("button", { name: "Queue conversion" }).click();
  const pending = await Promise.race([blocked, delay(20_000, null, { ref: false })]);
  assert.ok(pending, "The upload did not reach its second part.");
  await page.getByRole("button", { name: "Pause upload" }).click();
  await page.getByText("Upload paused. Resume to send the remaining parts.", { exact: true }).waitFor();
  await pending.abort().catch(() => {});
  const completed = page.waitForResponse((response) => response.url().endsWith("/complete"), { timeout: 30_000 })
    .catch(async (error) => { throw new Error("Upload did not finish: " + await page.locator("#upload-message").innerText()
      + " (" + statuses.join(", ") + ")", { cause: error }); });
  await page.getByRole("button", { name: "Resume upload" }).click();
  const response = await completed;
  assert.equal(response.status(), 202, await response.text());
  const job = await response.json();
  assert.deepEqual(parts, [1, 2, 2]);

  const link = page.locator('[data-id="' + job.id + '"]').getByRole("link", { name: "Download MP4" });
  await link.waitFor({ timeout: 120_000 });
  const download = page.waitForEvent("download");
  await link.click();
  assert.equal(await (await download).failure(), null);
  await page.getByRole("button", { name: "Sign out" }).click();
  await page.getByRole("button", { name: "Sign in", exact: true }).waitFor();
  const denied = await page.evaluate(async (id) => (await fetch("/jobs/" + id)).status, job.id);
  assert.equal(denied, 401);
  console.log(JSON.stringify({ signIn: "passed", pausedAt: 2, parts, download: "passed", signedOut: denied }));
} finally {
  await browser.close();
  await rm(folder, { recursive: true, force: true });
}
