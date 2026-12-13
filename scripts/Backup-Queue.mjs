import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { createCipheriv, createDecipheriv, randomBytes, scryptSync } from "node:crypto";
import { createReadStream, createWriteStream, existsSync } from "node:fs";
import { appendFile, mkdir, open, readFile, rename, stat, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { PassThrough, Readable, Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";

if (existsSync(".env")) process.loadEnvFile(".env");
const [action, path, retain] = process.argv.slice(2);
assert.ok(["create", "restore"].includes(action) && path && (!retain || (action === "restore" && retain === "--retain")),
  "Usage: node scripts/Backup-Queue.mjs create|restore DIRECTORY [--retain]");
assert.ok(process.env.QUEUE_BACKUP_KEY_FILE, "Set QUEUE_BACKUP_KEY_FILE to your private backup passphrase file.");
const password = (await readFile(process.env.QUEUE_BACKUP_KEY_FILE, "utf8")).trim();
assert.ok(Buffer.byteLength(password) >= 24, "Use a randomly generated backup passphrase of at least 24 bytes.");

const run = promisify(execFile);
const folder = resolve(path);
const helper = "distributed-video-queue:local";
const compose = ["compose", "--profile", "api", "--profile", "workers"];
const stores = ["db", "storage", "redis"];
const members = { db: "/var/lib/postgresql/data", storage: "/data", redis: "/data", legacy: "/legacy-outputs" };
const snapshotSql = `SELECT json_build_object(
  'jobs', (SELECT count(*) FROM jobs),
  'accounts', (SELECT count(*) FROM accounts),
  'checkpoints', (SELECT count(*) FROM job_segments),
  'sample', (SELECT json_build_object('input',input_path,'hash',input_sha256,'output',output_path)
    FROM jobs WHERE state='succeeded' AND storage_backend='s3' AND input_sha256 IS NOT NULL
    ORDER BY created_at DESC LIMIT 1)
  )`;
const magic = Buffer.from("DVQBAK01");
const headerBytes = magic.length + 16 + 12;

async function docker(args, env = process.env) {
  const result = await run("docker", args, { env, windowsHide: true, maxBuffer: 2 * 1024 * 1024 });
  return result.stdout.trim();
}

function streamingDocker(args) {
  const child = spawn("docker", args, { windowsHide: true, stdio: ["pipe", "pipe", "inherit"] });
  const settled = new Promise((resolve, reject) => {
    child.once("error", reject);
    child.once("close", (status) => status === 0 ? resolve() : reject(new Error("Docker archive command failed with status " + status)));
  });
  child.stderr?.resume();
  return { child, settled };
}

function encryptionKey(salt) {
  return scryptSync(password, salt, 32, { N: 32768, r: 8, p: 3, maxmem: 64 * 1024 * 1024 });
}

async function seal(id, member, source) {
  const file = join(folder, member + ".dvqbak");
  const temp = file + ".part";
  const salt = randomBytes(16);
  const nonce = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", encryptionKey(salt), nonce);
  cipher.setAAD(Buffer.from(id + ":" + member));
  await writeFile(temp, Buffer.concat([magic, salt, nonce]), { flag: "wx", mode: 0o600 });
  await pipeline(source, cipher, createWriteStream(temp, { flags: "a" }));
  assert.ok((await stat(temp)).size > headerBytes, "The archive contained no bytes for " + member);
  await appendFile(temp, cipher.getAuthTag());
  return { temp, file };
}

async function decrypt(id, member, destination) {
  const file = join(folder, member + ".dvqbak");
  const { size } = await stat(file);
  assert.ok(size > headerBytes + 16, "Incomplete archive for " + member);
  const header = Buffer.alloc(headerBytes);
  const tag = Buffer.alloc(16);
  const held = await open(file);
  try {
    assert.equal((await held.read(header, 0, header.length, 0)).bytesRead, header.length);
    assert.equal((await held.read(tag, 0, tag.length, size - tag.length)).bytesRead, tag.length);
  } finally {
    await held.close();
  }
  assert.ok(magic.equals(header.subarray(0, magic.length)), "Invalid backup format.");
  const cipher = createDecipheriv("aes-256-gcm",
    encryptionKey(header.subarray(magic.length, magic.length + 16)), header.subarray(magic.length + 16));
  cipher.setAAD(Buffer.from(id + ":" + member));
  cipher.setAuthTag(tag);
  await pipeline(createReadStream(file, { start: headerBytes, end: size - tag.length - 1 }), cipher, destination);
}

async function serviceInfo(service) {
  const container = await docker([...compose, "ps", "-a", "-q", service]);
  assert.match(container, /^[0-9a-f]+$/);
  const [id, mounts] = (await docker(["inspect", "--format", "{{.Image}}\n{{json .Mounts}}", container])).split(/\r?\n/);
  return { image: id, mounts: JSON.parse(mounts) };
}

async function archives() {
  const graph = Object.fromEntries(await Promise.all(Object.keys(members).map(async (member) => {
    const info = await serviceInfo(member === "legacy" ? "api-a" : member);
    const mount = info.mounts.find((item) => item.Destination === members[member]);
    assert.ok(mount && (member === "legacy" ? mount.Type === "bind" : mount.Type === "volume"), "Missing backup mount for " + member);
    return [member, { image: info.image, mount }];
  })));
  return graph;
}

async function storeImageDigests(graph) {
  return Object.fromEntries(await Promise.all(stores.map(async (service) => {
    const digests = JSON.parse(await docker(["image", "inspect", "--format", "{{json .RepoDigests}}", graph[service].image]));
    const image = digests?.[0];
    assert.ok(image, "A registry digest is required to back up the " + service + " service.");
    return [service, image];
  })));
}

async function restoreImages(format, images) {
  if (format === 1) {
    const { services } = JSON.parse(await docker([...compose, "config", "--format", "json"]));
    return Object.fromEntries(stores.map((service) => [service, services[service].image]));
  }
  for (const service of stores) {
    assert.match(images?.[service] ?? "", /^[a-z0-9][a-z0-9./:_-]*@sha256:[0-9a-f]{64}$/, "Invalid backup image for " + service);
  }
  return images;
}

async function create() {
  const id = randomBytes(12).toString("hex");
  const graph = await archives();
  const images = await storeImageDigests(graph);
  const running = new Set((await docker([...compose, "ps", "--services", "--status", "running"])).split(/\r?\n/));
  const applications = ["gateway", "api-a", "api-b", "worker-a", "worker-b"].filter((service) => running.has(service));
  assert.ok(stores.every((service) => running.has(service)), "Start the three storage services before taking a backup.");
  await mkdir(folder, { mode: 0o700 });
  try {
    if (applications.length) await docker([...compose, "stop", ...applications]);
    const summary = await docker([...compose, "exec", "-T", "db", "psql", "-U", "video_queue", "-d", "video_queue", "-Atc", snapshotSql]);
    await docker([...compose, "stop", ...stores]);
    const operations = Object.entries(graph).map(async ([member, info]) => {
      const mount = info.mount;
      const source = mount.Type === "volume" ? mount.Name : mount.Source;
      const job = streamingDocker(["run", "--rm", "--user", "0", "--network", "none",
        "--mount", "type=" + mount.Type + ",source=" + source + ",target=/source,readonly",
        "--entrypoint", "tar", helper, "-czf", "-", "-C", "/source", "."]);
      // Attach before preparing the cipher. A small tar can exit while the header is being written.
      const buffered = job.child.stdout.pipe(new PassThrough());
      try {
        const [archive] = await Promise.all([seal(id, member, buffered), job.settled]);
        await rename(archive.temp, archive.file);
      } catch (error) {
        job.child.kill();
        await job.settled.catch(() => {});
        throw error;
      }
    });
    const results = await Promise.allSettled(operations);
    const failure = results.find((result) => result.status === "rejected");
    if (failure) throw failure.reason;
    const meta = await seal(id, "snapshot", Readable.from([JSON.stringify({ data: JSON.parse(summary), images })]));
    await rename(meta.temp, meta.file);
    await writeFile(join(folder, "manifest.json"), JSON.stringify({ format: 2, id }, null, 2) + "\n", { flag: "wx" });
    console.log("Created an encrypted backup at " + folder);
  } finally {
    await docker([...compose, "start", ...stores]);
    if (applications.length) await docker([...compose, "start", ...applications]);
  }
}

async function retry(check) {
  let last;
  for (let i = 0; i < 40; i++) {
    try { return await check(); } catch (error) { last = error; await delay(750); }
  }
  throw last;
}

async function restore() {
  const { id, format } = JSON.parse(await readFile(join(folder, "manifest.json"), "utf8"));
  assert.ok([1, 2].includes(format) && /^[0-9a-f]{24}$/.test(id), "Invalid manifest.");
  const meta = [];
  await decrypt(id, "snapshot", new Writable({ write(chunk, _encoding, done) { meta.push(chunk); done(); } }));
  const snapshot = JSON.parse(Buffer.concat(meta).toString());
  const expected = format === 1 ? snapshot : snapshot.data;
  const images = await restoreImages(format, snapshot.images);
  console.log("Authenticating all encrypted archives before creating restored volumes.");
  for (const member of Object.keys(members)) {
    await decrypt(id, member, new Writable({ write(_chunk, _encoding, done) { done(); } }));
    console.log("Authenticated " + member + ".");
  }
  const prefix = "dvq-restore-" + randomBytes(5).toString("hex");
  const volumes = new Map();
  const containers = [];
  let network = false;
  let passed = false;
  try {
    for (const member of Object.keys(members)) {
      const volume = prefix + "-" + member;
      await docker(["volume", "create", "--label", "application=distributed-video-queue-restore", volume]);
      volumes.set(member, volume);
      const job = streamingDocker(["run", "--rm", "-i", "--user", "0", "--network", "none",
        "--mount", "type=volume,source=" + volume + ",target=/restore",
        "--entrypoint", "tar", helper, "-xzf", "-", "-C", "/restore"]);
      job.child.stdout.resume();
      try {
        await Promise.all([decrypt(id, member, job.child.stdin), job.settled]);
      } catch (error) {
        job.child.kill();
        await job.settled.catch(() => {});
        throw error;
      }
      console.log("Restored " + member + " into an isolated volume.");
    }
    await docker(["network", "create", "--internal", prefix]);
    network = true;
    const storeEnv = {
      ...process.env,
      AWS_ACCESS_KEY_ID: process.env.S3_ACCESS_KEY_ID ?? "video-queue",
      AWS_SECRET_ACCESS_KEY: process.env.S3_SECRET_ACCESS_KEY ?? "video-queue-local-secret",
      S3_BUCKET: process.env.S3_BUCKET ?? "video-queue",
    };
    for (const member of stores) {
      const name = prefix + "-" + member;
      const extras = member === "storage" ? ["-e", "AWS_ACCESS_KEY_ID", "-e", "AWS_SECRET_ACCESS_KEY", "-e", "S3_BUCKET"] : [];
      const command = member === "redis" ? ["redis-server", "--appendonly", "yes"] : [];
      await docker(["run", "-d", "--name", name, "--network", prefix, "--network-alias", member,
        "--mount", "type=volume,source=" + volumes.get(member) + ",target=" + members[member], ...extras,
        images[member], ...command], storeEnv);
      containers.push(name);
    }
    const recovered = await retry(async () => JSON.parse(await docker(["exec", prefix + "-db", "psql",
      "-U", "video_queue", "-d", "video_queue", "-Atc", snapshotSql])));
    assert.deepEqual(recovered, expected);
    assert.equal(await retry(() => docker(["exec", prefix + "-redis", "redis-cli", "ping"])), "PONG");
    if (recovered.sample) {
      const probe = `
        import assert from "node:assert/strict";
        import { mkdir } from "node:fs/promises";
        import { downloadObject } from "./src/storage.ts";
        import { fileSha256, probeVideo } from "./src/media.ts";
        const sample = JSON.parse(process.env.QUEUE_RESTORE_SAMPLE);
        const signal = AbortSignal.timeout(120000);
        await mkdir("/tmp/verify");
        await downloadObject(sample.input, "/tmp/verify/input", signal);
        assert.equal(await fileSha256("/tmp/verify/input"), sample.hash);
        await downloadObject(sample.output, "/tmp/verify/output", signal);
        assert.ok((await probeVideo("/tmp/verify/output")).displayHeight > 0);
      `;
      await retry(() => docker(["run", "--rm", "--network", prefix, "--entrypoint", "node",
        "-e", "S3_ENDPOINT=http://storage:8333", "-e", "S3_ACCESS_KEY_ID", "-e", "S3_SECRET_ACCESS_KEY",
        "-e", "S3_BUCKET", "-e", "QUEUE_RESTORE_SAMPLE", helper, "--import", "tsx", "--input-type=module", "-e", probe],
      { ...storeEnv, S3_ACCESS_KEY_ID: storeEnv.AWS_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY: storeEnv.AWS_SECRET_ACCESS_KEY,
        QUEUE_RESTORE_SAMPLE: JSON.stringify(recovered.sample) }));
    }
    passed = true;
    console.log(JSON.stringify({ restoredJobs: recovered.jobs, restoredAccounts: recovered.accounts,
      restoredCheckpoints: recovered.checkpoints, verifiedVideo: Boolean(recovered.sample), volumes: retain ? [...volumes.values()] : undefined }));
  } finally {
    for (const container of containers) await docker(["rm", "-f", container]);
    if (network) await docker(["network", "rm", prefix]);
    if (!retain || !passed) {
      for (const name of volumes.values()) await docker(["volume", "rm", name]);
    }
  }
}

if (action === "create") await create();
else await restore();
