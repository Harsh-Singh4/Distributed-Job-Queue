import { execFile } from "node:child_process";
import { access, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";

const run = promisify(execFile);
const folder = process.argv[2] ?? ".tls";
await mkdir(folder, { recursive: true });
const keyPath = join(folder, "localhost-key.pem");
const certPath = join(folder, "localhost.pem");
const bundlePath = join(folder, "queue.pem");
const existing = await Promise.all([keyPath, certPath, bundlePath].map((path) =>
  access(path).then(() => true, () => false)));
if (existing.every(Boolean)) {
  console.log("Existing localhost TLS certificate: " + certPath);
} else {
  if (existing.some(Boolean)) throw new Error("Use an empty folder to avoid replacing a TLS private key.");
  await run("openssl", [
    "req", "-x509", "-newkey", "rsa:3072", "-sha256", "-days", "365", "-nodes",
    "-subj", "/CN=Video Queue Local",
    "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
    "-addext", "basicConstraints=critical,CA:FALSE",
    "-addext", "extendedKeyUsage=serverAuth",
    "-keyout", keyPath, "-out", certPath,
  ], { windowsHide: true });
  await writeFile(bundlePath, Buffer.concat([await readFile(certPath), await readFile(keyPath)]), { flag: "wx", mode: 0o600 });
  console.log("Created localhost TLS certificate: " + certPath);
}
