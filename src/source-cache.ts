import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { copyFile, link, mkdir, readdir, rename, rm, stat } from "node:fs/promises";
import { join } from "node:path";
import { fileSha256 } from "./media.ts";
import { downloadObject } from "./storage.ts";

type Entry = { path: string; bytes: number; sha256: string };

async function publish(source: string, path: string, sha256: string, signal: AbortSignal) {
  try {
    await link(source, path);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EXDEV") throw error;
    // Across drives, copy beside the final path before publishing it.
    const staging = path + ".part";
    try {
      await copyFile(source, staging, constants.COPYFILE_EXCL);
      if (await fileSha256(staging, signal) !== sha256) throw new Error("The cache copy failed its checksum.");
      signal.throwIfAborted();
      await rename(staging, path);
    } finally {
      await rm(staging, { force: true });
    }
  }
}

export async function openSourceCache(directory: string, maxBytes: number, download = downloadObject) {
  if (maxBytes === 0) return undefined;
  await mkdir(directory, { recursive: true });
  // Each worker owns its directory and starts cold. Remove cache files left by its previous process.
  for (const file of await readdir(directory, { withFileTypes: true })) {
    if (file.isFile() && /^source-[0-9a-f]{64}\.cache(?:\.part)?$/.test(file.name)) {
      await rm(join(directory, file.name));
    }
  }

  // A worker has one active claim. Its most recently used entry goes at the end.
  const entries = new Map<string, Entry>();
  let usedBytes = 0;

  async function evict(key: string, entry: Entry) {
    await rm(entry.path, { force: true });
    entries.delete(key);
    usedBytes -= entry.bytes;
  }

  return {
    async get(key: string, scratch: string, signal: AbortSignal, expectedSha256?: string | null) {
      const previous = entries.get(key);
      if (previous) {
        const verified = await fileSha256(previous.path, signal).catch((error: unknown) => {
          signal.throwIfAborted();
          console.warn("Could not verify cached source " + key, error);
        });
        if (verified === previous.sha256 && (expectedSha256 == null || verified === expectedSha256)) {
          entries.delete(key);
          entries.set(key, previous);
          console.log("Source cache hit for " + key);
          return previous.path;
        }
        console.warn("Cached source will be fetched again for " + key);
      }

      const transfer = await download(key, scratch, signal);
      const { size: bytes } = await stat(scratch);
      const expected = expectedSha256 ?? transfer.sha256;
      if (transfer.length === undefined && expected === undefined) return scratch;
      const sha256 = await fileSha256(scratch, signal);
      if ((transfer.length !== undefined && bytes !== transfer.length)
        || (expected !== undefined && sha256 !== expected)) {
        throw new Error("Downloaded source failed its size or checksum check for " + key);
      }
      console.log("Downloaded source " + key + " (" + bytes + " bytes)");
      if (bytes > maxBytes) return scratch;

      try {
        if (previous) await evict(key, previous);
        for (const [oldKey, entry] of entries) {
          if (usedBytes + bytes <= maxBytes) break;
          await evict(oldKey, entry);
        }
        signal.throwIfAborted();
        const name = "source-" + createHash("sha256").update(key).digest("hex") + ".cache";
        const path = join(directory, name);
        await publish(scratch, path, sha256, signal);
        entries.set(key, { path, bytes, sha256 });
        usedBytes += bytes;
        return path;
      } catch (error) {
        signal.throwIfAborted();
        console.warn("Could not cache source " + key + ". Using worker scratch space.", error);
        return scratch;
      }
    },
  };
}
