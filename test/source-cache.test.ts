import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { openSourceCache } from "../src/source-cache.ts";

test("source cache validates downloads and hits, evicts least recently used entries, and bypasses oversized inputs", async () => {
  const root = await mkdtemp(join(tmpdir(), "source-cache-test-"));
  let transferCount = 0;
  let scratchIndex = 0;
  const signal = new AbortController().signal;
  const directory = join(root, "cache");

  try {
    const cache = await openSourceCache(directory, 8, async (key, path) => {
      transferCount++;
      const data = Buffer.from(key);
      await writeFile(path, data);
      const sha256 = createHash("sha256").update(data).digest("hex");
      if (key === "none") return { length: undefined, sha256: undefined };
      if (key === "legacy") return { length: data.length, sha256: undefined };
      return { length: key === "cut" ? 12 : data.length, sha256: key === "bad" ? "0".repeat(64) : sha256 };
    });
    assert.ok(cache);

    async function get(key: string) {
      const scratch = join(root, "scratch-" + scratchIndex++);
      try {
        const path = await cache!.get(key, scratch, signal);
        assert.equal(await readFile(path, "utf8"), key);
        return path === scratch ? null : path;
      } finally {
        await rm(scratch, { force: true });
      }
    }

    const first = await get("aaaa");
    const evicted = await get("bbbb");
    assert.ok(first && evicted);
    assert.equal(await get("aaaa"), first);
    assert.equal(transferCount, 2);
    await get("cccc");
    assert.deepEqual(await readdir(directory).then((files) => files.length), 2);
    await assert.rejects(readFile(evicted), { code: "ENOENT" });

    // Same-size damage passes a size check but must fail the cached SHA-256.
    await writeFile(first, "zzzz");
    assert.equal(await get("aaaa"), first);
    assert.equal(transferCount, 4);

    for (const key of ["cut", "bad"]) {
      await assert.rejects(get(key), /failed its size or checksum check/);
    }
    assert.equal(await get("oversized-source"), null);
    assert.equal(await get("none"), null);
    assert.equal(await get("aaaa"), first);
    assert.equal(transferCount, 8);
    assert.ok(await get("legacy"));
    const beforeLegacyHit = transferCount;
    assert.ok(await get("legacy"));
    assert.equal(transferCount, beforeLegacyHit);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
