import { createReadStream, createWriteStream } from "node:fs";
import { stat } from "node:fs/promises";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { DeleteObjectCommand, GetObjectCommand, HeadBucketCommand, ListObjectsV2Command, PutObjectCommand, S3Client } from "@aws-sdk/client-s3";
import { config } from "./config.ts";

const { bucket, ...clientConfig } = config.s3;
const client = new S3Client({
  ...clientConfig,
  forcePathStyle: true,
  requestChecksumCalculation: "WHEN_REQUIRED",
  responseChecksumValidation: "WHEN_REQUIRED",
  maxAttempts: 1,
});

export async function checkBucket() {
  await client.send(new HeadBucketCommand({ Bucket: bucket }), {
    abortSignal: AbortSignal.timeout(10_000),
  });
}

export async function uploadObject(
  key: string, path: string, contentType: string, signal?: AbortSignal, metadata?: Record<string, string>,
) {
  const size = (await stat(path)).size;
  const body = createReadStream(path);
  try {
    await client.send(new PutObjectCommand({
      Bucket: bucket,
      Key: key,
      Body: body,
      ContentLength: size,
      ContentType: contentType,
      Metadata: metadata,
    }), { abortSignal: signal });
  } finally {
    body.destroy();
  }
}

export async function deleteObject(key: string, signal: AbortSignal) {
  await client.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }), { abortSignal: signal });
}

export async function readObject(key: string, signal?: AbortSignal, range?: string) {
  const result = await client.send(new GetObjectCommand({
    Bucket: bucket,
    Key: key,
    Range: range,
  }), { abortSignal: signal });
  if (!(result.Body instanceof Readable)) {
    throw new Error("The object store returned no readable body.");
  }
  return { body: result.Body, length: result.ContentLength, range: result.ContentRange, sha256: result.Metadata?.sha256 };
}

export async function downloadObject(key: string, path: string, signal: AbortSignal) {
  const { body, length, sha256 } = await readObject(key, signal);
  await pipeline(body, createWriteStream(path, { flags: "wx" }), { signal });
  return { length, sha256 };
}

export async function removeUnreferencedSegments(prefix: string, referenced: Set<string>, signal: AbortSignal) {
  let continuation: string | undefined;
  do {
    const page = await client.send(new ListObjectsV2Command({
      Bucket: bucket, Prefix: prefix, ContinuationToken: continuation,
    }), { abortSignal: signal });
    for (const object of page.Contents ?? []) {
      if (object.Key && !referenced.has(object.Key)) {
        await deleteObject(object.Key, signal);
      }
    }
    continuation = page.NextContinuationToken;
  } while (continuation);
}
