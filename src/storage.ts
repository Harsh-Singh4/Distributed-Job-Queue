import { randomUUID } from "node:crypto";
import { constants, createReadStream, createWriteStream } from "node:fs";
import { copyFile, link, rm, stat } from "node:fs/promises";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import {
  AbortMultipartUploadCommand, CompleteMultipartUploadCommand, CreateMultipartUploadCommand,
  DeleteObjectCommand, GetBucketCorsCommand, GetObjectCommand, HeadBucketCommand, HeadObjectCommand,
  ListObjectsV2Command, ListPartsCommand, PutBucketCorsCommand, PutObjectCommand, S3Client, UploadPartCommand,
  type CompletedPart, type CORSRule,
} from "@aws-sdk/client-s3";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";
import { config } from "./config.ts";
import { transferOptions, withStorage } from "./storage-retry.ts";

const { bucket, ...clientConfig } = config.s3;
const client = new S3Client({
  ...clientConfig,
  forcePathStyle: true,
  requestChecksumCalculation: "WHEN_REQUIRED",
  responseChecksumValidation: "WHEN_REQUIRED",
  maxAttempts: 1,
});

const uploadClient = config.uploadEndpoint
  ? new S3Client({ ...clientConfig, endpoint: config.uploadEndpoint, forcePathStyle: true, requestChecksumCalculation: "WHEN_REQUIRED" })
  : client;

export async function checkBucket() {
  await withStorage("check the media bucket", (signal) => client.send(
    new HeadBucketCommand({ Bucket: bucket }), { abortSignal: signal },
  ), { attempts: 6, budgetMs: 60_000 });
}

export async function configureUploadCors() {
  const ruleId = "video-queue-upload";
  const origins = ["http://127.0.0.1:" + config.api.publicPort, "http://localhost:" + config.api.publicPort];
  let rules: CORSRule[] = [];
  try {
    const result = await withStorage("read bucket CORS", (signal) => client.send(
      new GetBucketCorsCommand({ Bucket: bucket }), { abortSignal: signal },
    ));
    rules = result.CORSRules ?? [];
  } catch (error) {
    if ((error as Error).name !== "NoSuchCORSConfiguration") throw error;
  }
  const current = rules.find((rule) => rule.ID === ruleId);
  if (origins.every((origin) => current?.AllowedOrigins?.includes(origin))
    && current?.AllowedMethods?.includes("PUT")) return;
  const command = new PutBucketCorsCommand({
    Bucket: bucket,
    CORSConfiguration: {
      CORSRules: [...rules.filter((rule) => rule.ID !== ruleId), {
        ID: ruleId,
        AllowedOrigins: [...new Set([...(current?.AllowedOrigins ?? []), ...origins])],
        AllowedMethods: ["PUT"],
        AllowedHeaders: ["content-type"],
        MaxAgeSeconds: 300,
      }],
    },
  });
  await withStorage("set bucket CORS", (signal) => client.send(command, { abortSignal: signal }));
}

export async function createMultipartObject(key: string) {
  // A lost create reply may have allocated an upload ID that this caller never received.
  const result = await withStorage("open a multipart upload", (signal) => client.send(
    new CreateMultipartUploadCommand({ Bucket: bucket, Key: key, ContentType: "application/octet-stream" }),
    { abortSignal: signal },
  ), { attempts: 1 });
  if (!result.UploadId) throw new Error("Storage returned no multipart upload ID.");
  return result.UploadId;
}

export async function abortMultipartObject(key: string, uploadId: string) {
  try {
    await withStorage("abort a multipart upload", (signal) => client.send(
      new AbortMultipartUploadCommand({ Bucket: bucket, Key: key, UploadId: uploadId }),
      { abortSignal: signal },
    ));
  } catch (error) {
    if ((error as Error).name !== "NoSuchUpload") throw error;
  }
}

export async function listMultipartParts(key: string, uploadId: string) {
  const result = await withStorage("list upload parts", (signal) => client.send(
    new ListPartsCommand({ Bucket: bucket, Key: key, UploadId: uploadId, MaxParts: 1000 }),
    { abortSignal: signal },
  ));
  if (result.IsTruncated) throw new Error("Storage returned too many parts for a video upload.");
  return result.Parts ?? [];
}

export function signedUploadPart(key: string, uploadId: string, part: number, bytes: number, expiresIn: number) {
  return getSignedUrl(uploadClient, new UploadPartCommand({
    Bucket: bucket, Key: key, UploadId: uploadId, PartNumber: part, ContentLength: bytes,
  }), { expiresIn, signableHeaders: new Set(["content-length"]) });
}

export async function completeMultipartObject(key: string, uploadId: string, parts: CompletedPart[]) {
  // The upload session checks the assembled object after an ambiguous completion.
  await withStorage("complete a multipart upload", (signal) => client.send(
    new CompleteMultipartUploadCommand({
      Bucket: bucket, Key: key, UploadId: uploadId, MultipartUpload: { Parts: parts },
    }), { abortSignal: signal },
  ), { attempts: 1, timeoutMs: 90_000, budgetMs: 90_000 });
}

export async function objectSize(key: string) {
  try {
    const result = await withStorage("read object size", (signal) => client.send(
      new HeadObjectCommand({ Bucket: bucket, Key: key }), { abortSignal: signal },
    ));
    return result.ContentLength;
  } catch (error) {
    if (["NotFound", "NoSuchKey"].includes((error as Error).name)) return undefined;
    throw error;
  }
}

export async function uploadObject(
  key: string, path: string, contentType: string, signal?: AbortSignal, metadata?: Record<string, string>,
) {
  const size = (await stat(path)).size;
  // The caller owns the object key and the bytes are the same on every attempt.
  await withStorage("write an object", async (attemptSignal) => {
    const body = createReadStream(path);
    try {
      await client.send(new PutObjectCommand({
        Bucket: bucket,
        Key: key,
        Body: body,
        ContentLength: size,
        ContentType: contentType,
        Metadata: metadata,
      }), { abortSignal: attemptSignal });
    } finally {
      body.destroy();
    }
  }, transferOptions(signal));
}

export async function deleteObject(key: string, signal: AbortSignal) {
  await withStorage("delete an object", (attemptSignal) => client.send(
    new DeleteObjectCommand({ Bucket: bucket, Key: key }), { abortSignal: attemptSignal },
  ), { signal });
}

async function openObject(key: string, signal: AbortSignal, range?: string) {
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

export function readObject(key: string, signal?: AbortSignal, range?: string) {
  return withStorage("open an object", (attemptSignal) => openObject(key, attemptSignal, range), transferOptions(signal));
}

export async function downloadObject(key: string, path: string, signal: AbortSignal) {
  return withStorage("download an object", async (attemptSignal) => {
    const { body, length, sha256 } = await openObject(key, attemptSignal);
    const staging = path + "-" + randomUUID() + ".part";
    try {
      await pipeline(body, createWriteStream(staging, { flags: "wx" }), { signal: attemptSignal });
      if (length !== undefined && (await stat(staging)).size !== length) {
        throw Object.assign(new Error("The object download was truncated."), { code: "ERR_HTTP_CONTENT_LENGTH_MISMATCH" });
      }
      attemptSignal.throwIfAborted();
      try {
        await link(staging, path);
      } catch (error) {
        if (!["EPERM", "ENOTSUP", "EOPNOTSUPP", "EXDEV"].includes((error as NodeJS.ErrnoException).code ?? "")) throw error;
        await copyFile(staging, path, constants.COPYFILE_EXCL);
      }
      return { length, sha256 };
    } finally {
      await rm(staging, { force: true });
    }
  }, transferOptions(signal));
}

export async function removeUnreferencedSegments(prefix: string, referenced: Set<string>, signal: AbortSignal) {
  let continuation: string | undefined;
  do {
    const page = await withStorage("list segment objects", (attemptSignal) => client.send(
      new ListObjectsV2Command({ Bucket: bucket, Prefix: prefix, ContinuationToken: continuation }),
      { abortSignal: attemptSignal },
    ), { signal });
    for (const object of page.Contents ?? []) {
      if (object.Key && !referenced.has(object.Key)) {
        await deleteObject(object.Key, signal);
      }
    }
    continuation = page.NextContinuationToken;
  } while (continuation);
}
