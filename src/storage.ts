import { createReadStream, createWriteStream } from "node:fs";
import { stat } from "node:fs/promises";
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
  await client.send(new HeadBucketCommand({ Bucket: bucket }), {
    abortSignal: AbortSignal.timeout(10_000),
  });
}

export async function configureUploadCors() {
  const ruleId = "video-queue-upload";
  const origins = ["http://127.0.0.1:" + config.api.publicPort, "http://localhost:" + config.api.publicPort];
  let rules: CORSRule[] = [];
  const options = { abortSignal: AbortSignal.timeout(10_000) };
  try {
    rules = (await client.send(new GetBucketCorsCommand({ Bucket: bucket }), options)).CORSRules ?? [];
  } catch (error) {
    if ((error as Error).name !== "NoSuchCORSConfiguration") throw error;
  }
  const current = rules.find((rule) => rule.ID === ruleId);
  if (origins.every((origin) => current?.AllowedOrigins?.includes(origin))
    && current?.AllowedMethods?.includes("PUT")) return;
  await client.send(new PutBucketCorsCommand({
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
  }), options);
}

export async function createMultipartObject(key: string) {
  const result = await client.send(new CreateMultipartUploadCommand({
    Bucket: bucket, Key: key, ContentType: "application/octet-stream",
  }), { abortSignal: AbortSignal.timeout(10_000) });
  if (!result.UploadId) throw new Error("Storage returned no multipart upload ID.");
  return result.UploadId;
}

export async function abortMultipartObject(key: string, uploadId: string) {
  try {
    await client.send(new AbortMultipartUploadCommand({
      Bucket: bucket, Key: key, UploadId: uploadId,
    }), { abortSignal: AbortSignal.timeout(10_000) });
  } catch (error) {
    if ((error as Error).name !== "NoSuchUpload") throw error;
  }
}

export async function listMultipartParts(key: string, uploadId: string) {
  const result = await client.send(new ListPartsCommand({
    Bucket: bucket, Key: key, UploadId: uploadId, MaxParts: 1000,
  }), { abortSignal: AbortSignal.timeout(10_000) });
  if (result.IsTruncated) throw new Error("Storage returned too many parts for a video upload.");
  return result.Parts ?? [];
}

export function signedUploadPart(key: string, uploadId: string, part: number, bytes: number, expiresIn: number) {
  return getSignedUrl(uploadClient, new UploadPartCommand({
    Bucket: bucket, Key: key, UploadId: uploadId, PartNumber: part, ContentLength: bytes,
  }), { expiresIn, signableHeaders: new Set(["content-length"]) });
}

export async function completeMultipartObject(key: string, uploadId: string, parts: CompletedPart[]) {
  await client.send(new CompleteMultipartUploadCommand({
    Bucket: bucket, Key: key, UploadId: uploadId, MultipartUpload: { Parts: parts },
  }), { abortSignal: AbortSignal.timeout(90_000) });
}

export async function objectSize(key: string) {
  try {
    const result = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: key }), {
      abortSignal: AbortSignal.timeout(10_000),
    });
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
