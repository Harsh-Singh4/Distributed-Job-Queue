# Distributed Video Queue

A TypeScript job queue for video transcoding. Upload a video, choose the output resolutions, and let independent FFmpeg workers process each rendition. Workers can resume supported jobs from saved checkpoints after a failure.

[Quick start](#quick-start) · [Architecture](#architecture) · [Engineering notes](docs/engineering-notes.md) · [Build roadmap (PDF)](output/pdf/distributed-video-queue-build-roadmap.pdf)

![Video Queue dashboard showing three completed MP4 renditions at 360p, 480p, and 720p](docs/queue-dashboard.png)

## What it supports

| Feature | How it works |
| --- | --- |
| Multiple renditions | Accepts MP4, MOV, WebM, and MKV. Converts to H.264 MP4 with AAC audio when present, at selected heights up to 1080p and no higher than the source. |
| Priority scheduling | High, normal, and low priorities share the queue. Every tenth claim can serve the oldest eligible job past the aging threshold. |
| Resumable work | Workers commit verified segments for supported constant-frame-rate sources. Whole-file conversion handles sources that need a different path. |
| Resumable uploads | Signed multipart uploads preserve confirmed parts across interruptions. Idempotency keys prevent duplicate jobs when requests are retried. |
| Failure recovery | PostgreSQL leases, heartbeats, and fencing protect job ownership. Storage retries, encoding deadlines, and a bounded source cache keep workers moving. |
| Authenticated access | HAProxy terminates HTTPS. Account sessions, upload quotas, and shared rate limits protect the queue and downloads. |

## Quick start

Install Node.js 22+, OpenSSL on `PATH`, and Docker with Compose. The containers include FFmpeg for the local app.

```sh
git clone https://github.com/Harsh-Singh4/Distributed-Job-Queue.git
cd Distributed-Job-Queue
npm ci
node scripts/Initialize-LocalTls.mjs
docker compose --profile api build api-a
docker compose --profile api --profile workers up -d --no-build --wait
node --import tsx scripts/Manage-Account.mjs create queue-admin --admin
```

Open [the local queue](https://127.0.0.1:3000). The generated localhost certificate is self-signed. Configure your client to trust `.tls/localhost.pem` for this instance. Select **Use a setup code**, enter `queue-admin` and the code printed by the last command, and choose a password of at least 14 characters. Upload a video, choose the output heights, and download each MP4 when it is ready.

See [.env.example](.env.example) for configuration options. For native development and test fixtures, use the [engineering notes](docs/engineering-notes.md). On Windows, `npm.cmd` also works from PowerShell.

## Architecture

```mermaid
flowchart LR
  Browser[Browser] -->|HTTPS| Gateway[HAProxy]
  Gateway --> API[Express API replicas]
  Gateway -->|Signed upload parts| S3[(SeaweedFS object storage)]
  API -->|Jobs and accounts| DB[(PostgreSQL)]
  API -->|Shared limits| Redis[(Redis)]
  API -->|Media validation and downloads| S3
  Workers[FFmpeg workers] -->|Claims, leases, and checkpoints| DB
  Workers -->|Sources, segments, and MP4 outputs| S3
```

PostgreSQL is the durable source of truth for jobs. A worker claims work atomically and renews its lease while encoding. If the lease expires, another worker can claim the job and reuse committed checkpoints. Only the current lease holder can publish an output. [Queue and checkpoint design](docs/engineering-notes.md#stage-4--durable-checkpoints-and-output-sizes)

## Testing and recovery

With the Docker data services running and FFmpeg and FFprobe on the host `PATH`, run `npm run typecheck` and `npm test`.

| Verified on the local Docker stack | Result |
| --- | --- |
| Automated suite | 11 tests passed across queue behavior, media, authentication, and reliability. |
| API failover | Resumed a 66-second 1080p upload after losing an API replica, then retrieved the 360p and 720p outputs. |
| Read load | 360 authenticated reads at concurrency 16, with 388 ms p95 across both replicas. |
| Backup restore | Recovered 54 jobs and 98 checkpoints from an encrypted snapshot and verified a recovered video. |

The Compose stack is loopback-only. The [security findings and recovery instructions](docs/engineering-notes.md#testing-security-and-recovery) record the outstanding container advisories and storage verification. Worker failover across separate hosts remains a deployment check.

## Repository map

| Path | Contents |
| --- | --- |
| [`src/`](src/) | API, scheduler, worker, authentication, storage, and media processing. |
| [`public/`](public/) | Browser upload and queue dashboard. |
| [`test/`](test/) | Automated unit and integration coverage. |
| [`scripts/`](scripts/) | Local setup, live failure drills, load tests, and backup tooling. |
| [`docs/engineering-notes.md`](docs/engineering-notes.md) | Build stages, design details, measurements, and recovery procedures. |
