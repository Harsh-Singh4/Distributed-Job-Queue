# Engineering notes

This page records the build stages, local test results, and recovery procedures for the [Distributed Video Queue](../README.md). The [build roadmap](../output/pdf/distributed-video-queue-build-roadmap.pdf) defines the stages. The [quick start](../README.md#quick-start) runs the current application.

## Stage 1 — Local conversion

Convert one landscape 1080p clip to H.264 MP4 with AAC audio. The converter limits video height to 720 pixels, preserves the aspect ratio, and uses a fresh output path for each run.

### Run the demo in PowerShell

```powershell
$demoRoot = 'D:\DistributedVideoQueue'
$inputVideo = Join-Path $demoRoot 'fixtures\short-1080p-av-sync.mp4'
$outputVideo = Join-Path $demoRoot 'outputs\replay-720p.mp4'
$ffmpeg = Join-Path $demoRoot 'ffmpeg\bin\ffmpeg.exe'
.\scripts\Convert-LocalVideo.ps1 -InputPath $inputVideo -OutputPath $outputVideo -FfmpegPath $ffmpeg
```

On another machine, use any landscape 1080p clip and substitute an output path in an existing directory. Omit `-FfmpegPath` when FFmpeg is on `PATH`. Use a new output filename to replay the demo again.

### Stage 1 exit check

- `short-1080p-av-sync.mp4` is an 8-second 1080p fixture with a flash and beep at seconds 1 and 6.
- `load-1080p-3min.mp4` is a 3-minute 1080p fixture for worker and queue tests later.
- `short-720p.mp4` is 1280 × 720 with H.264 and AAC. It decoded through all 240 video frames, returned a frame at 7.7 seconds, and kept both flash and beep pairs within one frame.

The fixtures, demo output, and portable FFmpeg installation on this workstation live under `D:\DistributedVideoQueue` outside Git.

## Stage 2 — Basic queued app

The app runs on one machine. The TypeScript API saves the uploaded file and queues one job in PostgreSQL. A separate worker claims one job at a time, encodes the MP4, and makes it available for download. The browser polls the API for updates.

### Start the app

Use Node.js 22 or newer, Docker Desktop, and FFmpeg with `ffprobe`. On this workstation, `.env` points to the existing portable FFmpeg install and stores media under `D:\DistributedVideoQueue\stage2`. For another machine, copy `.env.example` to `.env` if you need to set custom binary or data paths.

```powershell
docker compose up -d --wait db storage redis
npm.cmd ci
npm.cmd run dev
```

Open the native development API at [Video Queue](http://127.0.0.1:3000) and use the account setup in [Testing, security, and recovery](#testing-security-and-recovery). The database listens on loopback port `5433`. Uploaded media and converted files are stored outside Git.

### Stage 2 exit check

1. Upload `load-1080p-3min.mp4` from `D:\DistributedVideoQueue\fixtures`.
2. When it changes to **Encoding**, upload `short-1080p-av-sync.mp4`. Watch the second job stay **Queued** until the first finishes.
3. Download both MP4s when their jobs show **Ready** and open the files.
4. Select a file containing plain text with an `.mp4` extension. The upload should show a clear error without adding a job.

Let active encodes finish before stopping the worker. A worker terminated mid-encode leaves its running job for the recovery work planned in Stage 3.

## Stage 3 — Distributed workers and whole-file recovery

New uploads and completed encodes use a private S3-compatible SeaweedFS bucket. PostgreSQL stores their object keys, current lease, and one record per attempt. Existing Stage 2 downloads remain available from their original local files.

### Run two isolated workers

Stop an older API or worker after its active conversions finish. Keep the existing PostgreSQL volume, then start the services from the project directory.

```powershell
docker compose up -d --wait db storage redis
npm.cmd ci
npm.cmd run db:setup
docker compose --profile workers build worker-a
docker compose --profile workers up -d --no-build worker-a worker-b
npm.cmd run api
```

For this native API workflow, open [Video Queue](http://127.0.0.1:3000) and sign in. The two containers have separate filesystems and hostnames. Each can reach the same database and private bucket. For a single-machine run with a native worker, use `npm.cmd run dev` with the container workers stopped. A native worker can also process older jobs whose input paths still point to this workstation.

Production or multi-machine workers use the same image with `DATABASE_URL`, `S3_ENDPOINT`, `S3_BUCKET`, and matching S3 credentials for services reachable on their private network. Set `QUEUE_LOCAL_JOBS=false` on machines without the legacy files.

### Test worker failure

1. Upload the long 1080p fixture and wait for the page to show **Encoding** and the worker name.
2. Kill the owner while it is encoding. Replace `worker-a` in the next command with the displayed worker name before the colon.

   ```powershell
   docker compose --profile workers kill -s SIGKILL worker-a
   ```

3. The other worker claims the job after the lease expires and the retry delay passes. The attempt number increases and encoding starts from the beginning. Download the MP4 when it shows **Ready**.
4. Bring the stopped worker back with `docker compose --profile workers start worker-a`.

The default lease is 60 seconds, with renewal every 15 seconds. Transient failures and expired claims use bounded backoff and a three-attempt limit. **Retry** on a failed job grants a new attempt budget and keeps the earlier attempt history. The current lease is checked before PostgreSQL publishes an output.

Run `npm.cmd run test:leases` with the database and bucket up. The test uses a temporary database schema to check concurrent claims, concurrent recovery, stale renewals and publication, lease expiry during a row-lock wait, and the attempt limit.

## Stage 4 — Durable checkpoints and output sizes

Select one or more output heights from 360p, 480p, 720p, and 1080p. The API saves the source once and creates an independently claimable task for each distinct size that fits it. Each rendition shows its own progress, retry control, and MP4 download.

### How recovery works

- For verified constant-frame-rate sources with a compatible timeline, the API records an immutable frame plan. Workers encode about 30 seconds per segment under `cfr-h264-v1`, with the FFmpeg build fingerprint pinned at the first checkpoint.
- The worker uploads a segment under its attempt key. PostgreSQL commits the segment index, key, and SHA-256 only under a valid lease. A new worker skips committed ranges. It can clean up unreferenced keys from attempts that have already lost ownership.
- The final checkpoint queues assembly in the same database transaction. Assembly checks the saved segments, joins them in order, muxes a continuous audio track from the source, and validates the completed MP4 before publishing it. An assembly retry reuses the saved segments.
- Inputs with variable or unverified timestamps use the existing whole-file pipeline, which the page labels explicitly. For checkpointed inputs the decoder reads the source prefix to cut exact frame ranges. The worker only encodes missing ranges.

Keep worker builds compatible while a rendition is in progress. A worker with a different encoder fingerprint cannot append to its checkpoint manifest.

### Stage 4 exit check

Use the [Stage 3 startup commands](#run-two-isolated-workers) to rebuild the workers and migrate PostgreSQL. The following sequence makes the crash test repeatable.

1. Stop `worker-b`, then upload `load-1080p-3min.mp4` with **360p** and **720p** selected.
2. Wait for the 360p download to show **Ready** and the 720p task to start encoding. Start `worker-b` again.
3. When the 720p task has **3/6 segments saved**, kill its owner, `worker-a`. The 360p download should still open.
4. After the lease expires, watch `worker-b` resume the 720p rendition from its fourth segment. Confirm the resulting MP4 plays through the joins. Restart `worker-a`.

Run `npm.cmd run test:media` for the portrait, variable-frame-rate, and audio-sync fixtures. Run `npm.cmd run test:leases` to verify fenced checkpoint writes and assembly retries.

## Stage 5 — Priority and aging

Set **High**, **Normal**, or **Low** when uploading. All sizes from that upload inherit the selection. A free worker chooses the highest eligible band, then the oldest job in that band. Running encodes keep their slots.

Every tenth successful claim gives the oldest overdue eligible task a turn. An empty poll leaves the dispatch count unchanged. When no eligible task has reached the wait threshold, the slot uses the ordinary priority order. The threshold defaults to five minutes of continuous runnable wait. Running time and retry backoff are excluded.

Set `QUEUE_AGING_ENABLED=false` to compare strict priority, or change `QUEUE_OVERDUE_AFTER_MS` to adjust how long a job waits before it qualifies. The two workers use the same settings. Recreate both workers after changing those values.

### Measure the queue

Run `npm.cmd run test:priority` with PostgreSQL and storage available. It replays the same workload with aging disabled and enabled in an isolated database schema and prints per-band oldest runnable wait and p95 time to first claim. The test seeds the Low job six minutes in the past and uses simulated conversions.

| After 11 claims | High p95 | Normal p95 | Low |
| --- | ---: | ---: | --- |
| Aging disabled | 49 ms | 16 ms | Still queued after about 360 s |
| Aging enabled | 40 ms | 15 ms | Started on claim 10, after about 360 s |

The [queue metrics endpoint](https://127.0.0.1:3000/queue/metrics) reports the live queue for an administrator. A null p95 means the band has no claimed jobs in the data. A null oldest runnable wait means the band has no time-eligible queued work. Jobs expose enqueue, first claim, and finish timestamps. Each attempt records its dispatch number, whether aging selected it, and how many segments were saved when it was claimed.

### Check priority and recovery

1. Upload two long videos at Normal priority and wait for both workers to show **Encoding**.
2. Upload a short video at Normal priority, then another at High priority. Check that the High job starts first once a worker is free.
3. Use `npm.cmd run test:priority` to test a lost publication reply and a temporary storage failure. The worker confirms the committed output pointer after a lost reply, and storage retries reuse saved segments.

The live disconnect test disconnected one worker after the first checkpoint of a three-segment job. The replacement started with that checkpoint already saved and encoded the two remaining segments. PostgreSQL rejected the expired claim's late checkpoint.

## Stage 6 — Retry an upload safely

If the connection drops after you submit, click the upload button again with the same file and settings. The page reuses the submission key while that form stays open. A successful response or a change to the form starts a new submission.

API clients can send a random `Idempotency-Key` header with `POST /jobs`. Reuse it for the same video, display filename, priority, and set of requested heights. A replay returns HTTP 202, the original job IDs with their current states, and `Idempotency-Replayed: true`. Reusing the key with different inputs returns HTTP 409. Requests without the header create a new upload on each submission.

PostgreSQL stores the key, request fingerprint, and all rendition jobs in one transaction. A retry still sends the file to the API so it can verify the fingerprint. The API scopes new direct-upload idempotency keys to the authenticated account. Administrators can also replay their installation's legacy submissions. Run `npm.cmd run db:setup` before starting the updated API against an existing database.

The live check sent the same short 1080p fixture twice with 360p selected. The previous release created two jobs. Stage 6 returned the same ID twice and created one job. Two simultaneous requests for 360p and 720p also returned the same pair of IDs. With PostgreSQL and storage running, `npm.cmd run test:submissions` checks concurrent insertion and rollback in an isolated schema.

### Reuse source downloads on each worker

Workers cache source videos by their immutable object keys. Encoding multiple sizes and assembling their outputs can reuse the same local file. On each hit the worker checks the cached SHA-256. On a miss it checks the downloaded size and, for new uploads, the SHA-256 recorded by the API. The cache evicts the least recently used sources to stay within its byte limit. A source larger than the limit uses ordinary job scratch space.

Compose enables 1 GiB per worker by default. Set `SOURCE_CACHE_MAX_BYTES=0` to disable it. A worker started directly with Node defaults to disabled. To enable it on a server, set a positive byte limit and point `SOURCE_CACHE_DIR` at a directory on local SSD space dedicated to that worker. Each worker starts with a cold cache.

To see the cache in action, rebuild the worker image and run one worker. Submit the 66-second 1080p fixture with 360p and 720p selected, then check the worker logs for one `Downloaded source` and three `Source cache hit` entries for the upload. Run `npm.cmd run test:cache` to verify eviction, checksum failures, and oversized-source handling.

The live benchmark counted completed SeaweedFS GETs for the source file. Both cached runs produced MP4s that matched the baseline byte for byte at both resolutions.

| Setup | Source downloads | Source bytes fetched |
| --- | ---: | ---: |
| One worker, cache off | 4 | 376,040,076 |
| One worker, cache on | 1 | 94,010,019 |
| Two workers, cache on | 2 | 188,020,038 |

### Resume a direct multipart upload

The upload form sends 8 MiB parts straight to SeaweedFS with short-lived signed URLs. Keep the form open and click **Resume upload** after a connection drop, or use **Pause upload** to stop the current transfer. On resume the API asks SeaweedFS which parts are already saved. Selecting a different file, output size, or priority starts a new session.

PostgreSQL records the session for 24 hours. The API checks the part numbers and sizes, completes the object, and reads it once to validate the media before queuing the renditions. A repeated completion returns the original job IDs. The API periodically cleans up expired uploads. The existing `POST /jobs` API remains available for clients that send the file in a single request.

Run `npm.cmd run db:setup` before updating an existing installation. The HTTPS gateway accepts signed multipart PUTs on the application's own origin. In the native development workflow, database setup adds the loopback CORS origins to the bucket. Set `S3_UPLOAD_ENDPOINT` for a separate browser-reachable storage endpoint in that workflow. The setup commands and default ports work on this workstation.

For the demo, upload the 66-second 1080p fixture at 360p and 720p. Pause after a few parts, click **Resume upload**, and verify that the saved count is restored and both outputs appear once. In the live browser test I interrupted part 7 after six complete parts. The old upload path resent 94,010,019 bytes. The new path sent only parts 7 through 12, totaling 43,678,371 bytes on resume. FFprobe confirmed 66 seconds of H.264 video and AAC audio in both outputs.

Run `node --import tsx --test test/multipart.test.ts` with PostgreSQL and SeaweedFS running to check signed part sizes, repeated completion, and expiry. The part lifecycle follows the [Amazon S3 multipart upload APIs](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html).

### Share rate limits and enforce client quotas

Start Redis alongside PostgreSQL and SeaweedFS, then run `npm.cmd run db:setup` and restart the API. Sign in to obtain a session cookie. Submission and byte limits are scoped to the authenticated account, and a separate IP limit applies across accounts on the same network.

The default submission bucket allows a burst of six requests and refills six tokens per minute. Starting or resuming an upload, completing it, submitting through `POST /jobs`, and retrying a failed job use that bucket. Part signing has its own burst of 64 so a maximum-size video can request all its parts. Rate-limited requests return HTTP 429 with `Retry-After`. The dashboard and downloads remain available if Redis is down, and upload mutations return HTTP 503. [Redis rate limiter documentation](https://redis.io/docs/latest/develop/use-cases/rate-limiter/)

PostgreSQL caps each client at eight queued or running renditions and 2 GiB of active source bytes. A pending multipart session reserves bytes until it completes or expires. Once queued, the source counts once across its active renditions. The slot and byte checks run under a short per-client database lock so simultaneous requests cannot overbook. A request that hits a quota returns HTTP 429 with either `active_bytes` or `active_jobs`.

Configure the limits with `QUEUE_SUBMISSION_BURST`, `QUEUE_SUBMISSIONS_PER_MINUTE`, `QUEUE_CLIENT_ACTIVE_JOBS`, and `QUEUE_CLIENT_ACTIVE_BYTES`. API processes for the same queue use the same PostgreSQL database, `REDIS_URL`, and `QUEUE_RATE_NAMESPACE`.

Run `node --import tsx --test test/admission.test.ts` to repeat the burst across two API processes. The previous release accepted all ten requests from one client. The shared limiter accepted six and returned 429 for four, while a second client on the same IP could still submit. The test also races byte reservations and job submissions with smaller quota limits to check that concurrent requests stay within budget.

### Run two API replicas behind HAProxy

Stop the standalone `npm.cmd run api` process before binding HAProxy to the same port. From the project folder, run these commands in PowerShell.

```powershell
node scripts/Initialize-LocalTls.mjs
docker compose --profile api build api-a
docker compose --profile api --profile workers up -d --no-build --wait
```

Open the [Video Queue](https://127.0.0.1:3000) using the localhost certificate and account setup below. HAProxy is the browser entry point and sends requests to healthy replicas in round-robin order. Each replica checks PostgreSQL at `/readyz`; `/livez` reports whether its HTTP process responds. HAProxy overwrites forwarded client headers and Express trusts the dedicated proxy network. The proxy retries connection failures when the request has yet to be sent. [HAProxy configuration manual](https://docs.haproxy.org/3.0/configuration.html) · [Express proxy trust](https://expressjs.com/en/guide/behind-proxies/)

Both replicas read the same PostgreSQL upload sessions and Redis limits, and both use the private SeaweedFS bucket. A replica's temporary validation files are local scratch space. Existing Stage 2 outputs are available through a read-only mount of `DATA_DIR/outputs`. To keep the standalone API open while trying HAProxy, set `QUEUE_PUBLIC_PORT` to another port before starting Compose. Set `QUEUE_DEMO_URL` to that HTTPS URL if you run the demo on an alternate port. The live demos use the certificate and account variables in the QA section.

The demo saves the first part of an upload, stops the replica that opened the session, and completes both conversions through the survivor. It repeats the completion request, checks the original job IDs, downloads a byte range from each MP4, and starts the stopped replica again.

```powershell
node scripts/Test-ApiFailover.mjs 'D:/DistributedVideoQueue/fixtures/stage5-66s-1080p.mp4'
```

In the single-API baseline, stopping the process left the next upload request unable to connect. In the live failover run, `api-b` stopped after the first 8 MiB part. `api-a` found the saved part, queued both output sizes once, and served both downloads with `api-b` still down. HAProxy routed requests to both replicas after restart.

This setup covers losing one API process. HAProxy, PostgreSQL, Redis, and SeaweedFS each run as one instance.

### Bound storage retries

Safe object-store operations get up to three attempts with capped exponential backoff and jitter. Metadata attempts default to ten seconds with a 30-second budget. File transfers default to 60 seconds per attempt and two minutes in total. A download restarts from a fresh temporary file, then publishes that file only after the transfer succeeds. Worker lease cancellation stops both the current transfer and any scheduled retry.

The API leaves multipart create and complete at one attempt per request. It checks the object after an uncertain completion and uses the saved upload session on resume. Source and output PUT retries use the same immutable bytes and object key. Incomplete HTTP downloads can be requested again using a range. Storage errors use dependency responses, and invalid uploads return HTTP 422. Workers requeue transient failures with jitter and retain committed segments. Missing storage objects and invalid media can fail without spending the rest of the retry budget.

Use `S3_REQUEST_TIMEOUT_MS`, `S3_TRANSFER_TIMEOUT_MS`, and `S3_TRANSFER_BUDGET_MS` to tune the deadlines. The worker's separate job attempt budget still defaults to three attempts per phase.

### Keep worker slots available

Every FFmpeg command has a ten-minute watchdog, and each worker attempt has a 30-minute deadline by default. A timed-out child is killed and reaped before the slot is used again. If the lease is valid, the worker records a retryable failure and keeps the checkpoints already committed.

Each Compose worker gets a default limit of three CPUs, 1.5 GiB of memory, 192 processes or threads, and 1 GiB of temporary conversion space. The scratch limit uses a Linux tmpfs mount. Cached source videos use a separate disk directory with their existing byte limit. Tune the worker limits through `WORKER_CPUS`, `WORKER_MEMORY_LIMIT`, `WORKER_SCRATCH_SIZE`, `FFMPEG_TIMEOUT_MS`, and `WORKER_ATTEMPT_TIMEOUT_MS`. Native workers use the timeouts and inherit their host's resource controls. [Docker resource limits](https://docs.docker.com/engine/containers/resource_constraints/) · [Docker tmpfs mounts](https://docs.docker.com/engine/storage/tmpfs/)

Run the regression tests and, with the Compose queue idle, the live resilience drill.

```powershell
node --import tsx --test test/resilience.test.ts
node scripts/Test-WorkerResilience.mjs 'D:/DistributedVideoQueue/fixtures/short-1080p-av-sync.mp4'
```

The live drill pauses the normal workers, runs a disposable worker behind a fault-injecting storage proxy, and restores both workers when it finishes. In the drill, three HTTP 503 responses exhausted one storage request budget and the next job attempt produced a playable output. The eight-second watchdog killed a child that ignored graceful termination, and the same worker processed the next job and recovered the interrupted conversion. A separate scratch-limit check returned `ENOSPC` on an oversized write.

The automated tests cover stalled reads, truncated downloads, cancellation, permanent storage errors, and hard termination. The resilience tests run on both Windows and the Linux worker image.

## Testing, security, and recovery

### Start the secured app

```powershell
node scripts/Initialize-LocalTls.mjs
docker compose --profile api build api-a
docker compose --profile api --profile workers up -d --no-build --wait
```

Use [Video Queue over HTTPS](https://127.0.0.1:3000). The localhost certificate is self-signed. Configure a client to trust the specific certificate in `.tls/localhost.pem`, or use a certificate issued by your development CA in `.tls/queue.pem`. For Node demos, set `NODE_EXTRA_CA_CERTS` to the absolute path of the public certificate. Keep the TLS private key and account setup codes in private local storage. Direct native API runs bind to loopback HTTP for development and use a separate development cookie.

Create an account with `node --import tsx scripts/Manage-Account.mjs create USERNAME`. Add `--admin` for the installation operator. Select **Use a setup code** on the login screen and choose a password of at least 14 characters. A setup code expires after 24 hours and works once. The `reset` operation creates a new code and revokes existing sessions. Members can access their own jobs, downloads, and upload sessions. Administrators can also access the earlier local queue history and global metrics. Uploads from the earlier anonymous UI expire under their original session limits.

Passwords use salted scrypt. PostgreSQL stores hashes of random session tokens and enforces a 12-hour lifetime. HTTPS sessions use Secure, HttpOnly, SameSite cookies. The API checks browser origins for writes, validates upload metadata and ranges, uses restrictive content-security headers, and rate-limits sign-in across replicas. The HTTPS gateway forwards signed part PUTs to storage and strips app credentials from those requests. API and worker containers run as a non-root user with capabilities dropped. [OWASP password storage](https://cheatsheetseries.owasp.org/cheatsheets/Password_Storage_Cheat_Sheet.html) · [OWASP session management](https://cheatsheetseries.owasp.org/cheatsheets/Session_Management_Cheat_Sheet.html)

The Docker runtime gets FFmpeg from Debian's security-maintained packages. The verified image uses FFmpeg 7.1.6. Finish checkpointed jobs before rolling out a new encoder build so workers can continue using the fingerprint recorded with their segments. [Debian FFmpeg security tracker](https://security-tracker.debian.org/tracker/source-package/ffmpeg)

### Reproduce QA checks

```powershell
npm.cmd run typecheck
npm.cmd test
npm.cmd audit
```

For the live API drills, set `QUEUE_DEMO_USERNAME` and `QUEUE_DEMO_PASSWORD` for a dedicated test account, or point `QUEUE_DEMO_SESSION_FILE` to a private file with a valid session cookie. Use `node scripts/Test-QueueLoad.mjs 360 16` for authenticated reads across both replicas. The final local run completed 360 reads at concurrency 16 across both replicas with a p95 of 388 ms. These results describe this workstation and workload. The failover drill resumed a 66-second 1080p upload after losing one API replica. The surviving replica accepted one idempotent submission and served partial-content downloads for its 360p and 720p renditions.

The browser test requires Playwright and Microsoft Edge and pins the local certificate's public-key fingerprint for the test. Set `PLAYWRIGHT_MODULE` to the installed Playwright module if needed. Set `QUEUE_BROWSER_CREDENTIALS_FILE` to a private JSON file containing `username` and `password`, then pass an upload fixture larger than 8 MiB to `node scripts/Test-QueueBrowser.mjs`. The test verifies login, pause after the first part, resume, conversion, download, and logout. The API tests cover unauthenticated requests, cross-account isolation, cross-origin writes, upload size validation, shared sign-in limits, single-use setup codes, expired and revoked sessions, job quotas, and worker and storage failures.

Docker Scout reported these critical and high findings in the tested images. The PostgreSQL findings were flagged in the Go standard library bundled in its startup helper, `gosu`. The application findings were in Debian's Expat, Speex, and Perl packages. [PostgreSQL image issue](https://github.com/docker-library/postgres/issues/1271) · [Expat tracker](https://security-tracker.debian.org/tracker/source-package/expat) · [Speex tracker](https://security-tracker.debian.org/tracker/source-package/speex) · [Perl tracker](https://security-tracker.debian.org/tracker/source-package/perl)

| Image | Critical | High |
| --- | ---: | ---: |
| Queue API and workers | 0 | 7 |
| PostgreSQL | 4 | 30 |
| Redis | 1 | 10 |
| SeaweedFS | 0 | 7 |
| HAProxy | 0 | 0 |

### Back up and test recovery

Set `QUEUE_BACKUP_KEY_FILE` to a private file containing a randomly generated passphrase of at least 24 bytes. Keep a separate protected copy of the key. Choose a new directory for each snapshot.

```powershell
node scripts/Backup-Queue.mjs create 'D:/DistributedVideoQueue/backups/my-snapshot'
node scripts/Backup-Queue.mjs restore 'D:/DistributedVideoQueue/backups/my-snapshot'
```

Creation stops the Compose queue and its data services so PostgreSQL, SeaweedFS, Redis, and the legacy outputs are snapshotted together. It restarts the services afterward. Archives use AES-256-GCM with a scrypt-derived key and authenticate before restore. New backups record the storage image digests inside authenticated metadata so restore can run with the built application image and access to the recorded storage images. The restore drill creates separate volumes and a private network, checks the database snapshot and Redis, verifies a recovered source against its SHA-256, and probes the restored MP4. Add `--retain` to keep the recovered volumes for an operator-controlled cutover. Save deployment configuration and certificates separately. Live volume encryption depends on the host or storage provider. The local Compose service ports are loopback-only and retain local development credentials.

The verified recovery drill ran from outside the project directory and restored 54 jobs, one account, and 98 video checkpoints. It checked a stored input against its SHA-256 and probed the corresponding output. Separate checks rejected an incorrect backup passphrase and altered ciphertext before creating restore volumes.
