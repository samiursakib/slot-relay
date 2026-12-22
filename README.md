# slot-relay

slot-relay is a compute scheduler for a proposed marketplace where users lease capacity to run AI workloads. The demo starts with a predefined CPU job. It queues a bundled CSV analysis in PostgreSQL, executes it in a separate Go worker process, and stores the result with its attempt history.

## Run locally

You need Go 1.27.4 or newer and a running PostgreSQL server with the `createdb` and `psql` clients. The example assumes your local PostgreSQL role matches your OS user and can create databases. If you already have an empty database, set `DATABASE_URL` to its connection string and skip `createdb`.

```sh
createdb slot_relay
export DATABASE_URL='postgresql:///slot_relay?host=/run/postgresql'
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/001_jobs.sql
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/002_workers.sql
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/003_attempt_leases.sql
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/004_job_cancellation.sql
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/005_outstanding_jobs_index.sql
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/006_job_usage.sql
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/007_public_demo.sql
```

Adjust the socket path or connection string for your server. Apply each migration once, in order. To upgrade an existing database, stop the old API and all workers, apply only the pending migrations, then restart the processes with the new binaries. The lease migration marks existing unfinished attempts as expired so workers can recover them.

In separate terminals with the same `DATABASE_URL`, start the API and worker.

```sh
go run ./cmd/api
```

```sh
WORKER_ID=local-worker go run ./cmd/worker
```

The API binds to `127.0.0.1:8080` by default. Set `HTTP_ADDR` to override it. The worker uses its hostname and PID when `WORKER_ID` is unset.

## Use the browser dashboard

Open `http://127.0.0.1:8080/` and select **Run CSV analysis**. The detail panel shows the job's status, CSV result, attempt history, and simulated usage. The **Workers** panel shows registered instances, slot counts, and last heartbeats.

To try cancellation, stop the worker, submit another job, and select **Cancel job** while it is queued. Start the worker again and confirm that the job remains cancelled. Use **Open** with a job ID or **Copy link** to revisit a job.

## Submit and inspect a job

```sh
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS -i -X POST http://127.0.0.1:8080/jobs \
  -H 'Content-Type: application/json' \
  -d '{"kind":"analyze_dataset"}'
```

The API returns HTTP 202 and a `Location` header such as `/jobs/1`. Fetch that path to check the status, result, and attempt history.

When 100 jobs are queued or running, new submissions receive HTTP 429 with a `job queue is full` error. A client can retry after a job completes, fails, or is cancelled.

```sh
curl -fsS http://127.0.0.1:8080/jobs/1
```

Once completed, the bundled dataset returns five rows, a total of 130, and category totals of 71 for electronics, 42 for books, and 17 for home. The attempt includes the worker ID and start and finish times. For attempts with a lease, `lease_expires_at` records the most recent deadline.

Jobs completed after the usage migration include a `usage` object with `attempt_id` and `elapsed_ms`. Jobs completed before the migration remain readable and omit that object.

## Cancel a job

```sh
curl -fsS -X POST http://127.0.0.1:8080/jobs/1/cancel
```

Use the ID of a queued or running job. The API returns HTTP 200 with the job ID and `cancelled` status, including on repeated cancellation. An unknown job returns 404, and a completed or failed job returns 409. The job and its attempt history remain available through `GET /jobs/:id`.

## Inspect workers

Start a second worker in another terminal with `WORKER_ID=local-worker-2 go run ./cmd/worker`. List registered workers with the API.

```sh
curl -fsS http://127.0.0.1:8080/workers
```

Each row reports the worker instance ID, its slot count, its last heartbeat, and its status.

| Status | Meaning |
| --- | --- |
| `available` | The heartbeat is fresh and the worker has no unfinished attempt. |
| `busy` | The heartbeat is fresh and the worker has an unfinished attempt. |
| `offline` | The last heartbeat is at least 15 seconds old, even if an attempt remains unfinished. |

Stop one worker and check the endpoint again after 15 seconds to see it go offline while the other worker remains available.

## Technical decisions

### Go and Gin

Go gives the API and worker separate deployable binaries. Goroutines let the API serve requests while the main goroutine waits for shutdown signals. Contexts carry cancellation and deadlines through HTTP handlers, database calls, and job execution. Gin handles HTTP routing and JSON validation. Job and attempt types live in plain Go packages so the worker can use them without depending on Gin.

### PostgreSQL and pgx

PostgreSQL holds the queue, attempt history, and results in one database. Keeping them together lets a single SQL statement claim a job and create its attempt atomically. The claim uses `FOR UPDATE SKIP LOCKED` so workers can skip rows another worker is claiming. A second atomic statement finishes the active attempt and updates the job result or error. The Go store uses pgx and pgxpool to control the SQL directly and reuse database connections across requests and polling cycles.

### Separate API and worker processes

The local demo runs the API and worker directly with Go. This keeps setup to Go and PostgreSQL, and separate processes let us stop a worker while the API stays available. Each worker polls PostgreSQL and handles one job at a time. The initial execution model has a single active job per worker and uses the database as the queue.

### Bundled job inputs

The API accepts a predefined job kind, and the worker embeds the CSV in its binary. Fixed inputs make the demo repeatable and let a fresh worker run the same job without shared files, uploads, or GPU hardware.

### Worker identity, slots, and liveness

Each process registers one simulated slot under a random instance ID. This keeps two processes with the same `WORKER_ID` label distinct and lets attempt history retain its existing label. The job claim records the instance ID atomically, and a partial unique index enforces one unfinished attempt per instance. Older attempts keep their original labels.

Workers heartbeat every five seconds in a separate goroutine so job execution can continue independently. PostgreSQL supplies the timestamps and computes status in one query, which avoids clock differences and keeps liveness and attempt state in the same read. The 15-second threshold allows short interruptions before reporting a worker as offline. Each restart creates a new instance, and older registrations remain visible as offline.

### Attempt leases and crash recovery

Claiming a job grants its attempt a 15-second lease. The worker renews it every 5 seconds during execution, independently of its heartbeat. PostgreSQL timestamps keep expiry decisions consistent across processes. A failed renewal cancels local execution and lets recovery proceed when the lease expires.

Workers sweep expired attempts in batches of up to 25. Recovery closes each expired attempt with a `lease expired` error and requeues its job atomically. The third expired attempt fails the job and records that the attempt limit was reached. A job that returns an execution error becomes `failed` immediately.

Renewal, completion, and recovery lock the job before updating its attempt. Checking lease expiry after acquiring that lock prevents a result delayed by contention from committing after its lease expired. Recovery skips locked jobs so concurrent workers can sweep different attempts. A pause or database interruption can cause a job to run again, so predefined jobs should tolerate repeat execution. Only an active, unexpired attempt can commit a result.

### Job cancellation

Cancellation locks the job row before updating its status and closing any unfinished attempt in the same transaction. Claims, completion, and recovery coordinate through that row, so cancellation and completion have a single committed outcome. Repeating a successful cancellation returns the same status.

The database marks the job cancelled immediately. The worker stops cooperatively when it next tries to renew the lease, normally within five seconds. A result that arrives before the worker notices cancellation is rejected because the attempt has already ended.

### Queue capacity

The API caps outstanding jobs at 100 across all API processes connected to the same database. Running jobs use capacity so lease recovery can move them back to queued without increasing the number of outstanding jobs. Terminal jobs release capacity, and databases already above the limit can drain while submissions are rejected.

Submissions take a PostgreSQL transaction advisory lock before checking capacity and inserting. The capacity check uses a fresh read-committed snapshot after acquiring the lock so it sees the preceding submission. This serializes admissions across API processes. A partial index excludes terminal job history from the capacity check.

**Trade-off.** The shared lock prevents concurrent API processes from accepting more jobs than the cap allows. During bursts, submissions wait for earlier admission transactions to finish, which can increase submission latency.

### Usage recording

A successful completion saves the accepted result, closes the attempt, and inserts a usage record in the same PostgreSQL transaction. The job ID is the usage record's primary key. If the same successful attempt submits completion again, the stored usage record identifies it as a replay and the original result and usage are preserved. A stale attempt cannot record usage.

**Trade-off.** Usage measures elapsed wall-clock milliseconds for the accepted attempt, using the timestamps PostgreSQL records when that attempt starts and finishes. This gives the demo one auditable record per completed job. The duration includes time outside CPU execution and excludes work done by failed, cancelled, or expired attempts. The record is for simulated accounting.

### Browser dashboard

The API serves the embedded HTML, CSS, and JavaScript at `/`. The dashboard uses the same JSON endpoints as command-line clients. Embedding keeps the demo in the Go binary and avoids a separate frontend build. The browser handles temporary UI state and refreshes active jobs and worker status every 2.5 seconds.

**Trade-offs.** Polling reuses the existing API and can briefly lag behind PostgreSQL. Very short jobs may complete between polls, so attempt history is the source for inspecting those runs. The recent list stores up to 12 submitted job IDs in this browser, which avoids a server-wide job listing and limits cross-device history to jobs opened by ID or direct link. Job links identify records, and access follows the same rules as the API.

### Public demo mode

Set `SLOT_RELAY_PUBLIC_DEMO=1` on the API process to run the web server and two worker loops in one binary. A fatal worker error stops the program so the host can restart it. The API uses `HTTP_ADDR` when supplied, or combines the host's `IP` (or `HOST`) with `PORT`. Use a dedicated demo database and keep `DATABASE_URL` in the host's private environment settings.

Public mode caps accepted submissions at 30 per rolling minute across the shared database. The existing 100-job cap still applies. Submission returns a cancellation token once, and the browser stores it locally. API clients send it in the `X-Job-Cancellation-Token` header. Shared job links allow inspection, and cancellation requires the token. Job results use bundled public data. The hosted process prunes terminal jobs submitted more than seven days ago along with their usage and attempts. It also prunes unreferenced worker registrations after seven days without a heartbeat.

**Trade-offs.** One web process fits a host without separately supervised workers. Restarting that process interrupts both worker loops, and unfinished work relies on lease recovery. A shared admission limit bounds demo work and lets one visitor use capacity that others are waiting for. Per-job tokens avoid accounts and make cancellation depend on keeping the token. Seven-day retention limits storage growth and means old links can expire.

## Deploy the demo with Render and Neon

Create a dedicated Neon PostgreSQL project in a region near the Render service. Use the direct TLS connection string from Neon's **Connect** dialog. The API already pools connections with pgx. Set `DATABASE_URL` privately in your shell, then apply the migrations once to the fresh database.

```sh
(
  set -e
  for migration in migrations/*.sql; do
    psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f "$migration"
  done
)
```

Create a Render **Web Service** from the branch containing the public-demo changes and choose the **Go** runtime and **Free** instance type.

| Setting | Value |
| --- | --- |
| Build command | `go build -trimpath -o slot-relay ./cmd/api` |
| Start command | `./slot-relay` |
| Health check path | `/healthz` |
| `DATABASE_URL` | The Neon direct TLS connection string, stored as a secret |
| `SLOT_RELAY_PUBLIC_DEMO` | `1` |
| `GIN_MODE` | `release` |
| `IP` | `0.0.0.0` |

Render supplies `PORT`. Use the generated HTTPS URL to submit a CSV job, confirm that the result and usage appear, and check that both workers register. Repeat the check after an idle period to verify cold-start behavior before sharing the link.

**Hosting trade-off.** Render's free web service sleeps after 15 minutes without inbound traffic. Its workers pause along with it, and the next visit can take about a minute to wake the app. Neon keeps PostgreSQL storage separate from the web process. Worker polling can keep the database active while the web process is awake, so review Neon's free compute allowance after deployment. [Render free tier](https://render.com/docs/free) · [Render Go runtime](https://render.com/docs/language-support) · [Neon plans](https://neon.com/docs/introduction/plans)

## Implementation status

Worker registration, heartbeats, lease-based recovery, job cancellation, the queue cap, usage recording, and the local browser dashboard are implemented. If a worker dies mid-job, another worker can recover the job after the lease expires. Public hosting is upcoming.

## AI-assisted development

I used OpenAI Codex to help scaffold the API, worker, and PostgreSQL schema. I verified the first workflow locally by submitting a CSV job and inspecting the stored result and attempt history.
