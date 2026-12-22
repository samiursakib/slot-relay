# slot-relay

slot-relay is a compute scheduler for a proposed marketplace where users lease capacity to run AI workloads. The demo starts with a predefined CPU job. It queues a bundled CSV analysis in PostgreSQL, executes it in a separate Go worker process, and stores the result with its attempt history.

## Run locally

You need Go 1.27.4 or newer and a running PostgreSQL server with the `createdb` and `psql` clients. The example assumes your local PostgreSQL role matches your OS user and can create databases. If you already have an empty database, set `DATABASE_URL` to its connection string and skip `createdb`.

```sh
createdb slot_relay
export DATABASE_URL='postgresql:///slot_relay?host=/run/postgresql'
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/001_jobs.sql
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/002_workers.sql
```

Adjust the socket path or connection string for your server. Apply each migration once, in order. If the database already has the jobs schema, apply only `002_workers.sql` before starting the new API and workers.

In separate terminals with the same `DATABASE_URL`, start the API and worker.

```sh
go run ./cmd/api
```

```sh
WORKER_ID=local-worker go run ./cmd/worker
```

The API binds to `127.0.0.1:8080` by default. Set `HTTP_ADDR` to override it. The worker uses its hostname and PID when `WORKER_ID` is unset.

## Submit and inspect a job

```sh
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS -i -X POST http://127.0.0.1:8080/jobs \
  -H 'Content-Type: application/json' \
  -d '{"kind":"analyze_dataset"}'
```

The API returns HTTP 202 and a `Location` header such as `/jobs/1`. Fetch that path to check the status, result, and attempt history.

```sh
curl -fsS http://127.0.0.1:8080/jobs/1
```

Once completed, the bundled dataset returns five rows, a total of 130, and category totals of 71 for electronics, 42 for books, and 17 for home. The attempt includes the worker ID and start and finish times.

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

## Implementation status

Worker registration and heartbeats are implemented. If a worker is killed mid-job, its status becomes `offline` and the job stays `running`. Lease expiry and recovery, cancellation, queue caps, usage recording, and the public demo are upcoming.

## AI-assisted development

I used OpenAI Codex to help scaffold the API, worker, and PostgreSQL schema. I verified the first workflow locally by submitting a CSV job and inspecting the stored result and attempt history.
