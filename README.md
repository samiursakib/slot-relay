# slot-relay

slot-relay is a compute scheduler for a proposed marketplace where users lease capacity to run AI workloads. The demo starts with a predefined CPU job. It queues a bundled CSV analysis in PostgreSQL, executes it in a separate Go worker process, and stores the result with its attempt history.

## Run locally

You need Go 1.27.4 or newer and a running PostgreSQL server with the `createdb` and `psql` clients. The example assumes your local PostgreSQL role matches your OS user and can create databases. If you already have an empty database, set `DATABASE_URL` to its connection string and skip `createdb`.

```sh
createdb slot_relay
export DATABASE_URL='postgresql:///slot_relay?host=/run/postgresql'
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/001_jobs.sql
```

Adjust the socket path or connection string for your server. Apply the migration once per database.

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

## Implementation status

PostgreSQL atomically claims a queued job and creates its attempt. Each worker processes one job at a time. Go provides separate deployable binaries, goroutines for the HTTP server, and context cancellation for shutdown and execution deadlines.

Worker registration, heartbeats, lease expiry and recovery, cancellation, queue caps, usage recording, and the public demo are upcoming. If a worker is killed mid-job, the current scaffold leaves the job in `running` state.

## AI-assisted development

I used OpenAI Codex to help scaffold the API, worker, and PostgreSQL schema. I verified the first workflow locally by submitting a CSV job and inspecting the stored result and attempt history.
