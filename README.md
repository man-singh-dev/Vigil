# Vigil

[![CI](https://github.com/man-singh-dev/Vigil/actions/workflows/ci.yml/badge.svg)](https://github.com/man-singh-dev/Vigil/actions/workflows/ci.yml)

**A high-throughput camera heartbeat and event ingestion service, written in Go.**

Vigil is a small, focused backend that simulates the ingest layer of a Video Management System (VMS). Cameras send heartbeats and events (e.g. `motion_detected`). Vigil ingests them concurrently, pushes back with `429` when it is overloaded, tracks which cameras are online in a sharded in-memory registry, and stores events in MongoDB in batches, exactly once, even when they are sent more than once.

> **Status:** Stages 1 and 2 are complete, and Stage 3's reliability work is in: failed MongoDB writes are retried with backoff, a circuit breaker stops calling MongoDB during an outage, and a bounded in-memory buffer holds events until it is back. A chaos test (MongoDB stopped for 30s under load) lost **0 events**. Metrics (Step 3.6) are next. Every number in this README comes from [docs/benchmarks.md](docs/benchmarks.md). Anything not measured yet is marked TBD.
>
> **Scope:** Stages 1 to 4 are the core project. Stages 5 (Kafka) and 6 (Docker/Kubernetes) are **optional extensions** that I will add only after the core is solid and measured. Sections marked _(optional)_ describe planned work, not finished work.

---

## Highlights

- **Ingest with backpressure.** `POST /v1/heartbeat` and `POST /v1/events` validate the body, push a job onto a bounded channel, and return `202`. When the channel is full, they return `429` with `Retry-After: 1` right away.
- **Batched, idempotent storage.** Events are written to MongoDB with one `InsertMany` per 500 events or per 200ms, whichever comes first. A unique index on `(camera_id, event_id)` plus unordered inserts make resent events harmless. In a load test, **29,370 retries after `429` rejections lost nothing that got through**; a rejected request was never stored, so those retries don't exercise the unique index. Real duplicates came from a later run: **12 events resent after client timeouts were each stored once**. Details: [retries](docs/benchmarks.md#end-to-end-with-mongodb-step-29), [duplicates](docs/benchmarks.md#maximum-sustained-ingest-rate-step-42)
- **Backpressure all the way to the camera.** If MongoDB slows down, the batcher blocks, the workers wait, the queue fills and cameras get `429`s, instead of Vigil buffering in memory until it crashes. Measured: with a deliberately tiny Vigil, batch size 500 gave **0 rejections** at ~4,500 requests/s, and batch size 1 gave **52,654**.
- **Survives a MongoDB outage.** Failed writes are retried with backoff; after 3 failures in a row a circuit breaker stops calling MongoDB and batches go into a bounded buffer, written once MongoDB is back. Chaos test with MongoDB stopped for 30s under ~1,200 requests/s: **12,000 of 12,000 events stored, 0 rejections**. The first run of that test found that detection took ~25s and cost 1,143 events; see the bottleneck log. [Details](docs/benchmarks.md#mongodb-outage-step-34)
- **Offline detection.** A camera is offline after 30s of silence. The API computes this on every read, so it's never stale, and a background tracker logs each `camera offline` / `camera back online` transition once.
- **Sharded registry, measured.** With 256 shards, each with its own lock, `Touch` ran at **28.0M ops/s vs 6.9M ops/s** for a single lock at 8 cores on an 8-core laptop (about 4×). On a 2-core VM, sharding was **slower** than one lock. [Details](docs/benchmarks.md)
- **Graceful shutdown with no lost events.** On SIGINT/SIGTERM: readiness off → HTTP shutdown → queue drained → last batch flushed → MongoDB closed. Each step stops a producer before its consumer.
- **Camera simulator.** `camsim` runs one goroutine per camera, respects `Retry-After`, retries rejected events with the same ID and timestamp (exponential backoff with jitter), and reports p50/p90/p99/max latency.
- **Checked in CI.** `gofmt`, `go vet` and `go test -race` run on every push and pull request.

---

## Why this project exists

I built Vigil to practice the problems that matter when a system has to watch millions of devices:

- Handling a large number of concurrent connections with goroutines, without leaking them
- Applying **backpressure** instead of crashing under overload
- Avoiding global locks by **sharding** state
- Making writes **idempotent**, so retries are always safe
- Surviving a failing database with **retries, circuit breaking and buffering** (Stage 3)
- Proving performance with **benchmarks, load tests, the race detector and pprof**, not guesses

It is deliberately small. No Kubernetes, Kafka, auth or UI. The goal is strong fundamentals and honest measurement.

---

## Architecture

```
 ┌─────────────┐   HTTP    ┌───────────────────────────────────────────────┐
 │  Camera     │ ───────▶  │                  Vigil server                 │
 │  simulator  │ ◀── 429 ─ │                                               │
 │ (N goroutines)          │  ┌─────────┐   bounded    ┌───────────────┐   │
 └─────────────┘           │  │ Ingest  │   channel    │ Worker pool   │   │
                           │  │ handler │ ───────────▶ │ (M goroutines)│   │
                           │  └─────────┘  (429 when   └──┬─────────┬──┘   │
                           │       │         full)        │         │      │
                           │       │       every job      ▼         │      │
                           │       │      ┌──────────────────┐      │      │
                           │       │      │ Sharded registry │      │      │
                           │       │      │ + offline tracker│      │      │
                           │       │      └────────┬─────────┘      │      │
                           │       ▼               │                │ events
                           │  /healthz /readyz     ▼                ▼      │
                           │              GET /v1/cameras   ┌────────────┐ │
                           │                                │  Batcher   │ │
                           │                                │ 500 / 200ms│ │
                           │                                └─────┬──────┘ │
                           └──────────────────────────────────────┼────────┘
                                                                  ▼ InsertMany
                                                             ┌─────────┐
                                                             │ MongoDB │
                                                             └─────────┘
```

**Request flow**

1. A camera sends `POST /v1/heartbeat` or `POST /v1/events`.
2. The handler validates the payload, stamps it with the server's receive time, and tries to push it onto a **bounded channel**. If the channel is full, it returns `429 Too Many Requests` right away.
3. A **worker pool** drains the channel. For every job, a worker updates the camera's last-seen time in the **sharded registry** (using the server's receive time, not the camera's clock).
4. For events, the worker also hands the event to the **batcher**, which writes to MongoDB with `InsertMany` when 500 events are waiting or 200ms have passed. Duplicate events are refused by a unique index and counted as already stored.
5. A background **offline tracker** logs cameras that have been silent for longer than `VIGIL_OFFLINE_AFTER`. `GET /v1/cameras` reports each camera's status, computed at the moment of the request.

---

## Features

| Area | Feature | Status |
|---|---|---|
| Concurrency | Fixed-size worker pool reading from one channel | Implemented |
| Concurrency | `context` cancellation (signal context, timeouts on shutdown, drain and flush) | Implemented |
| Backpressure | Bounded queue; `429` + `Retry-After: 1` when full | Implemented |
| Backpressure | Blocking batcher, so a slow database pushes back to the cameras | Implemented |
| Operability | Graceful shutdown: readiness off, HTTP shutdown, queue drain, final flush, MongoDB close | Implemented |
| Reliability | Panic recovery in workers (logged, counted, worker keeps running) | Implemented |
| Operability | `/healthz` (liveness) and `/readyz` (shutdown flag, queue ≥ 90% full) | Implemented |
| Scaling | Sharded in-memory registry (FNV hash of `camera_id`) | Implemented |
| Registry | Offline detection: derived on read, plus a tracker that logs each transition once | Implemented |
| API | Camera query endpoints (`GET /v1/cameras/{id}`, `GET /v1/cameras?status=...`) | Implemented |
| Storage | Batched MongoDB `InsertMany` (size or time), unordered | Implemented |
| Storage | Indexes: `(camera_id, ts)`, unique `(camera_id, event_id)`, TTL on `received_at` | Implemented |
| Storage | Idempotent writes: duplicate events count as stored | Implemented |
| Proof | Camera simulator with latency percentiles and same-ID event retries | Implemented |
| Proof | End-to-end load tests with MongoDB | Implemented |
| Reliability | Retry failed batches with exponential backoff and jitter | Implemented |
| Reliability | Circuit breaker around MongoDB writes (closed, open, half-open) | Implemented |
| Reliability | Bounded in-memory fallback buffer, drained after recovery | Implemented |
| Operability | pprof endpoint | Implemented |
| Operability | Live metrics with expvar at /debug/vars | Implemented |
| Decoupling _(optional, Stage 5)_ | Kafka between ingest and storage, partitioned by `camera_id`, idempotent consumer | Planned |
| Deployment _(optional, Stage 6)_ | Dockerfile, Kubernetes manifests with probes and graceful termination | Planned |

---

## Project structure

```
vigil/
├── .github/workflows/
│   └── ci.yml          # gofmt, go vet, go test -race
├── cmd/
│   ├── vigil/          # server entrypoint, wiring, the job processor
│   ├── camsim/         # camera simulator / load generator
│   └── consumer/       # (planned, optional Stage 5) Kafka consumer → MongoDB writer
├── internal/
│   ├── api/            # HTTP handlers, validation, routing, health and camera endpoints
│   ├── ingest/         # bounded queue + worker pool
│   ├── registry/       # sharded camera state + offline tracker
│   ├── config/         # env-based configuration
│   ├── model/          # Heartbeat and Event types, validation
│   ├── store/          # MongoDB connection, indexes, event documents, batcher
│   └── queue/          # (planned, optional Stage 5) Kafka producer/consumer wrappers
├── deploy/
│   └── k8s/            # (planned, optional Stage 6) Deployment, Service, ConfigMap
├── docs/
│   ├── benchmarks.md   # raw results and methodology
│   └── decisions.md    # design decisions already implemented
├── check.ps1           # runs the CI checks locally on Windows
├── go.mod
└── README.md
```

---

## Getting started

### Prerequisites

- Go 1.25+ (from `go.mod`; an older Go downloads the right toolchain automatically)
- MongoDB. The quickest way is Docker:

```bash
docker run -d --name vigil-mongo -p 27017:27017 mongo:7
```

Vigil pings MongoDB at startup and **exits if it can't reach it** within 5 seconds.

### Run the server

```bash
go run ./cmd/vigil
```

The server logs JSON to stdout: startup settings, `camera offline` / `camera back online` transitions, `circuit breaker changed` with the old and new state, and at shutdown, `events stored` with `written`, `duplicates`, `failed`, `retries`, `buffered`, `dropped` and `unsaved`.

### Run the camera simulator

```bash
# 1,000 cameras, one heartbeat every 5s, for 60s
go run ./cmd/camsim -cameras 1000 -interval 5s -duration 60s -target http://127.0.0.1:8080
```

| Flag | Default | Description |
|---|---|---|
| `-cameras` | `100` | Number of simulated cameras (one goroutine each) |
| `-interval` | `5s` | Time between heartbeats per camera |
| `-target` | `http://127.0.0.1:8080` | Vigil base URL (an IP, so Windows doesn't look up `localhost` for every new connection) |
| `-duration` | `30s` | How long to run (Ctrl+C also stops it) |
| `-event-rate` | `0.05` | Chance that a tick also sends a `motion_detected` event (0 to 1) |
| `-event-retries` | `5` | How many times to resend a rejected event, with the same ID and timestamp (0 never retries) |
| `-conns` | `256` | Connections shared by all cameras; a request waits for a free one, and that wait counts in its latency |
| `-warmup` | `5s` | Requests in the first part of the run are sent but not counted in latencies, status counts or `req_per_sec`; must be less than `-duration` |
| `-run-id` | 8 random hex characters | Part of every event ID (`<camera_id>-<run_id>-evt-<n>`, at most 32 characters); reuse it to resend the same events |

Each camera starts at a random offset within one interval. After a `429` or `503`, it waits for the `Retry-After` delay. Rejected events (`429`, `503` or a network error) are resent with the **same bytes**; when the server gives no `Retry-After`, the wait is exponential backoff from 100ms, capped at 2s, plus random jitter. Heartbeats are never resent: the next one replaces them. All cameras share one HTTP client with at most `-conns` connections, so thousands of cameras don't open thousands of connections at once. When the run ends, camsim prints one summary line:

```
INFO simulation finished took=... requests=... req_per_sec=... accepted=... rejected=... unavailable=... other=... net_errors=... events=... event_retries=... events_lost=... p50=... p90=... p99=... max=...
```

- `took`: the measured time, the run minus `-warmup`. `requests` and `req_per_sec` cover only that time.
- `accepted`: `202` responses. `rejected`: `429` responses. `unavailable`: `503` responses. `other`: any other status. `net_errors`: requests with no response. All five leave out the warm-up.
- `events`: events generated. `event_retries`: resends. `events_lost`: events given up on after the last retry. These three cover the **whole run**, warm-up included, so they can be checked against MongoDB.
- Latency percentiles cover every measured request that got a response, timed until the `202`/`429`/`503`, not until the event is in MongoDB.

**Check that everything was stored exactly once:**

```bash
docker exec vigil-mongo mongosh vigil --quiet --eval "db.events.countDocuments()"
```

On a fresh database, this should equal `events − events_lost`. Each run picks a new `-run-id`, so on a database that already has events, the count should grow by `events − events_lost`.

**See idempotency:** run camsim twice with the same `-run-id` (for example `-run-id demo1`). The second run resends the same event IDs, so the count grows only by events the first run didn't reach.

### Windows PowerShell notes

- Use `curl.exe`, not `curl`. In Windows PowerShell, `curl` is an alias for `Invoke-WebRequest`.
- Quote flags that contain `=`, `.` or `^`, or PowerShell splits them before Go sees them:

```powershell
curl.exe -i http://localhost:8080/readyz
go test "-run=^$" "-bench=." -benchmem "-cpu=1,2,4,8" -count=3 ./internal/registry
```

- To POST JSON, put the body in a file, so PowerShell doesn't strip the quotes inside it:

```powershell
curl.exe -i -X POST http://localhost:8080/v1/heartbeat -H "Content-Type: application/json" --data-binary "@hb.json"
```

- In `mongosh --eval` strings, escape `$` as `` `$ `` so PowerShell doesn't treat `$group` as a variable.
- Environment variables set with `$env:NAME = "value"` stay set for the whole window. Remove them with `Remove-Item Env:NAME`.

### Configuration

All settings are environment variables. Invalid values (non-positive numbers, bad durations) stop the server at startup.

| Variable | Default | Used today | Description |
|---|---|---|---|
| `VIGIL_ADDR` | `:8080` | Yes | HTTP listen address |
| `VIGIL_WORKERS` | `64` | Yes | Worker pool size |
| `VIGIL_QUEUE_SIZE` | `10000` | Yes | Bounded queue capacity |
| `VIGIL_SHARDS` | `256` | Yes | Number of registry shards |
| `VIGIL_OFFLINE_AFTER` | `30s` | Yes | A camera is offline after this much silence |
| `VIGIL_BATCH_SIZE` | `500` | Yes | Max events per MongoDB write |
| `VIGIL_BATCH_INTERVAL` | `200ms` | Yes | Max wait before flushing a partial batch |
| `VIGIL_FLUSH_RETRIES` | `3` | Yes | Retries for a failed MongoDB write (0 never retries) |
| `VIGIL_BREAKER_THRESHOLD` | `3` | Yes | Failed MongoDB writes in a row before the circuit breaker opens |
| `VIGIL_BREAKER_COOLDOWN` | `10s` | Yes | How long the breaker stays open before one trial write |
| `VIGIL_BUFFER_SIZE` | `50000` | Yes | Events the fallback buffer holds while MongoDB is down; when full, the oldest are dropped and counted |
| `VIGIL_MONGO_URI` | `mongodb://localhost:27017` | Yes | MongoDB connection string (never logged, as it can contain a password) |
| `VIGIL_MONGO_DB` | `vigil` | Yes | MongoDB database name |
| `VIGIL_EVENT_TTL` | `168h` | Yes | Event retention, enforced by a TTL index on `received_at` |
| `VIGIL_PPROF_ADDR` | `localhost:6060` | Yes | Debug server for /debug/vars (metrics) and /debug/pprof (profiling); keep it on localhost |
| `VIGIL_KAFKA_BROKERS` | _(unset)_ | Planned | _(optional)_ Comma-separated brokers |
| `VIGIL_KAFKA_TOPIC` | `vigil.events` | Planned | _(optional)_ Topic for events |
| `VIGIL_KAFKA_GROUP` | `vigil-consumer` | Planned | _(optional)_ Consumer group ID |

---

## API

All responses are JSON. Successful POSTs return `{"status": "accepted"}`. Errors return `{"error": "..."}`. Request bodies are limited to 1 MiB, and unknown fields are rejected.

### `POST /v1/heartbeat`

```json
{ "camera_id": "cam-000123", "ts": "2026-11-26T10:00:00Z" }
```

`camera_id` is required (max 64 chars). `ts` is required and may be at most 1 minute in the future.

### `POST /v1/events`

```json
{
  "event_id": "evt-7f3a9c2e",
  "camera_id": "cam-000123",
  "type": "motion_detected",
  "ts": "2026-11-26T10:00:01Z",
  "meta": { "zone": "entrance" }
}
```

`event_id` is required (max 64 chars) and must be unique **per camera**: sending the same `camera_id` + `event_id` again is accepted, but stored only once. `type` must be one of `motion_detected`, `person_detected`, `tamper` or `offline`. `meta` can have at most 16 keys.

**Responses for both POST endpoints**

| Status | When | Body |
|---|---|---|
| `202 Accepted` | Job was queued (not yet stored) | `{"status":"accepted"}` |
| `400 Bad Request` | Malformed JSON, unknown field or failed validation | `{"error":"..."}` |
| `413 Request Entity Too Large` | Body over 1 MiB | `{"error":"request body must not exceed 1048576 bytes"}` |
| `429 Too Many Requests` | Queue full | `{"error":"server busy, retry later"}` with header `Retry-After: 1` |
| `503 Service Unavailable` | Events only: MongoDB unavailable and the fallback buffer nearly full; heartbeats are not affected | `{"error":"event storage unavailable, retry later"}` with header `Retry-After: 10` |

### `GET /v1/cameras/{id}`

```json
{ "camera_id": "cam-000123", "last_seen": "2026-11-26T10:00:00.123Z", "online": true }
```

`last_seen` is when Vigil last heard from the camera (server time, UTC). `online` is true if that was within `VIGIL_OFFLINE_AFTER`. Returns `404 {"error":"camera not found"}` for a camera Vigil has never heard from.

### `GET /v1/cameras?status=offline&limit=100`

```json
{
  "cameras": [
    { "camera_id": "cam-000007", "last_seen": "2026-11-26T09:58:12Z", "online": false }
  ],
  "count": 1,
  "total": 1
}
```

| Parameter | Values | Default |
|---|---|---|
| `status` | `online`, `offline`, or omitted for all | all |
| `limit` | `1` to `1000` | `100` |

Cameras are sorted by `camera_id`. `count` is the number returned and `total` is the number that matched before the limit. An invalid `status` or `limit` returns `400`. The list is empty (`[]`), never `null`.

### `GET /healthz`

Liveness. Always `200 {"status":"ok"}` while the server is serving HTTP, including after `/readyz` has switched to `503`.

### `GET /readyz`

Readiness.

| Status | Body | When |
|---|---|---|
| `200` | `{"status":"ready"}` | Normal operation |
| `503` | `{"status":"not ready","reason":"shutting down"}` | After SIGINT/SIGTERM |
| `503` | `{"status":"not ready","reason":"queue nearly full"}` | Queue is at least 90% full |

MongoDB is deliberately **not** part of readiness: if it were, a database outage would take every instance out of the load balancer at once, even though heartbeats and the camera API don't need MongoDB. See [decisions.md](docs/decisions.md).

---

## Design decisions and tradeoffs

Each implemented decision, with context, alternatives and tradeoffs, is written up in **[docs/decisions.md](docs/decisions.md)**. In short:

- **Bounded channel + `429`**, not an unbounded queue: overload shows up as rejected requests instead of growing memory.
- **`202`, not `201`**: a successful response means "queued", not "stored".
- **Fixed worker pool**, not a goroutine per request: concurrency stays predictable.
- **RWMutex around the closed check and the send** in `TrySubmit` and `Batcher.Add`, so nothing can send on a closed channel.
- **Sharded registry** (256 shards by FNV hash): about 4× the throughput of one lock at 8 cores, but slower on a 2-core VM ([benchmarks](docs/benchmarks.md)).
- **Server receive time**, not the camera's clock, decides last-seen and online status.
- **Offline status derived on read**, plus a background tracker that announces transitions.
- **Batched writes on size or time:** trading up to 200ms of delay for far fewer database calls.
- **Unordered inserts and duplicates-as-success:** retries are always safe, and one bad event can't block a batch.
- **Fail fast on MongoDB at startup, but keep it out of readiness.**
- **Shutdown in data-flow order:** HTTP → pool drain → final flush → MongoDB close.
- **Retry, circuit breaker and bounded buffer for MongoDB failures**, with failure detection fast enough to finish before the queue fills.

**Dependencies.** Only the standard library, plus the official MongoDB Go driver (`go.mongodb.org/mongo-driver/v2`).

---

## Reliability behavior

| Failure | Behavior | Status |
|---|---|---|
| Queue full | `429` + `Retry-After: 1` returned immediately | Implemented |
| MongoDB slow | Batcher blocks → workers wait → queue fills → `429`s (backpressure) | Implemented |
| Same event sent twice (retry, network glitch) | Stored once; the duplicate counts as success | Implemented |
| Worker panics | Recovered, logged with stack trace, counted; worker keeps running | Implemented |
| MongoDB unreachable at startup | Vigil exits after 5s with an error | Implemented |
| `SIGINT` / `SIGTERM` | Readiness off, stop accepting requests, drain queue, flush the last batch, close MongoDB (10s timeout each) | Implemented |
| MongoDB write fails briefly | Retried up to 3 times with exponential backoff + jitter; safe because duplicates count as stored | Implemented |
| MongoDB down | After 3 failed attempts in a row (2s each), the circuit breaker opens; batches go straight into a bounded buffer without calling MongoDB; every 10s one trial write tests it | Implemented |
| MongoDB back | Trial write succeeds, breaker closes, buffer drains one batch per write and per tick | Implemented |
| Outage longer than the buffer | Events are rejected with `503` and `Retry-After: 10` before the buffer fills, so clients keep them and resend; anything still dropped is counted in `dropped` | Implemented |
| Bad batch (MongoDB answers with an error) | Counted in `failed` and logged; not retried, not buffered, doesn't open the breaker | Implemented |
| Shutdown during an outage | Drains what it can in the time allowed; the rest is counted in `unsaved` | Implemented |

---

## Testing and measurement

```bash
go test ./...            # unit tests (no MongoDB needed)
go test -race ./...      # race detector (also runs in CI)
gofmt -l .               # must print nothing
go vet ./...
```

On Windows, run `.\check.ps1` before pushing; it runs the same checks as CI.

Integration tests talk to a real MongoDB. They are behind a build tag and skip themselves if `VIGIL_MONGO_URI` is unset. Each one uses its own temporary database and drops it afterwards:

```powershell
$env:VIGIL_MONGO_URI = "mongodb://localhost:27017"
go test -tags integration ./internal/store/ -v
Remove-Item Env:VIGIL_MONGO_URI
```

Registry benchmark (quoted for PowerShell; the quotes are harmless in bash):

```powershell
go test "-run=^$" "-bench=." -benchmem "-cpu=1,2,4,8" -count=3 ./internal/registry
```

_Planned_, once the pprof endpoint exists:

```bash
go tool pprof http://localhost:6060/debug/pprof/profile?seconds=30
go tool pprof http://localhost:6060/debug/pprof/heap
```

### Results

Only measured rows are filled in. Hardware, methodology and raw output are in [docs/benchmarks.md](docs/benchmarks.md). The load tests ran Vigil, MongoDB and the simulator on the same laptop, so the comparisons matter more than the absolute numbers.

| Metric | Result |
|---|---|
| Hardware | AMD Ryzen 7 5700U (8 cores, 16 threads), Windows; also a 2-vCPU Intel Xeon Linux VM |
| Registry `Touch`, 1 lock, 8 cores (laptop) | 144.2 ns/op, 6.9M ops/s |
| Registry `Touch`, 256 shards, 8 cores (laptop) | 35.7 ns/op, 28.0M ops/s (about 4×) |
| Registry `Touch`, 2 cores (2-vCPU VM) | 1 lock 96.2 ns/op vs 256 shards 126.7 ns/op (sharding slower) |
| Registry allocations | 0 B/op, 0 allocs/op |
| End to end, 3,000 cameras, 2 workers, 50-slot queue | ~4,500 requests/s, 0 rejections, p99 0.68 ms |
| Same, with batch size 1 instead of 500 | 52,654 rejections (65% of requests) |
| Events stored vs events accepted | Equal in every run (e.g. 29,876 of 29,876) |
| 29,370 same-ID retries after `429` rejections | Every event that got through was stored; no real duplicates, so the unique index wasn't exercised |
| Real duplicates (12 events resent after client timeouts, 1,024 connections) | Each stored once |
| MongoDB stopped for 30s under load (after the fix) | 12,000 of 12,000 events stored, 0 rejections, 0 lost |
| Same test, before the fix | 9,283 stored = everything accepted, but 16,381 rejections and 1,143 events lost by cameras |
| Max sustained ingest rate | At least ~21,000 requests/s with 0 rejections and p99 53 ms (2,000 cameras); 37,500 at 89% of target. Limited by the laptop's CPU, shared with the load generator, not by Vigil |
| CPU profile at ~21,000 req/s | Vigil's own code 0.5% of the CPU (~0.5 µs per request); the rest is network system calls, Go's scheduler and Windows kernel time (more than half, invisible to the profiler) |
| 16 vs 64 workers | 7.9% less CPU per request with 16, but within the 10% run-to-run noise; default kept at 64 |
| Memory at steady state | _TBD MB_ |

### Bottleneck log

Each problem found, what changed, and the before/after numbers.

| # | Bottleneck found | Fix | Before → After |
|---|---|---|---|
| 1 | Single registry lock: every `Touch` waited on one mutex, and adding cores made it slower (109 → 144 ns/op from 2 to 8 cores). | Split the registry into 256 shards by FNV hash, each with its own `RWMutex`. My first benchmark had a bug: every goroutine started at index 0, so all of them hit the same camera in the same shard at once. I fixed it with random start offsets (~30% faster sharded runs on the 2-core VM) before taking these numbers. | 8 cores, laptop: 144.2 → 35.7 ns/op (6.9M → 28.0M ops/s, about 4×). On the 2-core VM, sharding was slower (96.2 → 126.7 ns/op), so the shard count stays configurable. |
| 2 | One MongoDB write per event: the batcher fell behind, workers blocked, the queue filled, and Vigil rejected most requests, including heartbeats that never touch the database. | Batch events: one `InsertMany` per 500 events or 200ms. | Same load, 2 workers, 50-slot queue: 52,654 → 0 rejections; 3,131 → 0 events lost after retries. |
| 3 | Slow outage detection: in a chaos test (MongoDB stopped for 30s), each failed write waited the full 5s timeout and the breaker needed 5 failures, so detection took ~25s. The queue absorbs only ~8s at that load, so it filled and cameras got 429s. | Server selection timeout 2s and breaker threshold 3, so detection takes ~6s, inside what the queue can absorb. | Rejections 16,381 → 0; events lost by cameras 1,143 → 0; stored 9,283 of 10,426 → 12,000 of 12,000. |
| 4 | The load generator, not Vigil: at 1,000 cameras camsim used ~50% CPU and reached 70% of its target while Vigil was 11% busy with an empty queue; at 2,000 it crashed with Go's 10,000-thread limit. | camsim: `127.0.0.1` instead of `localhost` (no per-connection name lookup), a shared pool of 256 keep-alive connections, per-camera latency slices with no lock, a warm-up period, and run IDs. | 2,000 cameras: crashed → 20,967 req/s (99.8% of target), 0 errors, p99 53 ms. |

---

## Optional extension: Kafka between ingest and storage (Stage 5)

> _Planned. Implement only after Stages 1 to 4 are done and measured._

**Goal:** make ingest independent of database availability, and make the pipeline replayable.

```
 Camera simulator ──▶ Vigil (ingest) ──▶ Kafka topic ──▶ Consumer ──▶ MongoDB
                      202 Accepted        vigil.events    (group)      batched,
                                          key = cameraID               idempotent
```

**Design**

- Ingest workers publish events to a Kafka topic, using `cameraID` as the **message key**, so all events for one camera land in the same partition and stay ordered.
- A separate binary, `cmd/consumer`, reads the topic in a **consumer group** and performs the batched MongoDB writes. The Stage 3 retry and circuit breaker logic moves here and also wraps the producer.
- Heartbeats can stay on the in-memory path. Only events that must be durable go through Kafka.
- Local setup uses Docker Compose with Kafka in KRaft mode (no ZooKeeper). Client library: `segmentio/kafka-go`.

**Delivery semantics**

- The pipeline is **at-least-once**: offsets are committed only after a successful MongoDB write, so a crash can cause redelivery.
- Redelivery is already safe: the unique index on `(camera_id, event_id)` from Stage 2 makes a redelivered event a harmless duplicate.

**Things to measure and document**

- Producer throughput and latency impact on the ingest path
- Consumer lag under sustained load
- Behavior during a consumer restart and a partition rebalance
- Behavior when Kafka is unavailable (producer buffering, `429`s, or fallback)

**Tradeoffs**

- Extra moving part to operate and monitor
- Higher end-to-end latency (event is persisted slightly later)
- Ordering is guaranteed per camera only, not globally

---

## Optional extension: Docker and Kubernetes (Stage 6)

> _Planned. Implement only after the core is done. Scope is intentionally minimal._

**Goal:** run Vigil the way it would run in production, and verify that shutdown and health checks behave correctly.

**Included**

- A multi-stage `Dockerfile` producing a small, non-root image
- Kubernetes manifests in `deploy/k8s/`: `Deployment`, `Service`, `ConfigMap`
- Liveness probe → `/healthz`, readiness probe → `/readyz`
- Resource requests and limits, tuned from benchmark and pprof results rather than guessed
- `terminationGracePeriodSeconds` set longer than Vigil's drain timeout, so `SIGTERM` leads to a clean drain
- Local cluster using **kind** or **minikube**

**Verification to document**

- A rolling update during a simulator run that loses no accepted events
- Pod restart behavior and how long readiness takes to recover
- Behavior when the pod is CPU- or memory-limited

**Deliberately out of scope:** Helm, operators, service mesh, autoscaling, multi-cluster.

---

## How this would scale to 10M cameras

A single Vigil instance is not a 10M-camera system. Here is what I would change, and why:

- **Horizontal sharding.** Route each camera to a specific node by consistent hashing on `cameraID`, so a camera's state lives on one node.
- **Regional ingest nodes.** Terminate connections close to cameras and forward upstream, reducing latency and cross-region traffic.
- **Persistent connections.** Replace per-request HTTP with long-lived connections (gRPC streams, MQTT or similar) to cut connection overhead. At this scale, heartbeat cost is dominated by connection handling.
- **Durable queue between ingest and storage.** Put a message queue (e.g. Kafka or NATS JetStream) in front of the database so ingest nodes never depend on database availability. _(Stage 5 implements a small version of this.)_
- **Sharded or partitioned storage.** Shard MongoDB by `cameraID` and keep hot data (recent events) separate from cold.
- **Smarter heartbeats.** Randomize intervals (jitter) to avoid synchronized spikes, and compute offline status from last-seen timestamps rather than per-camera timers.
- **Observability.** Metrics, tracing and alerting tied to an SLO, since a 99.999% target allows roughly 5 minutes of downtime a year.

---

## Known limitations

Being upfront about these:

- **The fallback buffer is in memory.** A crash during a MongoDB outage loses the buffered events, and an outage long enough to fill the buffer (50,000 events by default) drops the oldest ones. Both are counted, never silent.
- **Recovery is noticed on the next trial write,** so Vigil keeps buffering for up to one cooldown (10s) after MongoDB comes back.
- **A hard crash loses in-memory work:** jobs in the queue and events in the current batch (up to 500 events or 200ms). A graceful shutdown flushes everything, unless a step hits its 10s timeout.
- **Heartbeats and events share one queue,** so a slow database also causes heartbeats to be rejected. Measured in the batch-size-1 load test.
- **`failed` can overcount:** if a batch mixes duplicates with a real error, the whole batch is counted as failed, although MongoDB stored the good events.
- **Changing `VIGIL_EVENT_TTL` after the first run** conflicts with the existing TTL index; Vigil doesn't migrate it.
- **Camera state is in memory only.** After a restart, every camera is unknown until it sends again.
- The 90% readiness threshold and the default pool and queue sizes have not been tuned against load.
- The registry's `List` and `Len` lock one shard at a time, so they don't return a single consistent snapshot.
- The load tests ran Vigil, MongoDB and the simulator on one laptop, so they show relative results, not production capacity.
- **The maximum ingest rate is a lower bound.** Above ~21,000 requests/s, Vigil and the load generator compete for the same CPU; the true maximum needs the load generator on another machine.
- **Profiles were taken on Windows,** where the profiler sees only user time and more than half of Vigil's CPU is in the kernel's network stack. A Linux profile would be a fairer basis for tuning.
- Single node only. No clustering or leader election. (Stage 6 runs it on Kubernetes, but state is still per-pod and not coordinated.)
- No authentication or TLS.
- Not tested against real camera hardware or real video traffic.

---

## Roadmap

- [x] Stage 1: ingest server, worker pool, graceful shutdown, simulator
  - [x] Panic recovery in workers (planned for Stage 3, built in Stage 1)
- [x] Stage 2: state and storage
  - [x] Sharded registry, benchmarked ([results](docs/benchmarks.md))
  - [x] Wire the registry into the workers
  - [x] Offline detection and the camera query API
  - [x] MongoDB: connection, indexes, batched idempotent writes
  - [x] Simulator retries with the same event ID; end-to-end load tests ([results](docs/benchmarks.md#end-to-end-with-mongodb-step-29))
- [ ] Stage 3: reliability
  - [x] Retry failed writes with backoff and jitter
  - [x] Circuit breaker and bounded fallback buffer
  - [x] Chaos test: MongoDB stopped under load ([results](docs/benchmarks.md#mongodb-outage-step-34))
  - [x] Metrics with `expvar`
- [ ] Stage 4: pprof, profiling and tuning, max throughput and memory measurements
- [ ] _(Optional)_ Stage 5: Kafka producer in ingest, separate consumer service, idempotent writes, lag measurements
- [ ] _(Optional)_ Stage 6: Dockerfile, Kubernetes manifests, probes, zero-loss rolling update test
- [ ] Stretch: Prometheus metrics, gRPC ingest, consistent-hash routing demo, separate queues for heartbeats and events

---

## License

MIT
