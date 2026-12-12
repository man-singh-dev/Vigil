# Vigil

[![CI](https://github.com/man-singh-dev/Vigil/actions/workflows/ci.yml/badge.svg)](https://github.com/man-singh-dev/Vigil/actions/workflows/ci.yml)

**A high-throughput camera heartbeat and event ingestion service, written in Go.**

Vigil is a small, focused backend that simulates the ingest layer of a Video Management System (VMS). Cameras send heartbeats and events (e.g. `motion_detected`). Vigil ingests them concurrently, pushes back with `429` when it is overloaded, and records each camera's last-seen time in a sharded in-memory registry. Offline detection and batched MongoDB persistence are in progress.

> **Status:** Stage 1 (ingest server, worker pool, graceful shutdown, simulator) is complete. Stage 2 is in progress: the sharded registry is built, benchmarked and wired into the server. MongoDB, offline detection and the Stage 3 reliability work are not started. Every number in this README comes from [docs/benchmarks.md](docs/benchmarks.md). Anything not measured yet is marked TBD.
>
> **Scope:** Stages 1 to 4 are the core project. Stages 5 (Kafka) and 6 (Docker/Kubernetes) are **optional extensions** that I will add only after the core is solid and measured. Sections marked _(optional)_ describe planned work, not finished work.

---

## Highlights

- **Ingest with backpressure.** `POST /v1/heartbeat` and `POST /v1/events` validate the body, push a job onto a bounded channel, and return `202`. When the channel is full, they return `429` with `Retry-After: 1` right away.
- **Fixed worker pool with panic recovery.** A fixed number of workers drain the queue. A panicking job is recovered, logged with its stack trace and counted, and the worker keeps running.
- **Graceful shutdown.** On SIGINT/SIGTERM, `/readyz` switches to `503`, the HTTP server finishes in-flight requests, and then the queue is drained. Each phase has a 10s timeout.
- **Sharded registry, measured.** With 256 shards, each with its own lock, `Touch` ran at **28.0M ops/s vs 6.9M ops/s** for a single lock at 8 cores on an 8-core laptop (about 4×). On a 2-core VM, sharding was **slower** than one lock. [Details](docs/benchmarks.md). Workers update it for every heartbeat and event, using the server's receive time.
- **Camera simulator.** `camsim` runs one goroutine per camera, respects `Retry-After`, and reports p50/p90/p99/max latency. End-to-end load numbers are not measured yet.
- **Checked in CI.** `gofmt`, `go vet` and `go test -race` run on every push and pull request.

---

## Why this project exists

I built Vigil to practice the problems that matter when a system has to watch millions of devices:

- Handling a large number of concurrent connections with goroutines, without leaking them
- Applying **backpressure** instead of crashing under overload
- Avoiding global locks by **sharding** state
- Surviving a failing database with **retries, circuit breaking and buffering**
- Proving performance with **benchmarks, the race detector and pprof**, not guesses

It is deliberately small. No Kubernetes, Kafka, auth or UI. The goal is strong fundamentals and honest measurement.

---

## Architecture

```
 ┌─────────────┐   HTTP    ┌───────────────────────────────────────────────┐
 │  Camera     │ ───────▶  │                  Vigil server                 │
 │  simulator  │           │                                               │
 │ (N goroutines)          │  ┌─────────┐   bounded    ┌───────────────┐   │
 └─────────────┘           │  │ Ingest  │   channel    │ Worker pool   │   │
                           │  │ handler │ ───────────▶ │ (M goroutines)│   │
                           │  └─────────┘  (429 when   └───────┬───────┘   │
                           │       │         full)             │           │
                           │       │                           ▼           │
                           │       │                 ┌──────────────────┐  │
                           │       │                 │ Sharded registry │  │
                           │       ▼                 │ (cameraID hash)  │  │
                           │  /healthz /readyz       └────────┬─────────┘  │
                           │                                  │ events     │
                           │                                  ▼            │
                           │                        ┌──────────────────┐   │
                           │                        │  Batch writer    │   │
                           │                        │ retry + breaker  │   │
                           │                        └────────┬─────────┘   │
                           └─────────────────────────────────┼─────────────┘
                                                             ▼
                                                        ┌─────────┐
                                                        │ MongoDB │
                                                        └─────────┘
```

**What runs today:** the simulator, the handlers, the bounded channel, the worker pool and the health endpoints. Workers update the sharded registry (`internal/registry`) for every heartbeat and event. Heartbeats are no longer logged; events are still logged. The batch writer, MongoDB and the offline tracker are planned.

**Request flow**

1. A camera sends `POST /v1/heartbeat` or `POST /v1/events`.
2. The handler validates the payload and tries to push it onto a **bounded channel**. If the channel is full, it returns `429 Too Many Requests` right away.
3. A **worker pool** drains the channel. Each worker updates the camera's last-seen time in the **sharded in-memory registry**.
4. _Planned:_ events are handed to a **batch writer**, which flushes to MongoDB by size or time interval, whichever comes first.
5. _Planned:_ a background **health tracker** marks cameras offline if no heartbeat arrives within the timeout.

---

## Features

| Area | Feature | Status |
|---|---|---|
| Concurrency | Fixed-size worker pool reading from one channel | Implemented |
| Concurrency | `context` cancellation (signal context, timeouts on shutdown and drain) | Implemented |
| Backpressure | Bounded queue; `429` + `Retry-After: 1` when full | Implemented |
| Operability | Graceful shutdown: readiness off, HTTP shutdown, then queue drain | Implemented |
| Reliability | Panic recovery in workers (logged, counted, worker keeps running) | Implemented |
| Operability | `/healthz` (liveness) and `/readyz` (shutdown flag, queue ≥ 90% full) | Implemented |
| Scaling | Sharded in-memory registry (FNV hash of `cameraID`) | Implemented |
| Proof | Camera simulator with p50/p90/p99/max latency | Implemented |
| Storage | Batched MongoDB `InsertMany` writes, compound index on `(cameraID, timestamp)`, TTL index | Planned |
| Registry | Offline detection | Planned |
| Reliability | Retry with exponential backoff and jitter | Planned |
| Reliability | Circuit breaker | Planned |
| Reliability | Bounded in-memory fallback buffer | Planned |
| Operability | pprof endpoint | Planned |
| API | Camera query endpoints (`GET /v1/cameras...`) | Planned |
| Decoupling _(optional, Stage 5)_ | Kafka between ingest and storage, partitioned by `cameraID`, idempotent consumer | Planned |
| Deployment _(optional, Stage 6)_ | Dockerfile, Kubernetes manifests with probes and graceful termination | Planned |

---

## Project structure

```
vigil/
├── .github/workflows/
│   └── ci.yml          # gofmt, go vet, go test -race
├── cmd/
│   ├── vigil/          # server entrypoint (ingest)
│   ├── camsim/         # camera simulator / load generator
│   └── consumer/       # (planned, optional Stage 5) Kafka consumer → MongoDB writer
├── internal/
│   ├── api/            # HTTP handlers, validation, routing, health endpoints
│   ├── ingest/         # bounded queue + worker pool
│   ├── registry/       # sharded camera state (health tracker planned)
│   ├── config/         # env-based configuration
│   ├── model/          # Heartbeat and Event types, validation
│   ├── store/          # (planned) MongoDB batch writer, retry, circuit breaker
│   └── queue/          # (planned, optional Stage 5) Kafka producer/consumer wrappers
├── deploy/
│   └── k8s/            # (planned, optional Stage 6) Deployment, Service, ConfigMap
├── docs/
│   ├── benchmarks.md   # raw results and methodology
│   └── decisions.md    # design decisions already implemented
├── Dockerfile          # (planned, optional Stage 6)
├── docker-compose.yml  # (planned, optional Stage 5) MongoDB + Kafka for local dev
├── go.mod
└── README.md
```

---

## Getting started

### Prerequisites

- Go 1.22+ (from `go.mod`)
- MongoDB is **not needed yet**. Nothing in the code connects to it.

### Run the server

```bash
go run ./cmd/vigil
```

The server logs JSON to stdout, including one line per processed event.

### Run the camera simulator

```bash
# 1,000 cameras, one heartbeat every 5s, for 60s
go run ./cmd/camsim -cameras 1000 -interval 5s -duration 60s -target http://localhost:8080
```

| Flag | Default | Description |
|---|---|---|
| `-cameras` | `100` | Number of simulated cameras (one goroutine each) |
| `-interval` | `5s` | Time between heartbeats per camera |
| `-target` | `http://localhost:8080` | Vigil base URL |
| `-duration` | `30s` | How long to run (Ctrl+C also stops it) |
| `-event-rate` | `0.05` | Chance that a tick also sends a `motion_detected` event (0 to 1) |

Each camera starts at a random offset within one interval. After a `429`, it waits for the `Retry-After` delay before its next tick. When the run ends, camsim prints one summary line:

```
INFO simulation finished took=... requests=... req_per_sec=... accepted=... rejected=... other=... net_errors=... p50=... p90=... p99=... max=...
```

- `accepted`: `202` responses. `rejected`: `429` responses. `other`: any other status. `net_errors`: requests with no response.
- Latency percentiles cover every request that got a response.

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

### Configuration

All settings are environment variables. Invalid values (non-positive numbers, bad durations) stop the server at startup. Some variables are already parsed but not used by anything yet.

| Variable | Default | Used today | Description |
|---|---|---|---|
| `VIGIL_ADDR` | `:8080` | Yes | HTTP listen address |
| `VIGIL_WORKERS` | `64` | Yes | Worker pool size |
| `VIGIL_QUEUE_SIZE` | `10000` | Yes | Bounded queue capacity |
| `VIGIL_SHARDS` | `256` | Yes | Number of registry shards |
| `VIGIL_OFFLINE_AFTER` | `30s` | Parsed, not used | Mark camera offline after this much silence |
| `VIGIL_BATCH_SIZE` | `500` | Parsed, not used | Max events per MongoDB write |
| `VIGIL_BATCH_INTERVAL` | `200ms` | Parsed, not used | Max wait before flushing a partial batch |
| `VIGIL_MONGO_URI` | `mongodb://localhost:27017` | Parsed, not used | MongoDB connection string |
| `VIGIL_EVENT_TTL` | `168h` | Parsed, not used | Event retention (TTL index) |
| `VIGIL_PPROF_ADDR` | `localhost:6060` | Parsed, not used | pprof listen address |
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

`event_id` is required (max 64 chars). `type` must be one of `motion_detected`, `person_detected`, `tamper` or `offline`. `meta` can have at most 16 keys.

**Responses for both POST endpoints**

| Status | When | Body |
|---|---|---|
| `202 Accepted` | Job was queued (not yet stored) | `{"status":"accepted"}` |
| `400 Bad Request` | Malformed JSON, unknown field or failed validation | `{"error":"..."}` |
| `413 Request Entity Too Large` | Body over 1 MiB | `{"error":"request body must not exceed 1048576 bytes"}` |
| `429 Too Many Requests` | Queue full | `{"error":"server busy, retry later"}` with header `Retry-After: 1` |

### `GET /healthz`

Liveness. Always `200 {"status":"ok"}` while the server is serving HTTP, including after `/readyz` has switched to `503`.

### `GET /readyz`

Readiness.

| Status | Body | When |
|---|---|---|
| `200` | `{"status":"ready"}` | Normal operation |
| `503` | `{"status":"not ready","reason":"shutting down"}` | After SIGINT/SIGTERM |
| `503` | `{"status":"not ready","reason":"queue nearly full"}` | Queue is at least 90% full |

### `GET /v1/cameras/{id}` _(planned)_

Will return the last-seen time and online/offline status of one camera.

### `GET /v1/cameras?status=offline` _(planned)_

Will list cameras by status.

---

## Design decisions and tradeoffs

Each implemented decision, with context, alternatives and tradeoffs, is written up in **[docs/decisions.md](docs/decisions.md)**. In short:

- **Bounded channel + `429`**, not an unbounded queue: overload shows up as rejected requests instead of growing memory.
- **`202`, not `201`**: a successful response means "queued", not "stored".
- **Fixed worker pool**, not a goroutine per request: concurrency stays predictable.
- **RWMutex around the closed check and the send** in `TrySubmit`, so a submit can never send on a closed channel.
- **Shutdown order:** readiness off, then HTTP shutdown, then queue drain. Workers use `context.Background()`, so a signal doesn't stop them before the drain.
- **Sharded registry** (256 shards by FNV hash): about 4× the throughput of one lock at 8 cores, but slower on a 2-core VM ([benchmarks](docs/benchmarks.md)).
- _Planned:_ **batched MongoDB writes**, trading a little latency for throughput, at the risk of losing an unflushed batch on a hard crash.

**Standard library only, for now.** There are currently no external dependencies: HTTP routing, logging and concurrency all use the standard library. The MongoDB driver will be the first dependency.

---

## Reliability behavior

| Failure | Behavior | Status |
|---|---|---|
| Queue full | `429` + `Retry-After: 1` returned immediately | Implemented |
| Worker panics | Recovered, logged with stack trace, counted; worker keeps running | Implemented |
| `SIGINT` / `SIGTERM` | Readiness off, stop accepting requests, drain queue (10s timeout each), then exit | Implemented |
| `SIGINT` / `SIGTERM` | Flush pending MongoDB batches | Planned |
| MongoDB write fails | Retry with exponential backoff + jitter | Planned |
| MongoDB down for a while | Circuit breaker opens; events go to a bounded in-memory buffer; oldest dropped if full, and a counter records the drops | Planned |

---

## Testing and measurement

```bash
go test ./...            # unit tests
go test -race ./...      # race detector (also runs in CI)
gofmt -l .               # must print nothing
go vet ./...
```

On Windows, run `.\check.ps1` before pushing; it runs the same checks as CI.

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

Only measured rows are filled in. Hardware, Go version, methodology and raw output are in [docs/benchmarks.md](docs/benchmarks.md).

| Metric | Result |
|---|---|
| Hardware | AMD Ryzen 7 5700U (8 cores, 16 threads), Windows; also a 2-vCPU Intel Xeon Linux VM |
| Registry `Touch`, 1 lock, 8 cores (laptop) | 144.2 ns/op, 6.9M ops/s |
| Registry `Touch`, 256 shards, 8 cores (laptop) | 35.7 ns/op, 28.0M ops/s (about 4×) |
| Registry `Touch`, 2 cores (2-vCPU VM) | 1 lock 96.2 ns/op vs 256 shards 126.7 ns/op (sharding slower) |
| Registry allocations | 0 B/op, 0 allocs/op |
| Simulated cameras | _TBD_ |
| Sustained ingest rate | _TBD events/sec_ |
| p50 / p99 latency | _TBD ms_ |
| Memory at steady state | _TBD MB_ |

### Bottleneck log

Each problem found, what changed, and the before/after numbers.

| # | Bottleneck found | Fix | Before → After |
|---|---|---|---|
| 1 | Single registry lock: every `Touch` waited on one mutex, and adding cores made it slower (109 → 144 ns/op from 2 to 8 cores). | Split the registry into 256 shards by FNV hash, each with its own `RWMutex`. My first benchmark had a bug: every goroutine started at index 0, so all of them hit the same camera in the same shard at once. I fixed it with random start offsets (~30% faster sharded runs on the 2-core VM) before taking these numbers. | 8 cores, laptop: 144.2 → 35.7 ns/op (6.9M → 28.0M ops/s, about 4×). On the 2-core VM, sharding was slower (96.2 → 126.7 ns/op), so the shard count stays configurable. |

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
- To make redelivery safe, every event carries a unique `event_id` and MongoDB has a unique index on it. Duplicate inserts are ignored.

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

- Nothing is persisted yet. Accepted jobs live only in the in-memory queue. They are lost on a crash, or if the 10s drain times out.
- Workers record last-seen times in the registry, but nothing marks a camera offline yet.
- Logging every event at INFO level will probably be a bottleneck under heavy load. Not measured yet.
- The 90% readiness threshold and the default pool and queue sizes have not been tuned against load.
- The registry's `List` and `Len` lock one shard at a time, so they don't return a single consistent snapshot.
- Single node only. No clustering or leader election. (Stage 6 runs it on Kubernetes, but state is still per-pod and not coordinated.)
- No authentication or TLS.
- Not tested against real camera hardware or real video traffic.

---

## Roadmap

- [x] Stage 1: ingest server, worker pool, graceful shutdown, simulator
  - [x] Panic recovery in workers (planned for Stage 3, built in Stage 1)
- [ ] Stage 2 (in progress)
  - [x] Sharded registry, benchmarked ([results](docs/benchmarks.md))
  - [x] Wire the registry into the workers
  - [ ] Batched MongoDB writes
  - [ ] Offline detection
- [ ] Stage 3: retries, circuit breaker, fallback buffer
- [ ] Stage 4: benchmarks, race tests, pprof tuning, published results
- [ ] _(Optional)_ Stage 5: Kafka producer in ingest, separate consumer service, idempotent writes, lag measurements
- [ ] _(Optional)_ Stage 6: Dockerfile, Kubernetes manifests, probes, zero-loss rolling update test
- [ ] Stretch: Prometheus metrics, gRPC ingest, consistent-hash routing demo

---

## License

MIT
