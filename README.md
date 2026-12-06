# Vigil

**A high-throughput camera heartbeat and event ingestion service, written in Go.**

Vigil is a small, focused backend that simulates the ingest layer of a Video Management System (VMS). Cameras send heartbeats and events (e.g. `motion_detected`). Vigil ingests them concurrently, tracks which cameras are online or offline, persists events to MongoDB in batches, and stays up when things go wrong.

> **Status:** 🚧 In progress. Benchmark numbers below are placeholders until I measure them. I will not publish figures I haven't reproduced.
>
> **Scope:** Stages 1 to 4 are the core project. Stages 5 (Kafka) and 6 (Docker/Kubernetes) are **optional extensions** that I will add only after the core is solid and measured. Sections marked _(optional)_ describe planned work, not finished work.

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

**Request flow**

1. A camera sends `POST /v1/heartbeat` or `POST /v1/events`.
2. The handler validates the payload and tries to push it onto a **bounded channel**. If the channel is full, it returns `429 Too Many Requests` right away.
3. A **worker pool** drains the channel and updates the camera's state in a **sharded in-memory registry**.
4. Events are handed to a **batch writer**, which flushes to MongoDB by size or time interval, whichever comes first.
5. A background **health tracker** marks cameras offline if no heartbeat arrives within the timeout.

---

## Features

| Area | What Vigil does |
|---|---|
| Concurrency | Worker pool, bounded channels, `context` cancellation, no goroutine leaks |
| Backpressure | Full queue → fast `429` instead of unbounded memory growth |
| Scaling | State sharded by hash of `cameraID`, so no single global mutex |
| Storage | Batched `InsertMany` writes, compound index on `(cameraID, timestamp)`, TTL index for old events |
| Reliability | Retry with exponential backoff and jitter, circuit breaker, in-memory fallback buffer, panic recovery in workers |
| Operability | Graceful shutdown that drains in-flight work, `/healthz`, `/readyz`, pprof endpoint |
| Proof | Benchmarks, `-race` tests, load-test tool |
| Decoupling _(optional, Stage 5)_ | Kafka between ingest and storage, partitioned by `cameraID`, idempotent consumer |
| Deployment _(optional, Stage 6)_ | Dockerfile, Kubernetes manifests with probes and graceful termination |

---

## Project structure

```
vigil/
├── cmd/
│   ├── vigil/          # server entrypoint (ingest)
│   ├── camsim/         # camera simulator / load generator
│   └── consumer/       # Kafka consumer → MongoDB writer (optional, Stage 5)
├── internal/
│   ├── api/            # HTTP handlers, validation, routing
│   ├── ingest/         # bounded queue + worker pool
│   ├── registry/       # sharded camera state + health tracker
│   ├── store/          # MongoDB batch writer, retry, circuit breaker
│   ├── queue/          # Kafka producer/consumer wrappers (optional, Stage 5)
│   ├── config/         # env-based configuration
│   └── model/          # Heartbeat, Event, CameraState types
├── deploy/
│   └── k8s/            # Deployment, Service, ConfigMap (optional, Stage 6)
├── docs/
│   └── benchmarks.md   # raw results and methodology
├── Dockerfile          # multi-stage build (optional, Stage 6)
├── docker-compose.yml  # MongoDB + Kafka (KRaft) for local dev (optional, Stage 5)
├── go.mod
└── README.md
```

---

## Getting started

### Prerequisites

- Go 1.22+
- MongoDB 6+ (local or Docker)

```bash
docker run -d --name vigil-mongo -p 27017:27017 mongo:7
```

### Run the server

```bash
go run ./cmd/vigil
```

### Run the camera simulator

```bash
# 1,000 cameras, one heartbeat every 5s
go run ./cmd/camsim -cameras 1000 -interval 5s -target http://localhost:8080
```

### Configuration

All settings are environment variables.

| Variable | Default | Description |
|---|---|---|
| `VIGIL_ADDR` | `:8080` | HTTP listen address |
| `VIGIL_WORKERS` | `64` | Worker pool size |
| `VIGIL_QUEUE_SIZE` | `10000` | Bounded queue capacity |
| `VIGIL_SHARDS` | `256` | Number of registry shards |
| `VIGIL_OFFLINE_AFTER` | `30s` | Mark camera offline after this much silence |
| `VIGIL_BATCH_SIZE` | `500` | Max events per MongoDB write |
| `VIGIL_BATCH_INTERVAL` | `200ms` | Max wait before flushing a partial batch |
| `VIGIL_MONGO_URI` | `mongodb://localhost:27017` | MongoDB connection string |
| `VIGIL_EVENT_TTL` | `168h` | Event retention (TTL index) |
| `VIGIL_PPROF_ADDR` | `localhost:6060` | pprof listen address |
| `VIGIL_KAFKA_BROKERS` | _(unset)_ | _(optional)_ Comma-separated brokers. If unset, Vigil writes to MongoDB directly |
| `VIGIL_KAFKA_TOPIC` | `vigil.events` | _(optional)_ Topic for events |
| `VIGIL_KAFKA_GROUP` | `vigil-consumer` | _(optional)_ Consumer group ID |

---

## API

### `POST /v1/heartbeat`

```json
{ "camera_id": "cam-000123", "ts": "2026-11-26T10:00:00Z" }
```

Responses: `202 Accepted`, `400 Bad Request`, `429 Too Many Requests`.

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

Responses: `202 Accepted`, `400 Bad Request`, `429 Too Many Requests`.

### `GET /v1/cameras/{id}`

Returns the last-seen time and online/offline status of one camera.

### `GET /v1/cameras?status=offline`

Lists cameras by status.

### `GET /healthz` and `GET /readyz`

- `/healthz`: process is alive.
- `/readyz`: ready to accept traffic (queue not saturated, shutdown not in progress).

---

## Design decisions and tradeoffs

**Bounded channel over unbounded queue.** An unbounded queue hides overload until the process runs out of memory. A bounded one makes overload visible and lets clients back off. Tradeoff: some requests are rejected under load, so cameras need retry logic.

**Sharded registry over `sync.Map` or one mutex.** Hashing `cameraID` to one of N shards, each with its own lock, reduces contention while keeping the code simple and easy to reason about. Tradeoff: more moving parts, and the shard count needs tuning against the benchmark.

**Batched writes.** One write per event would make MongoDB the bottleneck. Batching by size or time trades a small amount of latency for much higher throughput. Tradeoff: events in an unflushed batch can be lost on a hard crash. Graceful shutdown flushes them, but `kill -9` does not.

**202 Accepted, not 201.** Ingest is asynchronous. A `202` means "queued", not "persisted".

**Standard library first.** HTTP routing and concurrency use the standard library. The only external dependency is the MongoDB driver.

---

## Reliability behavior

| Failure | Behavior |
|---|---|
| Queue full | `429` returned immediately |
| MongoDB write fails | Retry with exponential backoff + jitter |
| MongoDB down for a while | Circuit breaker opens; events go to a bounded in-memory buffer; oldest dropped if full, and a counter records the drops |
| Worker panics | Recovered, logged, worker keeps running |
| `SIGINT` / `SIGTERM` | Stop accepting requests, drain queue, flush batches, then exit (with a timeout) |

---

## Testing and measurement

```bash
go test ./...            # unit tests
go test -race ./...      # race detector
go test -bench=. -benchmem ./internal/...
```

Profiling while under load:

```bash
go tool pprof http://localhost:6060/debug/pprof/profile?seconds=30
go tool pprof http://localhost:6060/debug/pprof/heap
```

### Results

> Fill these in with real measurements. Record hardware, Go version, and test settings so they can be reproduced.

| Metric | Result |
|---|---|
| Hardware | _e.g. 8-core laptop, 16 GB RAM_ |
| Simulated cameras | _TBD_ |
| Sustained ingest rate | _TBD events/sec_ |
| p50 / p99 latency | _TBD ms_ |
| Memory at steady state | _TBD MB_ |
| Race detector | _TBD (pass/fail)_ |

### Bottleneck log

Document each problem found with pprof, what changed, and the before/after numbers. This section is the most valuable part of the project.

| # | Bottleneck found | Fix | Before → After |
|---|---|---|---|
| 1 | _TBD_ | _TBD_ | _TBD_ |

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

- Registry state is in memory and lost on restart. It is rebuilt as heartbeats arrive.
- Single node only. No clustering or leader election. (Stage 6 runs it on Kubernetes, but state is still per-pod and not coordinated.)
- No authentication or TLS.
- At-most-once delivery for events in some failure modes (see batching tradeoff).
- Not tested against real camera hardware or real video traffic.

---

## Roadmap

- [ ] Stage 1: ingest server, worker pool, graceful shutdown, simulator
- [ ] Stage 2: sharded registry, batched MongoDB writes, offline detection
- [ ] Stage 3: retries, circuit breaker, fallback buffer, panic recovery
- [ ] Stage 4: benchmarks, race tests, pprof tuning, published results
- [ ] _(Optional)_ Stage 5: Kafka producer in ingest, separate consumer service, idempotent writes, lag measurements
- [ ] _(Optional)_ Stage 6: Dockerfile, Kubernetes manifests, probes, zero-loss rolling update test
- [ ] Stretch: Prometheus metrics, gRPC ingest, consistent-hash routing demo

---

## License

MIT