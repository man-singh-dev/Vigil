# Vigil: Design decisions

Decisions that are already implemented in the code. Each entry names the file where it lives. Planned work is not listed here.

---

## Bounded channel and 429 instead of an unbounded queue

**Context:** cameras can send faster than workers can process, and the server must not run out of memory.
**Decision:** jobs go into a buffered channel of `VIGIL_QUEUE_SIZE` (default 10000). `TrySubmit` uses a non-blocking send; when the channel is full the handler returns `429` with `Retry-After: 1` (`internal/ingest/pool.go`, `internal/api/handler.go`).
**Alternatives considered:** an unbounded slice or list as a queue; blocking the handler until there is room.
**Tradeoff:** under overload some requests are rejected, so clients have to retry. In return, memory use is bounded and the overload is visible.

## 202 Accepted, not 201 Created

**Context:** a successful POST only means the job was queued. Nothing is stored when the response is sent.
**Decision:** `/v1/heartbeat` and `/v1/events` return `202` with `{"status": "accepted"}`.
**Alternatives considered:** `201 Created` or `200 OK`.
**Tradeoff:** a `202` promises less. A job can still be lost after the response is sent, for example if the drain times out or the process is killed.

## Worker pool instead of a goroutine per request

**Context:** processing work in the request goroutine, or starting a new goroutine for each job, makes concurrency grow with traffic.
**Decision:** `NewPool` starts a fixed number of workers (`VIGIL_WORKERS`, default 64) that read from the shared channel.
**Alternatives considered:** processing inside the handler; `go process(job)` for every request.
**Tradeoff:** throughput is capped by the worker count, which has to be tuned. In return, concurrency and memory are predictable and the queue absorbs bursts.

## RWMutex around TrySubmit's closed check and send

**Context:** `Shutdown` closes the jobs channel. Sending on a closed channel panics, so a check of `closed` followed by a send is a race if the two can be separated.
**Decision:** `TrySubmit` holds `mu.RLock` across both the `closed` check and the non-blocking send. `Shutdown` takes `mu.Lock` to set `closed` and close the channel.
**Alternatives considered:** an `atomic.Bool` for `closed` alone (leaves a gap between the check and the send); recovering from the send panic.
**Tradeoff:** a lock on the submit path. Many submitters can hold the read lock at once, and the send never blocks, so `Shutdown` waits only briefly.

## Pool started with context.Background() and drained after HTTP shutdown

**Context:** the signal context is cancelled on SIGINT/SIGTERM. If workers used it, they would quit while jobs were still in the queue.
**Decision:** `pool.Start(context.Background())`. On a signal, `main` marks the server not ready, calls `srv.Shutdown` (10s timeout), and only then calls `pool.Shutdown` with a fresh 10s `drainTimeout` context (`cmd/vigil/main.go`).
**Alternatives considered:** passing the signal context to the workers; draining the pool before the HTTP server stops.
**Tradeoff:** shutdown can take up to about 20s. If the drain times out, the remaining jobs are dropped and `run` returns an error.

## Liveness vs readiness

**Context:** an orchestrator needs to tell "restart me" apart from "send me no traffic for now".
**Decision:** `/healthz` always returns `200 {"status":"ok"}`. `/readyz` returns `503` when the shutdown flag (`atomic.Bool`, set by `SetNotReady`) is set, or when the queue is at least 90% full (`readyMaxQueuePct`). Otherwise it returns `200` (`internal/api/handler.go`).
**Alternatives considered:** one endpoint for both; making readiness depend on the queue only.
**Tradeoff:** the 90% threshold is a fixed constant and has not been tuned against load.

## Registry stores values and never moves LastSeen backwards

**Context:** heartbeats from one camera can arrive out of order, and callers must not be able to change registry state without the lock.
**Decision:** shards hold `map[string]CameraState` values, and `Get`/`List` return copies. `Touch` ignores a timestamp older than the stored `LastSeen` (`internal/registry/registry.go`).
**Alternatives considered:** storing `*CameraState` pointers; last write wins.
**Tradeoff:** every update copies the struct, which is cheap at this size. A late heartbeat is silently ignored.

## Registry sharded by FNV hash

**Context:** with one map behind one lock, every `Touch` waits on the same mutex.
**Decision:** `New(shards)` creates N shards, each a map with its own `sync.RWMutex`. A camera goes to shard `fnv32a(id) % N`. `VIGIL_SHARDS` defaults to 256.
**Alternatives considered:** one mutex; `sync.Map`; 16 shards.
**Result:** on an 8-core laptop, 256 shards gave about 4× the throughput of one lock at 8 cores (28.0 vs 6.9 million `Touch`/s). On a 2-core VM, sharding was slower than one lock. See [benchmarks.md](benchmarks.md).
**Tradeoff:** `List` and `Len` must lock every shard in turn, so they don't return a single consistent snapshot.

## LastSeen uses server receive time, not the camera's ts

**Context:** heartbeats and events carry a `ts` set by the camera, and camera clocks can be wrong or skewed.
**Decision:** the handler stamps each job with `ReceivedAt` from its injected clock, and workers call `registry.Touch` with `ReceivedAt` for every heartbeat and event (`cmd/vigil/processor.go`). `TestRegistryProcessor` checks that `LastSeen` equals `ReceivedAt` even when the camera's `ts` is an hour earlier.
**Alternatives considered:** using the camera's `ts` as `LastSeen`.
**Tradeoff:** `LastSeen` means "when Vigil last heard from the camera", not "when the camera says it sent", and it includes queueing delay. In return, a camera with a bad clock can't look online or offline by mistake.
