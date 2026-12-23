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

## Offline detection: derived on read, announced by a background tracker

**Context:** a camera is offline when Vigil hasn't heard from it for `VIGIL_OFFLINE_AFTER` (default 30s). Queries need an accurate answer, and operators need to see the moment a camera goes offline or comes back.
**Decision:** both. `Get` and `List` compute `Online` from `now − LastSeen <= offlineAfter` on every read, so the API is always exact. Separately, `RunOfflineTracker` checks every `offlineAfter/3` and logs `camera offline` once per transition, using a private `markedOffline` flag. `Touch` returns `backOnline`, and the processor logs `camera back online` (`internal/registry/registry.go`, `internal/registry/tracker.go`).
**Alternatives considered:** derive on read only (exact, but nothing announces transitions); tracker only (announces, but the API could be up to one tick stale); a timer per camera (millions of timers).
**Tradeoff:** the log line can be up to `offlineAfter/3` late, while the API is never stale. The tracker locks each shard in turn, so it competes briefly with `Touch`.

## MongoDB required at startup, but not part of readiness

**Context:** without MongoDB, events can't be stored.
**Decision:** `store.Connect` pings MongoDB with a 5s timeout at startup, and Vigil exits if it fails ("fail fast"). After startup, `/readyz` does **not** check MongoDB (`cmd/vigil/main.go`, `internal/store/mongo.go`).
**Alternatives considered:** start anyway and connect later; make `/readyz` fail when MongoDB is unreachable.
**Tradeoff:** if MongoDB fails at runtime, every Vigil instance would go unready at once and the load balancer would have nowhere to send traffic, turning a storage problem into a full outage. Heartbeats and the registry don't need MongoDB, so Vigil stays ready, and storage failures are handled inside Vigil (counted today; retried in Stage 3).

## Events stored with three indexes

**Context:** events must be queryable per camera, stored once even if sent twice, and deleted after a retention period.
**Decision:** `EnsureIndexes` creates `camera_ts` `{camera_id: 1, ts: -1}`, a unique `camera_event_unique` `{camera_id: 1, event_id: 1}`, and a TTL index `received_at_ttl` on `received_at` (`VIGIL_EVENT_TTL`, default 7 days) (`internal/store/indexes.go`). The stored shape is a separate `eventDoc`, not the API's `model.Event` (`internal/store/event.go`).
**Alternatives considered:** unique on `event_id` alone (wrong: two cameras can produce the same ID); TTL on the camera's `ts` (a bad camera clock could keep data forever or delete it at once).
**Tradeoff:** every insert also updates three indexes. Changing the TTL later conflicts with the existing index and needs `collMod` or a drop; `EnsureIndexes` doesn't handle that.

## Batched writes: flush on size or time

**Context:** one database write per event pays a network round trip for every event.
**Decision:** the `Batcher` collects events and writes them with one `InsertMany` when it holds `VIGIL_BATCH_SIZE` events (500) or every `VIGIL_BATCH_INTERVAL` (200ms), whichever comes first. Each flush has its own 5s timeout (`internal/store/batcher.go`).
**Alternatives considered:** one write per event; size only (a lone event could wait forever); time only (unbounded batches under load).
**Result:** with a 2-worker, 50-slot Vigil under ~4,500 requests/s, batch size 500 gave zero rejections and batch size 1 gave 52,654. See [benchmarks.md](benchmarks.md).
**Tradeoff:** an event can wait up to 200ms before it's written, and a hard crash (not a graceful shutdown) loses the events in the current batch.

## Unordered inserts, and duplicates count as stored

**Context:** cameras and clients retry, so the same event can arrive more than once.
**Decision:** `InsertEvents` uses `InsertMany` with `ordered: false`, so one bad document doesn't stop the rest of the batch. If **every** error is a duplicate key (code 11000) and there is no write concern error, it returns no error, because the event is already stored, and reports how many were inserted and how many were duplicates (`internal/store/mongo.go`).
**Alternatives considered:** ordered inserts (one duplicate blocks every event after it); deduplicating in memory (lost on restart and doesn't work across instances).
**Result:** 12 events resent after client timeouts, which Vigil had already accepted, were each stored once ([Step 4.2](benchmarks.md#maximum-sustained-ingest-rate-step-42)). The 29,370 retries in [Step 2.9](benchmarks.md#end-to-end-with-mongodb-step-29) followed `429` rejections, so they show that retries lose nothing but don't exercise the unique index.
**Tradeoff:** if a batch has duplicates **and** a real error, the whole batch is counted as failed, so `Failed()` can overcount.

## A blocking Add as backpressure, and the shutdown order

**Context:** if MongoDB slows down, events must not pile up in memory without limit.
**Decision:** `Batcher.Add` blocks while its buffer is full. Workers then wait, the queue fills, and `TrySubmit` returns 429. Like `TrySubmit`, `Add` holds a read lock around the closed check and the send, so it never sends on a closed channel. Shutdown stops each producer before its consumer: readiness off → HTTP shutdown → pool drain → `Batcher.Close` (final flush, 10s) → MongoDB close (`cmd/vigil/main.go`).
**Alternatives considered:** dropping events when the buffer is full; an unbounded buffer.
**Tradeoff:** a slow database also delays heartbeats, because they share the queue. In the batch-size-1 test, heartbeats were rejected too.

## Retrying failed writes

**Context:** most MongoDB failures are short (a restart, a network blip, a slow moment).
**Decision:** a write that fails with a retryable error (timeout, network, no server) is retried up to `VIGIL_FLUSH_RETRIES` times (3) with the same batch, waiting `backoff.Delay` between attempts: doubling from 100ms, capped at 2s, plus up to 50% jitter. Other errors are not retried (`internal/store/batcher.go`, `internal/store/mongo.go`, `internal/backoff`).
**Alternatives considered:** no retry (a 1-second blip loses a whole batch); retrying every error (a bad batch fails the same way forever).
**Tradeoff:** while retrying, the batcher isn't reading new events, so a long blip causes backpressure. Retrying a timed-out write is safe only because of the unique index: anything already saved comes back as a duplicate.

## A circuit breaker around MongoDB writes

**Context:** during a long outage, retries alone keep trying every batch, spending seconds per attempt and hammering a database that is trying to recover.
**Decision:** a breaker (`internal/breaker`) is asked before every attempt. After `VIGIL_BREAKER_THRESHOLD` (3) retryable failures in a row it opens and refuses calls instantly; after `VIGIL_BREAKER_COOLDOWN` (10s) it lets exactly one trial write through. Only retryable errors count as failures: a bad batch means MongoDB answered.
**Alternatives considered:** retries only; a separate ping loop to check health (a ping can succeed while writes fail; real writes are the honest test).
**Tradeoff:** recovery is noticed only on the next trial, up to one cooldown late.

## Buffer while MongoDB is down

**Context:** while the breaker is open, the batcher still has events.
**Decision:** they go into a bounded in-memory ring (`VIGIL_BUFFER_SIZE`, 50,000). When full, the oldest are overwritten and counted. The buffer drains one batch after each successful write, one batch per tick, and as much as possible at shutdown; what is left is counted as `unsaved`.
**Alternatives considered:** drop the events (silent loss); hold and wait with 429s (cameras must keep the events themselves); an unbounded buffer (memory grows until Vigil crashes).
**Tradeoff:** cameras keep getting 202 during an outage, but buffered events live only in memory: a crash loses them, and a very long outage drops the oldest.

## Detect an outage faster than the queue can absorb

**Context:** the first chaos test took ~25s to detect a stopped MongoDB: each attempt waited the full 5s timeout for server selection, and the threshold was 5. At ~1,200 requests/s, the 10,000-slot queue absorbs only ~8s, so cameras got 16,381 rejections and gave up on 1,143 events.
**Decision:** server selection timeout 2s (`internal/store/mongo.go`) and breaker threshold 3, so detection takes ~6s.
**Result:** the same test then stored 12,000 of 12,000 events with 0 rejections ([benchmarks.md](benchmarks.md#mongodb-outage-step-34)).
**Tradeoff:** a MongoDB that is slow to select a server (over 2s) now counts as a failure, and 3 failures open the breaker sooner on a short hiccup; the buffer absorbs that.

## camsim retries events with the same bytes

**Context:** to test idempotency honestly, duplicates should come from real retries.
**Decision:** camsim marshals each event once and resends the same bytes after a 429 or a network error, up to `-event-retries` times (default 5). It waits for `Retry-After` when the server sends one, and otherwise uses exponential backoff from 100ms, capped at 2s, plus up to 50% random jitter. Other statuses are not retried. Heartbeats are never retried: a newer one replaces them (`cmd/camsim/sim.go`).
**Tradeoff:** a camera that is retrying skips heartbeat ticks. A real camera would retry in the background with a local outbox.

## Reject events with 503 when storage is unavailable

**Context:** during a long MongoDB outage the fallback buffer filled and Vigil kept answering `202`, then silently dropped the oldest buffered events. The camera thought they were stored.
**Decision:** while the breaker is not closed and the buffer's free space is less than the batcher channel plus one batch (the events that can still be in flight), `POST /v1/events` answers `503` with `Retry-After: 10` and the event is not queued. Heartbeats are not checked: a lost heartbeat is replaced by the next one. The check is `Batcher.AcceptingEvents`, behind a small `EventGate` interface in the api package; it reads only the breaker state while MongoDB is healthy (`internal/store/batcher.go`, `internal/api/events.go`).
**Alternatives considered:** keep accepting and drop the oldest (the old behavior: silent loss); `429` (means "busy, retry in a second", which is wrong for an outage that lasts minutes and would make clients hammer the server).
**Tradeoff:** clients must keep events and resend them; a camera without a local outbox still loses them, but now it knows. Events already in flight when the gate closes can still reach the buffer, so the high-water mark leaves room for them; with a buffer smaller than two batches the gate rejects every event as soon as the breaker leaves closed.
