# Vigil: Benchmarks

Raw results and methodology for every measurement in this project. Numbers here are reproduced, not estimated.

---

## Registry sharding (Step 2.2)

**Question:** does splitting the registry into shards, each with its own lock, make `Touch` faster under concurrency?

**Benchmark:** `BenchmarkTouchParallel` in `internal/registry/registry_test.go`. Every goroutine calls `Touch` on 10,000 camera IDs, starting at a random offset so goroutines don't walk the list in lockstep. With `b.RunParallel`, `ns/op` is total time ÷ total operations across all goroutines, so a **lower** number means **higher** throughput.

**Command:**

```powershell
go test "-run=^$" "-bench=." -benchmem "-cpu=1,2,4,8" -count=3 ./internal/registry
```

### Machine A: laptop

- CPU: AMD Ryzen 7 5700U (8 cores, 16 threads)
- OS: Windows, amd64
- Go: go version go1.27.1 windows/amd64

Median of 3 runs, in ns/op (lower is better):

| Shards | 1 core | 2 cores | 4 cores | 8 cores |
|---|---|---|---|---|
| 1 | 121.5 | 109.2 | 136.6 | 144.2 |
| 16 | 87.9 | 69.7 | 52.4 | 63.2 |
| 256 | 89.9 | 57.5 | **37.4** | **35.7** |

Speedup of 256 shards over 1 shard: **1.35×** (1 core), **1.9×** (2), **3.65×** (4), **4.0×** (8).

Throughput, in millions of `Touch` calls per second:

| Shards | 1 core | 2 cores | 4 cores | 8 cores |
|---|---|---|---|---|
| 1 | 8.2 | 9.2 | 7.3 | 6.9 |
| 256 | 11.1 | 17.4 | 26.7 | 28.0 |

<details><summary>Raw output</summary>

```
goos: windows
goarch: amd64
pkg: github.com/man-singh-dev/vigil/internal/registry
cpu: AMD Ryzen 7 5700U with Radeon Graphics
BenchmarkTouchParallel/shards=1                  8953753               120.9 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=1                  9295378               121.5 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=1                  9745329               122.2 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=1-2                6925359               181.8 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=1-2               10181440               109.2 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=1-2               11284780               108.4 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=1-4                7805934               136.6 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=1-4                8900432               137.3 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=1-4                8600461               134.6 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=1-8                8008942               144.2 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=1-8                8030510               144.8 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=1-8                8385792               143.1 ns/op       0 B/op           0 allocs/op
BenchmarkTouchParallel/shards=16                13982575                86.69 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=16                12996056                88.29 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=16                12821361                87.90 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=16-2              16664883                69.71 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=16-2              16689428                67.81 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=16-2              16582602                70.84 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=16-4              21078813                57.92 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=16-4              21475240                52.16 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=16-4              21672894                52.43 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=16-8              24353910                63.19 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=16-8              18412701                62.93 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=16-8              18330349                69.81 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256               14411125                88.95 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256               12618415                89.87 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256               12432333                90.78 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256-2             20051666                58.80 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256-2             19710355                57.09 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256-2             19407645                57.55 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256-4             30014256                41.68 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256-4             29891568                37.40 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256-4             29071034                36.81 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256-8             39770127                34.84 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256-8             31045214                35.80 ns/op       0 B/op          0 allocs/op
BenchmarkTouchParallel/shards=256-8             32347018                35.68 ns/op       0 B/op          0 allocs/op
PASS
```
</details>

### Machine B: 2-core cloud VM

- CPU: Intel Xeon @ 2.30GHz, 2 vCPUs
- OS: Linux, amd64
- Go: 1.24.7

Median ns/op, with the random-offset benchmark:

| Shards | 1 core | 2 cores |
|---|---|---|
| 1 | 62.7 | 96.2 |
| 16 | 49.8 | 133.0 |
| 256 | 52.4 | 126.7 |

On this machine, with 2 cores, a single lock was **faster** than sharding.

### What I concluded

- **With one lock, adding cores makes things worse.** On the laptop, 1 shard got *slower* from 2 to 8 cores (109 → 144 ns/op), and throughput fell from 9.2 to 6.9 million ops/s. More goroutines just wait in line for the same lock.
- **With 256 shards, adding cores helps.** Throughput rose from 11.1 to 28.0 million ops/s, about 4× the single lock at 8 cores.
- **16 shards helped, but got worse from 4 to 8 cores** (52 → 63 ns/op). With 8 goroutines and only 16 locks, two goroutines often pick the same shard at the same moment. 256 shards makes that much rarer.
- **Hardware changes the answer.** On a 2-core VM, sharding was slower than one lock. Sharding pays off only when contention is the real bottleneck.
- **Decision:** keep the default `VIGIL_SHARDS=256`, and keep it configurable.

### Investigations and open questions

- **False sharing** (two shards on one 64-byte cache line): padding each shard to 64 bytes made no difference on Machine B. Ruled out there.
- **Benchmark bug:** the first version started every goroutine at index 0, so they hit the same camera in the same shard at the same time. Random start offsets fixed it (~30% faster sharded runs on Machine B).
- **Open:** with 1 core there's no contention, yet sharded runs were ~1.35× faster on the laptop. A likely reason is that 256 small maps are friendlier to the CPU cache than one map of 10,000 entries, but I haven't profiled it to confirm.
- **Noise:** one run (`shards=1-2`, 181.8 ns/op) was much slower than the other two (~109). Probably laptop power management or a background process. That's why the tables use the median of 3 runs.

---

## End to end with MongoDB (Step 2.9)

**Questions:**
1. Under normal load, is every accepted event stored exactly once?
2. Under overload, do retries lose events or store any of them twice?
3. Does batching MongoDB writes actually matter?

**Setup:** everything runs on the laptop from Machine A: Vigil, `camsim`, and MongoDB 7 in Docker Desktop (`docker run -d --name vigil-mongo -p 27017:27017 mongo:7`). Each scenario writes to its own database (`VIGIL_MONGO_DB`), so the document count belongs to that run only. Vigil is restarted between scenarios.

**How the results are checked:**
- `events`: events camsim generated. `events_lost`: events camsim gave up on (out of retries).
- MongoDB count: `db.events.countDocuments()` in that scenario's database.
- **Every event that got through must be stored exactly once:** `count == events − events_lost`.
- Duplicate check: group by `(camera_id, event_id)` and count groups with more than one document.

```powershell
docker exec vigil-mongo mongosh load_c1 --quiet --eval "db.events.aggregate([{`$group:{_id:{c:'`$camera_id',e:'`$event_id'},n:{`$sum:1}}},{`$match:{n:{`$gt:1}}},{`$count:'dupes'}]).toArray()"
```

### Scenarios

| | A: normal | B: tiny Vigil | C1: tiny, batch size 1 | C500: tiny, batch size 500 |
|---|---|---|---|---|
| `VIGIL_WORKERS` / `VIGIL_QUEUE_SIZE` | 64 / 10000 | 2 / 50 | 2 / 50 | 2 / 50 |
| `VIGIL_BATCH_SIZE` | 500 | 500 | **1** | 500 |
| camsim | 1000 cameras, 1s, event-rate 0.2, 30s | 3000 cameras, 1s, event-rate 0.5, 20s | same as B | same as B |

All runs use `VIGIL_BATCH_INTERVAL=200ms` and camsim's default `-event-retries 5`. C1 and C500 differ only in batch size.

### Results

| | A | B | C1 (batch 1) | C500 (batch 500) |
|---|---|---|---|---|
| Requests | 35,858 | 89,891 | 80,934 | 89,851 |
| Requests/s | 1,195 | 4,494 | 4,044 | 4,492 |
| Accepted (202) | 35,858 | 89,891 | 28,280 | 89,851 |
| Rejected (429) | 0 | 0 | **52,654** | 0 |
| Events generated | 5,863 | 29,920 | 17,209 | 29,876 |
| Event retries | 0 | 0 | **29,370** | 0 |
| Events lost (gave up) | 0 | 0 | 3,131 | 0 |
| **Documents in MongoDB** | **5,863** | **29,920** | **14,078** | **29,876** |
| `events − events_lost` | 5,863 | 29,920 | 14,078 | 29,876 |
| Duplicates | n/a | n/a | **0** | n/a |
| p90 / p99 / max latency | 0.59 / 1.08 / 24.7 ms | 0.53 / 0.68 / 37.7 ms | 0.55 / 1.11 / 35.1 ms | 0.53 / 0.74 / 31.5 ms |

C1 was run twice with nearly the same result. The first run had 51,178 rejections, 28,609 retries and 2,970 lost events; its document count wasn't recorded, so the table uses the second run.

### What I concluded

- **Every event that got through was stored exactly once, in every scenario.** The MongoDB count matched `events − events_lost` to the event.
- **Retries lose nothing.** In C1, camsim retried 29,370 times, resending the same bytes (same `event_id`, same `ts`), and every event that got through is in MongoDB. These retries followed `429` rejections, so the earlier attempt was never stored: zero duplicates is expected here, and the run **doesn't exercise the unique index**.
- **Real duplicates came later.** In the [Step 4.2 run with 1,024 connections](#maximum-sustained-ingest-rate-step-42), 12 events were resent after client timeouts although Vigil had accepted them. The unique index on `(camera_id, event_id)` refused the copies, `InsertEvents` treated the duplicate-key errors as success, and each event was stored once.
- **With batching, the workers are not the bottleneck.** Scenario B shrank Vigil to 2 workers and a 50-slot queue, and it still handled ~4,500 requests/s with zero rejections. A worker only updates the registry and hands the event to the batcher, which is very cheap.
- **Batching is what makes that possible.** Changing only the batch size from 500 to 1 turned zero rejections into 52,654 (65% of requests). With one database write per event, the batcher falls behind, `Add` blocks, the 2 workers get stuck, the queue fills, and Vigil returns 429s. This is the backpressure chain working as designed.
- **A slow database hurts requests that never touch it.** In C1, heartbeats were rejected too (only 28,280 of 80,934 requests accepted), because they share the queue with events. Separate queues for heartbeats and events would isolate them. Not implemented.
- **Overload shows up as 429s, not slow responses.** p99 stayed around 1ms even in C1, because a full queue is rejected immediately instead of making the request wait.
- **Fewer events in C1 is a simulator effect.** A camera that is retrying an event skips its heartbeat ticks, so it generates fewer events (17,209 vs ~29,900).

### Limits of this measurement

- **One machine.** Vigil, MongoDB and camsim share 8 cores, so the absolute numbers are not a capacity claim. The useful results are the comparisons (C1 vs C500) and the correctness checks.
- **Latency means "accepted", not "stored".** camsim measures until the `202`. Time spent waiting in the batch (up to 200ms) and writing to MongoDB is not included.
- **p50 shows as `0s`.** Go's clock on Windows ticks about every 0.5ms, so requests faster than that measure as zero. Read `p50=0s` as "more than half of requests finished in under ~0.5ms". The other percentiles are also rounded to that tick.
- **Not measured yet:** the throughput ceiling with default settings, memory at steady state, and behaviour while MongoDB is down (Stage 3).

---

## MongoDB outage (Step 3.4)

**Question:** if MongoDB stops for 30 seconds under load, is anything lost, and do the cameras notice?

**Setup:** the same laptop as above. Vigil with default settings (64 workers, queue 10,000, batches of 500 or 200ms, 3 flush retries, breaker cooldown 10s, buffer 50,000). `camsim -cameras 1000 -interval 1s -duration 60s -event-rate 0.2` (about 1,200 requests/s, default `-event-retries 5`). During the run: `docker stop vigil-mongo`, wait 30 seconds, `docker start vigil-mongo`. Each run writes to its own database.

**Two runs:**
- **Run 1:** as built in Step 3.4. A failed attempt waited for the full 5s flush timeout (the driver kept looking for a server), and the breaker opened after 5 failures in a row.
- **Run 2:** after the fix: server selection timeout 2s and breaker threshold 3.

### Results

| | Run 1 | Run 2 |
|---|---|---|
| Time per failed attempt | 5s | 2s |
| Breaker threshold | 5 | 3 |
| Time to open the breaker (estimated) | ~25s | ~6s |
| Requests | 70,422 | 71,992 |
| Rejected (429) | **16,381 (23%)** | **0** |
| Events generated | 10,426 | 12,000 |
| Event retries by cameras | 7,162 | 0 |
| Events the cameras gave up on | **1,143** | **0** |
| Events that went through the buffer | 4,698 | not recorded |
| `failed` / `dropped` / `unsaved` | 0 / 0 / 0 | not recorded |
| **Documents in MongoDB** | **9,283** | **12,000** |
| `events − events_lost` | 9,283 | 12,000 |
| p99 latency | 0.84 ms | 0.80 ms |

The detection times are estimates: run 1's from the retry count (one batch retried 3 times, the next batch's first attempt was the fifth failure, each about 5s); run 2's from the timeouts (3 × 2s). The exact moment of `docker stop` wasn't recorded.

**Breaker log, run 2:** opened at 21:00:50; half-open trials at 21:01:00, 21:01:12, 21:01:25 and 21:01:37, each failing back to open exactly 2s later (the server selection timeout); the trial at 21:01:37 succeeded in 25ms and closed the breaker, and the buffer drained.

### What I concluded

- **Vigil lost nothing it accepted, in both runs.** The MongoDB count matched `events − events_lost` exactly. In run 1, 4,698 events went through the buffer and all of them were written after recovery.
- **In run 1, the cameras paid for slow detection.** While the batcher waited ~25s to decide MongoDB was down, the queue filled. 10,000 slots at ~1,200 requests/s absorb only about 8 seconds, so after that Vigil returned 429s, and some cameras gave up after 5 retries.
- **The fix made detection fit inside the queue.** At ~6s, the queue never filled: 0 rejections, 0 lost events, 12,000 of 12,000 stored. The cameras didn't notice the outage.
- **The rule:** outage detection time must be shorter than queue size ÷ request rate, or backpressure reaches the clients before the breaker takes over.
- **Recovery is noticed on the next trial,** so after MongoDB comes back, Vigil can keep buffering for up to one cooldown (10s).

### Limits of this measurement

- **The runs aren't identical.** In run 2, MongoDB was stopped later in the run and came back after camsim had finished. The improvement is explained by the timing change, but a strict comparison would stop MongoDB at the same moment in both runs.
- **Run 2's final `events stored` line wasn't captured:** Ctrl+C on a PowerShell pipeline (`| Tee-Object`) stops the pipeline before Vigil logs it. Use `cmd /c "go run ./cmd/vigil > vigil.log 2>&1"` to capture everything.
- **The buffer is in memory.** A crash during an outage loses what is buffered, and an outage long enough to fill 50,000 slots drops the oldest events (counted).
- One machine, as in the tests above.

---

## Hot-path microbenchmarks (Step 4.1)

**Question:** how much does each piece of the per-request path cost, in time and memory?

**Setup:** AMD Ryzen 7 5700U (8 cores, 16 threads), Windows, Go 1.27.1, on charger. Chrome and VS Code were open, which likely explains one slow heartbeat run (9,142 ns).

```powershell
go test "-run=^$" "-bench=." -benchmem -count=5 ./internal/api ./internal/ingest ./internal/registry
```

### Results (median of 5 runs)

| Benchmark | Time | Memory | Allocations | Notes |
|---|---|---|---|---|
| `BenchmarkHeartbeat` | 7.9 µs | 7,259 B | 32 | one request through the real router, single goroutine |
| `BenchmarkEvent` (3 meta keys) | 11.0 µs | 8,038 B | 38 | bigger body plus the `meta` map |
| `BenchmarkTrySubmit` | 69 ns | 0 B | 0 | 16 goroutines; ~88% rejected (queue full) |
| `BenchmarkTouchParallel`, 1 shard | 266 ns | 0 B | 0 | 16 goroutines |
| `BenchmarkTouchParallel`, 16 shards | 67 ns | 0 B | 0 | 16 goroutines |
| `BenchmarkTouchParallel`, 256 shards | 28.7 ns | 0 B | 0 | 16 goroutines |

### What I concluded

- **The handler is not a bottleneck.** About 8 µs per heartbeat is roughly 125,000 requests per second per core in the handler alone, far below the cost of a real network round trip. Vigil's throughput limit is more likely in HTTP and the network than in this code.
- **Events cost about 40% more than heartbeats,** from the larger body and building the `meta` map.
- **`TrySubmit` mostly measured the rejection path.** 16 goroutines submit much faster than 4 workers drain the queue, so ~88% of calls were rejected. The useful result: even when overloaded, the queue answers in nanoseconds with zero allocations, which is why returning 429 is so cheap. About 12% got in, roughly 1.7 million accepted jobs per second.
- **Sharding pays off more with more threads.** With 16 threads, 256 shards are about 9× faster than one lock (266 → 28.7 ns), more than the ~4× measured at 8 cores earlier.

### Limits

- **The HTTP benchmarks include test overhead:** creating the request and the recorder happens inside the loop, so part of the time and the allocations belong to the test. A memory profile (Step 4.4) will show the split. Nothing is optimized until a profile shows it matters.
- **Don't compare single-goroutine and parallel numbers directly.** Heartbeat and Event run on one goroutine; TrySubmit and Touch run on 16, and their ns/op is elapsed time divided by the calls from all threads.
- **A bigger queue would not remove the rejections** in a long run: if producers are faster than consumers, any queue eventually fills. A queue absorbs bursts; it doesn't change the steady-state rate.

---

## Maximum sustained ingest rate (Step 4.2)

**Question:** what is the highest load Vigil handles with no rejections and a small p99?

**Setup (second attempt):** the laptop from Machine A, on the charger. Vigil with default settings (64 workers, queue 10,000, batches of 500 or 200ms), a fresh process and its own database per level. `camsim -interval 100ms -duration 35s -warmup 5s -event-rate 0.05`, so the target is cameras × 10 × 1.05 requests/s. CPU is measured as % of all 16 logical processors over the measured 30s.

### First attempt: the load generator was the bottleneck

With the old camsim (`-duration 30s`, no warm-up, one database for all levels) and the laptop on battery: at 1,000 cameras (target ~10,500 req/s), camsim reached only 7,386 req/s, with 690 network errors and a p99 of 527 ms, while Vigil's queue stayed at 0, it rejected nothing and used 11% CPU. At 2,000 cameras camsim crashed with `program exceeds 10000-thread limit`. Likely causes in camsim, not tested one by one (the crash showed goroutines blocked closing connections, and 278 connections were in `CLOSE_WAIT`):
- resolving `localhost` on every new connection blocked an OS thread on Windows;
- one connection per camera, all opened at startup, overflowed connection setup (retries about 3s later explain the 4.8s maximum);
- every latency was recorded into one slice behind one mutex.

Fixes: target `127.0.0.1`, a shared pool of keep-alive connections (`-conns`, default 256, with `MaxConnsPerHost`), per-camera latency slices merged after `wg.Wait()`, a warm-up period, and run IDs in event IDs so each run's documents can be counted.

### Second attempt

| Cameras | Conns | Target req/s | Achieved | % of target | Rejected | Net errors | p50 | p90 | p99 | Max | Peak queue | CPU Vigil | CPU camsim | CPU VM | Machine avg / peak |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2,000 | 256 | 21,000 | **20,967** | **99.8%** | 0 | 0 | 0.54 ms | 2.8 ms | 53 ms | 201 ms | 0 | 24.3% | 30.3% | 0.8% | 68% / 91% |
| 4,000 | 256 | 42,000 | 37,515 | 89.3% | 0 | 0 | 100 ms | 128 ms | 179 ms | 282 ms | 0 | 34.6% | 40.0% | 1.4% | 83% / 100% |
| 4,000 | 1,024 | 42,000 | 34,369 | 81.8% | 0 | 123 | 110 ms | 146 ms | 187 ms | 336 ms | 0 | 33.8% | 43.4% | 1.0% | 90% / 100% |

Events stored: 34,873 of 34,873 and 61,880 of 61,880, and 58,152 of 58,152 in the third run, where `events_written` was 12 higher because camsim resent a few requests that Vigil had accepted but answered too late; MongoDB stored each event once. The breaker stayed closed throughout.

### What I concluded

- **Vigil sustained at least ~21,000 requests/s cleanly** (99.8% of target, 0 rejections, empty queue, p99 53 ms under a 100 ms bar, one camera tick), and 37,500 requests/s at 89% of target.
- **At 4,000 cameras the whole CPU ran out,** not Vigil: Vigil's queue stayed at 0 and it rejected nothing, while camsim (~40%) and Vigil (~35%) competed for the same 16 threads and the machine peaked at 100%. The median of ~100 ms is one camera interval: cameras fell a tick behind waiting for CPU.
- **More connections made it worse** (34,369 req/s, 123 errors with 1,024), so the connection pool wasn't the limit.
- **MongoDB was nearly idle** (1–1.4% CPU).
- **So this is a lower bound, limited by the shared machine, not Vigil's maximum.** Finding the true maximum needs camsim on another machine.
- **Vigil spends about 185 µs of CPU per request** (24.3% of 16 threads ≈ 3.9 cores for 20,967 req/s), much more than the 8 µs handler benchmark. The rest is likely the HTTP server, loopback TCP and garbage collection; a CPU profile at this load (Step 4.3) will show the split.

### Limits

- Vigil and camsim share one machine, so the numbers are lower bounds.
- In these runs `events_written` counted a duplicate as written, so it could exceed the stored count after client retries. Since Step 3.8, duplicates are counted separately in `events_duplicates`.

---

## CPU profile under load (Step 4.3)

**Question:** Vigil spends about 185 µs of CPU per request, but the handler benchmark costs 8 µs. Where does the rest go?

**Setup:** the laptop from Machine A, on the charger. `camsim -cameras 2000 -interval 100ms -duration 60s -warmup 5s -event-rate 0.05` (~21,000 req/s, 0 rejected). 10s in, a 30s CPU profile from `/debug/pprof/profile`. Vigil's CPU was also read from Windows, split into user and kernel time.

### Where the CPU goes

The profile saw 53.15s of CPU (1.77 cores); Windows measured 133.3s for the same 30s. Each function's flat time was assigned to one category by package name:

| Category | Share of the profile | Per request |
|---|---|---|
| Scheduler and other runtime | 43.6% | ~37 µs |
| Network and system calls | 33.6% | ~28 µs |
| Garbage collection and allocation | 7.6% | ~6 µs |
| Other standard library | 5.9% | ~5 µs |
| HTTP server | 4.7% | ~4 µs |
| JSON | 4.0% | ~3 µs |
| **Vigil's own code** | **0.5%** | **~0.5 µs** |
| MongoDB driver | 0.1% | — |
| Logging | 0% | — |
| *Not in the profile (kernel time)* | — | *~126 µs* |

### What I concluded

- **Vigil's own code is 0.5% of the CPU,** about half a microsecond per request. Making it free would save less than 1%, so nothing in it is worth optimizing.
- **The top hot spots are not in Vigil:**
  1. **One `WSASend` system call per response** (24% inclusive), from `finishRequest → bufio.Flush`.
  2. **Go's scheduler** (`findRunnable` 27%, runtime lock waits 20%): each request wakes the connection's goroutine and then a worker through the queue, often on different threads, while idle threads look for work to steal.
  3. **The handler path** (10% inclusive), mostly `encoding/json` and allocation.
- **Most of Vigil's CPU is invisible to the profiler on Windows.** A second run split the CPU: 53.7s user and 67.5s kernel time, and the profile total (52.4s) matched the user time. So more than half of the cost is in the Windows kernel's network stack, which the Windows profiler doesn't see.
- **The levers are the protocol, not the code:** fewer, larger requests (several heartbeats per request) or gRPC streaming would cut system calls per heartbeat. Not done yet.

### Experiment: 16 workers instead of 64 (Step 4.3b)

Same procedure, only `VIGIL_WORKERS` changed:

| | A: 64 workers (default) | B: 16 workers |
|---|---|---|
| Achieved req/s | 20,978 | 20,982 |
| Rejected / peak queue | 0 / 0 | 0 / 0 |
| p99 / max | 5.88 ms / 71 ms | 3.45 ms / 52 ms |
| Vigil CPU (Windows) | 4.03 cores, 190.9 µs/request | 3.71 cores, 175.9 µs/request (−7.9%) |
| User / kernel time | 53.7 s / 67.5 s | 47.8 s / 63.9 s |
| Scheduler share of the profile | 42.3% | 41.0% |

**Result: the default stays at 64.** B was 7.9% cheaper, but an identical run of A's settings in Step 4.3 measured 209.8 µs/request against A's 190.9, a 10% difference with nothing changed. And the saving was spread across the whole profile (network writes and JSON too, which don't depend on the worker count), not concentrated in the scheduler. That looks like run-to-run variation. Settling it would need alternating runs (A, B, A, B, A, B) without the profiler, ideally on Linux, where the kernel part behaves differently.

### Limits

- On Windows the profiler sees only user time, so absolute numbers in the profile are too low; the shares are what to trust.
- One machine, shared with the load generator; profiling adds a few percent of overhead.
