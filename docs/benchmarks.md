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
- **Retries are safe.** In C1, camsim retried 29,370 times, resending the same bytes (same `event_id`, same `ts`), and MongoDB holds **zero duplicates**. The unique index on `(camera_id, event_id)` refuses the copies, and `InsertEvents` treats duplicate-key errors as success.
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
