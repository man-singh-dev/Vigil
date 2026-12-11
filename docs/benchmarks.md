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
