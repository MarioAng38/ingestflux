# Benchmark methodology

## Principles
1. **Correctness gates performance.** A run counts only if its output SHA-256 equals the digest of
   the independent reference export (`ingestflux_sim.reference`) **and** its per-kind request
   counts equal the simulator's own counters. Any failure marks the whole result file `INVALID`,
   and the runner exits non-zero.
2. **One engine, many configurations.** Every profile (B0–B6) is a configuration of the same
   engine, with the same dataset, mapping, output schema and validation. There are no duplicated
   "slow" scripts.
3. **An honest baseline.** B0 is sequential but not crippled. It uses one pooled keep-alive
   session and streams output. Its only "deficiencies" are the optimizations under study: no
   concurrency, and no linked-resource caching (each record fetches its linked resource).
4. **Simulation is labelled as simulation.** Latency is an `asyncio.sleep` on the server per
   request. Client and server share one machine over loopback. None of these numbers are internet
   measurements.

## Process layout
- The simulator runs in its **own process**, so it does not share the client's event loop or GIL.
- Each repetition runs `ingestflux export` in a **fresh process**. Peak RSS is then per run, and
  no warm interpreter state carries over. `run.py` gives every run a fresh output directory
  (cold). Warm runs are measured only by `run_incremental.py`, which copies a cold run's output
  and states the cache state of every run.
- **Variants and interleaving:** a variant is a named client configuration. `--concurrency N`
  gives the B0/B1 profiles with sharing *off* (the Phase 2 engine configuration), and
  `--variant LABEL:k=v,...` gives anything else. Within each repetition the runner cycles
  through all variants before starting the next repetition. Slow drift of the machine (thermal,
  background tasks) then affects every level alike instead of biasing whichever ran last.
  `run_order` is recorded per run.
- **Failed vs invalid:** an export that *fails* (non-zero exit, for example when retries run out
  against an overloaded server) is a legitimate, reported outcome. A *completed* export whose
  digest or request counts are wrong invalidates the whole result file.
- `engine_wall_seconds` (the primary metric) is measured inside the engine, from start to just
  before commit. `process_wall_seconds` also includes interpreter start-up and import time.

## Recorded per result file
Environment (OS, CPU, Python, dependency versions, generator version, timestamp), the command
line, dataset (seed, records, resources, description size), simulated latency, server capacity,
page size, cache state, reference digest, and for every run: validity flags, both wall times,
client and server request counts, server peak in-flight, bytes received, output bytes and digest,
peak RSS, and per-kind latency histograms.

## Statistics
- Short scenarios: ≥ 5 repetitions. We report the median and min–max range. With n ≤ 10 we do
  **not** report p90/p99 of run time.
- The per-request latency percentiles inside a run come from thousands of samples, from a
  histogram with ≤ 10% bucket error. They describe requests, not runs.
- Repetitions run back to back in a fixed order on an otherwise idle desktop. Background load is
  not controlled. The min–max spread is the honest indicator of noise.

## Taxonomy
| Kind | Example | Where |
|---|---|---|
| End-to-end | B0/B1 exports, 1k–50k records | `benchmarks/run.py` |
| Component | thread pool vs asyncio fetch loop, no engine (ADR 0001) | `benchmarks/spike_threads_vs_asyncio.py` |
| Ablation | sharing on/off; AIMD vs fixed; cut factor; pacing | `run.py --variant`; Phase 3 files |
| Cold/warm + change rate | B5 vs B6, sequential vs parallel pages, 0–100% change, inserts/deletes, linked-resource changes | `run_incremental.py` |
| Discovery | tuning cost, chosen value, tuned vs AIMD | `run_tuning.py` |
| Scalability | 50k now; 100k / 300k / 1M opt-in | `--records` |
| Failure injection | crash matrix, fault switches | tests, not benchmarks |

## Reproduce
```
# Phase 2 matrix (exact commands are also stored in each result file under "command")
python benchmarks/run.py --records 1000 --latency-ms 2 10 --concurrency 1 4 16 64 --repeats 5
python benchmarks/run.py --records 10000 --latency-ms 0 --concurrency 1 4 16 --repeats 5
python benchmarks/run.py --records 10000 --latency-ms 10 --concurrency 16 64 --repeats 3
python benchmarks/run.py --records 1000 --latency-ms 10 --concurrency 4 8 16 64 --repeats 3 --server-max-concurrency 8
python benchmarks/run.py --records 1000 --latency-ms 10 --concurrency 4 8 16 64 --repeats 3 --server-max-concurrency 8 --reject-overload
python benchmarks/run.py --records 50000 --latency-ms 0 --concurrency 1 16 --repeats 3
python benchmarks/spike_threads_vs_asyncio.py --records 1000 --latency-ms 0 10 --concurrency 1 16 64 --repeats 3
```
Large scenarios (≥ 100k) are opt-in. Never point the runner at a public API.
