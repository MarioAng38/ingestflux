# Benchmarks

Method: [BENCHMARK_METHODOLOGY.md](BENCHMARK_METHODOLOGY.md). Raw data: `benchmarks/results/phase{1,2,3,4}-*.json`.

## Wire formats: JSON vs JSON + gzip vs gRPC (ADR 0012)

Files: `benchmarks/results/wire-*.json`.
- Same engine, fixed concurrency per scenario, sharing on.
- The three wires were interleaved against **one** simulator process serving REST and gRPC from
  the same state.
- **Every run matched the reference output and reconciled request counts.** The test suite also
  shows that the client's wire-byte count equals the server's exactly.

| Scenario | json | json-gzip | grpc |
|---|---:|---:|---:|
| W1 latency-bound, 2k records, 10 ms, conc 64 | **0.513 s**, 545 B/rec | 0.539 s, 311 B/rec | 0.720 s, 328 B/rec |
| W2 CPU-bound, 10k records, 0 ms, conc 16 | **1.770 s** | 1.933 s | 2.829 s |
| W2 CPU seconds, client / server | 1.61 / 1.42 | 1.86 / 1.77 | 3.13 / 4.34 |
| W3 20 Mbit/s link, small records | 0.596 s | **0.561 s** | 0.764 s |
| W4 20 Mbit/s link, large text records | 2.023 s, 2,345 B/rec | **0.875 s**, 707 B/rec | 1.887 s, 2,128 B/rec |
| W5 loopback, large text records | **0.734 s** | 0.826 s | 0.976 s |

- **Bytes:** gzip saves 43% on small structured records and 70% on text-heavy ones. Protobuf
  saves 40% on structure but only 9% on text.
- **Time:** with free bandwidth, plain JSON is fastest, gzip costs 5–13%, and Python gRPC costs
  28–60%. Once the link is the bottleneck, gzip wins outright (2.3× on large text).
- **CPU:** Python grpcio used 1.5–3× the CPU per request of aiohttp/JSON on both sides.
- **Caveat:** header bytes are not modelled. HTTP/1.1 headers are about 150–200 B per response,
  while HPACK-compressed HTTP/2 headers are a few bytes. Counting them would narrow gRPC's
  byte-related losses on small records (estimate only).
- **Discovery:**
  - 20 Mbit/s with large records: chose 64 + `json-gzip`, 1.23 s against 2.28 s for AIMD with JSON.
  - CPU-bound: chose `json` (correct), but concurrency 4 (short-trial weakness) gave 3.19 s
    against 2.61 s for AIMD.

## Phase 4: incremental exports (B5 cold, B6 warm), parallel pagination (B4)

Same machine and method, measured on 2026-12-05 (`benchmarks/run_incremental.py`, files
`phase4-incremental-*.json`).
- Client: fixed concurrency 64 (the tuned best for this unconstrained server), linked-resource
  sharing on, 10 ms simulated latency.
- Each repetition runs a cold export of the base dataset, mutates the dataset through
  `/_sim/mutate`, then runs warm exports from copies of the cold output, with sequential and
  with 8-way parallel pagination.
- **Every warm output equalled the independent reference export of the mutated dataset**, and
  every run reconciled with the simulator's counters. That was 69 runs.

### 10,000 records, 3 runs each (medians)
| Change between runs | Records refetched | Warm requests | Cold B5 | Warm B6, sequential pages | Warm B6, 8 parallel pages | Warm vs cold |
|---|---:|---:|---:|---:|---:|---:|
| 0% | 0 | 69 | 2.27 s (10,069 requests) | 0.76 s | **0.47 s** | 4.8× faster |
| 0.05% | 7 | 76 | 2.27 s | 0.85 s | **0.58 s** | 3.9× |
| 1% | 106 | 175 | 2.28 s | 0.96 s | **0.77 s** | 3.0× |
| 5% | 487 | 556 | 2.27 s | 1.02 s | 0.84 s | 2.7× |
| 10% | 997 | 1,066 | 2.27 s | 1.05 s | 0.87 s | 2.6× |
| 50% | 5,083 | 5,152 | 2.27 s | 1.55 s | 1.48 s | 1.5× |
| **100%** | 10,000 | 10,069 | 2.26 s | 2.42 s | 2.40 s | **0.94× (6% slower)** |
| +100 inserted, −1% deleted | 100 (inserts) | 170 | 2.27 s | 0.80 s | 0.50 s | 4.5× |
| 10% of *linked resources* changed, no record revision changed | 2,320 (dependents) | 2,389 | 2.28 s | 1.11 s | 0.95 s | 2.4× |

### 100,000 records, 2 runs each
| Change | Warm requests (cold: 100,249) | Cold B5 | Warm, sequential pages | Warm, 8 parallel pages |
|---|---:|---:|---:|---:|
| 0% | 249 | 22.09 s | 7.13 s | **3.20 s** (6.9× faster than cold) |
| 0.05% | 293 | 22.04 s | 7.87 s | **4.04 s** |
| 1% | 1,205 | 21.99 s | 9.18 s | **6.99 s** |

Peak RSS: about 52–57 MiB at 10k and 62–64 MiB at 100k, cold or warm. The cache is looked up
one page at a time and never loaded whole.

### Reading the tables
- **Requests drop to "list pages + one revalidation per distinct linked resource + changed
  records".** At 0% that is 69 instead of 10,069 at 10k, and 249 instead of 100,249 at 100k. The
  requests saved are counted directly, not estimated.
- **Change sensitivity:**
  - At 0.05–1% change (frequent re-exports of a mostly stable source), warm runs are 3–4× faster
    at 10k and 3–7× at 100k.
  - Above about 50% the gain fades.
  - **At 100% change the warm run is 6% slower than cold.** It pays for cache lookups and
    dependency revalidation without reusing anything. This is a real overhead, not noise:
    2.40 s against 2.26 s, 3 runs each.
- **Independent linked-resource changes are caught.** 10% of resources changed (5 of 50,
  skew-heavy), and exactly their 2,320 dependent records were refetched, although no record
  revision changed. Without dependency tracking, those 2,320 rows would have been published with
  stale owner names.
- **Parallel pagination (B4) matters only once pages dominate**, which happens in warm runs at
  scale:
  - 100k, 0% change: 7.13 s → 3.20 s (−55%);
  - 10k, 0% change: 0.76 s → 0.47 s;
  - cold runs or high change rates: about the same, because record fetches dominate.
- **What remains in a fully warm run is local CPU.** At 100k: reading 100k cached rows,
  rendering the CSV, writing the new cache and hashing both, about 3 s in a single Python
  process. Bulk-copying unchanged rows (skipping the per-row JSON round trip) is the next lever.
  It is not implemented.
- *Context, calculated not measured:* B0 sequential at 10k records and 10 ms would take about
  247 s (10× the measured 1k figure), so cold B5 is about 109× faster and warm B6 at 0% change
  about 500× faster. These ratios mix measured and extrapolated numbers and are not headline
  claims.

## Concurrency discovery (`ingestflux tune`) vs AIMD

`benchmarks/run_tuning.py`, files `phase3-T*.json`. 1,000 records, 10 ms, sharing off. Tuning
ran once per scenario; then exports at the tuned value and with AIMD (cut factor 0.7) were
interleaved, 3 runs each, all correct.

| Scenario | Tuned value | Tuning cost | Tuned export | AIMD export |
|---|---:|---|---:|---:|
| Unconstrained | 64 | 20.4 s, 7,088 requests | 0.440 s | 0.479 s |
| Capacity 8, rejecting | 8 | 20.9 s, 4,072 requests | **3.05 s** | 3.92 s |
| Capacity 8, queueing | 8 | 20.0 s, 4,010 requests | 2.99 s | 3.04 s |
| 600 requests/s limit | 4 | 19.9 s, 3,212 requests | **6.01 s** | 8.81 s |
| CPU-bound, 10k records | 8 | 1.1 s, 4,010 requests | 2.77 s | **2.44 s** (tuning misjudged) |

- **Tuning wins wherever there is a server capacity to find.** It reaches the oracle fixed setting.
- **It costs about 3–7 exports' worth of requests**, so it pays only for sources exported
  repeatedly.
- **It can be wrong:** short trials stopped the CPU-bound ladder too early.

---

## Phase 3: shared-resource sharing (B3) and adaptive concurrency (B2)

Same machine and method as Phase 2, measured on 2026-12-05. Every completed run matched the
reference digest and reconciled its request counts with the simulator. Variants are named
configurations of one engine (`benchmarks/run.py --variant`).

### A. Sharing linked resources: the cache is what helps; single-flight alone saves requests, not time
1,000 records, 10 ms latency, 5 runs each (`phase3-A-sharing-*.json`). Resource requests are
**server-counted**. The dataset references 48 distinct owners.

| Variant | Concurrency | Median s | Requests/record | Resource GETs | Avoided (cache hits + followers) |
|---|---:|---:|---:|---:|---:|
| B0 | 1 | 24.74 | 2.002 | 1,000 | 0 |
| B0 + sharing | 1 | 13.14 | 1.050 | 48 | 952 |
| B1 | 16 | 1.509 | 2.002 | 1,000 | 0 |
| single-flight only | 16 | 1.515 | 1.714 | 712 | 288 |
| cache only | 16 | 0.826 | 1.060 | 58 | 942 |
| **B3 = single-flight + cache** | 16 | **0.829** | **1.050** | **48** | 952 |
| B1, moderate reuse (344 distinct) | 16 | 1.501 | 2.002 | 1,000 | 0 |
| B3, moderate reuse (344 distinct) | 16 | 1.046 | 1.346 | 344 | 656 |

- **The completed-response cache does the work:** 1.8× faster at both concurrency 1 and 16, and
  about half the requests.
- **Single-flight alone removes 29% of resource GETs but saves no time.** A follower still waits
  out the leader's in-flight request, so the record's critical path (detail, then resource)
  stays the same length. Its value is server load, plus correctness at exactly one GET per
  resource when the cache is off (gate G09, tested).
- **Combined with the cache it removes the last 10 duplicates:** 58 → 48 GETs, the concurrent
  first fetches. That is a small gain, but it is exactly one GET per resource.
- The "moderate reuse" dataset was meant to have no reuse. Because the generator's owner
  distribution is log-uniform, 1,000 resources still yield only 344 distinct owners. A true
  zero-reuse case (overhead only) was **not measured**.

### B. Adaptive vs fixed concurrency (sharing off, to isolate the controller)
1,000 records, 10 ms latency unless stated. AIMD starts at 4 with a ceiling of 64.
Files: `phase3-B*.json`. Earlier controller versions are kept as `*.v1-*` and `*.v2-*`
(ADR 0007, "Iterations").

| Scenario | Fixed concurrency: median s (runs succeeded) | AIMD (cut 0.5) | AIMD (cut 0.7) | Paced |
|---|---|---|---|---|
| Unconstrained (5 runs) | 16: 1.507 · 64: **0.452** | 0.476 | | |
| Capacity 8, rejects with 503 | 4: 6.03 · 8: **3.13** · 16: 7.16 · 64: **fails (0/3)** | 4.21 | **3.64** | |
| Capacity 32 → 8 after 600 requests | 8: **3.13** · 32: **fails (0/3)** | 4.30 | | |
| Capacity 8, queueing | 8: **2.98** (detail p50 11.6 ms) · 64: 3.06 (p50 104 ms) | 3.06 (p50 64 ms, settled at 33) | | |
| 600 requests/s, Retry-After 1 s | 4: 6.05 · 16: 14.68 · 64: **fails (0/3)** | 10.33 (9.05–13.62) | | c16 at 550 req/s: **3.69** |
| 300 requests/s at 2 ms latency | 1: 7.11 · 4: 52.82 | **fails (0/3)** | | c4 at 280 req/s: 7.35 |
| Jitter 10 + U[0,20] ms | 16: 2.740 · 64: **0.754** | 0.820 | | |
| CPU-bound, 10k records, 0 ms | 4: 3.03 · 16: 2.56 | **2.50** | | |

**Reading the table:**
- **AIMD never failed where a fixed setting fitted the server**, and it completed every scenario
  where too-high fixed settings failed (0/3 at 64 under rejection, 32 under the capacity drop,
  64 under the 600 requests/s limit).
- **It does not beat the oracle fixed setting.** It costs 5–9% when unconstrained or under
  jitter, and 16–34% against a rejecting server, depending on the cut factor.
- **Under queueing it only partly helps:** p50 latency falls from 104 to 64 ms at the same
  throughput, but the limit settles at about 4× capacity.
- **Rate limits need pacing, not concurrency control.** At 2 ms latency even one-at-a-time
  exceeds 300 requests/s. AIMD reaches its floor and the retry budget fails the run (about 17%
  of requests got a 429). Pacing finishes in 7.35 s with zero 429s.
- **CPU-bound:** AIMD rises to 56–64 and is marginally the fastest. There was no harmful latency
  cut, because the 1 ms floor suppressed sub-millisecond noise.

### C. Combined
| Scenario | Variant | Median s | Requests/record |
|---|---|---:|---:|
| 10k records, 10 ms | B1 fixed 64 | 3.921 | 2.002 |
| | B1 fixed 64 + sharing | **2.212** | 1.007 |
| | B2 AIMD + sharing | 2.427 | 1.007 |
| 1k records, capacity 8, rejecting | B1 fixed 8 | 3.043 | 2.003 |
| | B1 fixed 8 + sharing | **1.658** | 1.051 |
| | B2 AIMD + sharing | 2.596 | 1.082 |

Sharing is the dominant gain once concurrency is right: 1.8× faster at 10k records, and half
the requests. When the capacity is known, a fixed setting at that capacity remains best. AIMD
pays for discovering it.

### Defects these benchmarks found (all fixed, each with a test)
1. The retry budget floor of 10 failed runs on a single burst at concurrency above 10. It is now
   ≥ ceiling + 1 (ADR 0006).
2. The latency detector produced false congestion under jitter (v0), multiple cuts per event and
   a slow ramp (v1), and missed gradual queue growth (v1). See ADR 0007.
3. A writer on the event loop would look like server congestion. Writes now run on a worker
   thread (test + mutant).

---

## Phase 2: B1 bounded parallel vs B0 sequential

**Environment:** as in Phase 1 below (same machine, CPython 3.13.3, aiohttp 3.14.5, generator v1,
seed 1, page size 500). Measured 2026-12-05. B0 and B1 are the same engine:
- B0 = `concurrency 1, window 1`;
- B1 = `concurrency N, window 4N`.

Within each repetition, concurrency levels are interleaved. **Every completed run matched the
reference digest and the simulator's request counts.** Failed runs are reported as failures.
"Measured latency" is the simulator's own record of the delay it injected.

### 1. Latency-bound workload: concurrency pays off almost linearly, until the client CPU limits it
1,000 records, 5 runs each (`phase2-latency-sweep.json`).

| Latency (measured) | Concurrency | Median s | Min–max s | Records/s | Speed-up vs B0 | Peak RSS MiB |
|---|---:|---:|---|---:|---:|---:|
| 2 ms (2.2–2.8) | 1 (B0) | 7.058 | 7.041–7.134 | 142 | 1.0× | 42.5 |
| | 4 | 1.677 | 1.672–1.683 | 596 | 4.2× | 42.8 |
| | 16 | 0.428 | 0.387–0.433 | 2,338 | 16.5× | 43.0 |
| | 64 | 0.279 | 0.269–0.288 | 3,580 | 25.3× | 46.5 |
| 10 ms (10.6–10.8) | 1 (B0) | 24.731 | 24.690–24.849 | 40 | 1.0× | 42.5 |
| | 4 | 6.007 | 5.940–6.020 | 166 | 4.1× | 42.8 |
| | 16 | 1.504 | 1.488–1.530 | 665 | 16.4× | 43.0 |
| | 64 | 0.455 | 0.431–0.460 | 2,197 | 54.4× | 46.4 |

- **Scaling:** speed-up tracks concurrency while latency dominates. At 2 ms it flattens between 16
  and 64 (16.5× → 25.3×). Each record then costs about 0.3 ms of Python CPU across the two
  processes, so the CPU, not latency, becomes the limit.
- **Slightly better than linear at concurrency 4:** B1 also overlaps the next page request and the
  CSV writes with fetching, which B0 does not.
- **At larger scale:** 10,000 records at 10 ms took 14.68 s at concurrency 16 and 3.92 s at
  concurrency 64, about 2,550 records/s (`phase2-10k-latency.json`, 3 runs). B0 was not run at
  this size. Extrapolating 10× from the 1k result (calculated, not measured) gives about 247 s.

### 2. CPU-bound workload: concurrency helps only about 2×
10,000 records, no simulated latency, 5 runs each (`phase2-cpu-bound.json`).

| Concurrency | Median s | Min–max s | Records/s | Speed-up |
|---:|---:|---|---:|---:|
| 1 (B0) | 5.703 | 5.641–6.009 | 1,754 | 1.0× |
| 4 | 3.023 | 2.992–3.043 | 3,308 | 1.9× |
| 16 | 2.514 | 2.490–2.546 | 3,979 | 2.3× |

With nothing to wait on, the only parallelism available is the client process and the simulator
process running on two different cores. Each is a single-threaded Python event loop, so about 2×
is the ceiling. This is a property of the test bed, not of a real API. Here, adding concurrency
beyond about 4 buys little.

*Measurement caveat:* the simulator's "peak in-flight" counter reads 1 in this scenario, because
with zero latency its handlers never yield, so requests are served strictly one at a time. That
counter is only meaningful when latency is greater than 0.

### 3. Bounded server capacity, queueing: concurrency above capacity only adds latency
1,000 records, 10 ms latency, the server serves at most 8 requests at once and queues the rest
(`phase2-capacity-queue.json`, 3 runs each).

| Concurrency | Median s | Records/s | Detail request p50 / p99 ms | Scheduler wait p50 ms |
|---:|---:|---:|---|---:|
| 4 | 6.063 | 165 | 12.7 / 14.0 | 78 |
| 8 | 2.966 | 337 | 11.6 / 14.0 | 71 |
| 16 | 3.034 | 330 | 24.8 / 36.3 | 152 |
| 64 | 3.037 | 329 | 94.1 / 103.5 | 575 |

Above capacity, throughput stays flat, but each request now waits in the server's queue. This is
Little's law at work: requests in the system = arrival rate × time in system. An 8× higher
concurrency gives an 8× longer detail latency and no gain in throughput.

### 4. Bounded server capacity, rejecting: fixed over-concurrency fails (negative result)
Same as 3, but requests beyond capacity get an immediate 503 (`phase2-capacity-reject.json`).

| Concurrency | Outcome (3 runs) | Retries | Server rejections |
|---:|---|---|---|
| 4 | 3 succeeded, 6.03 s | 0 | 0 |
| 8 | 3 succeeded, 3.07 s | 1 per run | 1 per run. The pagination request is the 9th concurrent request |
| 16 | **1 succeeded (6.99 s, 2.3× slower than 8), 2 failed** | 205 in the successful run | 64–205 |
| 64 | **3 failed**, each after only about 80 requests | n/a | 65–74 |

The failures are the retry budget working as designed (ADR 0006): `gave up after 1 attempt(s):
retry_budget`. With concurrency 64, about 56 of the first 64 requests are rejected at once, which
exceeds the budget of 10 + 10% of attempts. Without a budget, each run would have kept sending up
to 4× its requests to a server that is already saturated. In every failed run the previous output
was preserved (strict mode).

**The conclusion is that a fixed concurrency setting is either too slow or fails against
rejecting servers, and it has to be tuned for each server. This is the measured motivation for
adaptive concurrency in Phase 3.** Phase 3 will be judged against this table and against the best
fixed setting (concurrency 8).

### 5. Memory stays bounded
| Scenario | Peak RSS MiB |
|---|---:|
| 50k records, B0 vs concurrency 16 (`phase2-50k-memory.json`) | 48.1 vs 48.6 |
| 1k vs 10k records at concurrency 64 | 46.4 vs 47.7 |
| 1k records, concurrency 1 → 64 | 42.5 → 46.5 |

Memory grows with **concurrency**, at about 4 MiB for 64 connections and a window of 256 tasks.
With dataset size it grows only through the documented duplicate-detection id set (about 120 B
per record). The window bound itself is proven exactly by
`test_window_bounds_work_when_head_of_line_is_blocked`.

### 6. Overhead of the new pipeline in B0 (negative result)
B0 on the Phase 2 engine, compared with B0 on the Phase 1 engine:

| Case | Phase 2 engine | Phase 1 engine |
|---|---|---|
| 10k records, no latency | 5.703 s (5.641–6.009) | 5.495 s (5.407–5.608) |
| 50k records, no latency | 29.40 s | 27.65 s |
| Latency-bound runs | within ±1% | |

The CPU-bound slowdown is **+4–6%**. The likely cause is one asyncio task plus a wait per record.
Caveat: the Phase 1 engine no longer exists to re-run, because there is no version control, so
day-to-day variation of the machine cannot be fully excluded. The 10k ranges do not overlap,
though.

### 7. ADR 0001 spike: thread pool vs asyncio (component benchmark, no engine)
1,000 records (2,000 GETs), 3 runs each, no output written (`phase2-spike-threads-vs-asyncio.json`).

| Latency | Concurrency | asyncio + aiohttp: wall s / client CPU s | threads + http.client: wall s / client CPU s |
|---|---:|---|---|
| 0 | 1 | 0.423 / 0.234 | **0.398** / 0.203 |
| 0 | 16 | **0.183** / 0.188 | 0.198 / 0.219 |
| 0 | 64 | **0.185** / 0.172 | 0.208 / 0.281 |
| 10 ms | 1 | 22.97 / 0.797 | 22.86 / 0.656 |
| 10 ms | 16 | 1.551 / 0.297 | 1.544 / 0.406 |
| 10 ms | 64 | 0.403 / 0.172 | 0.397 / 0.234 |

Throughput is a wash: the two are within about 10%, either way round. Threads are slightly faster
when sequential. asyncio uses 25–40% less client CPU at concurrency 16–64. **The performance data
does not decide ADR 0001.** The decision rests on cancellation, which the tests show is clean and
prompt (`test_failure_aborts_fast...`, `test_external_cancellation_is_clean`), and on the
primitives needed for Phase 3. A blocking socket read in a thread cannot be cancelled.

---

## Phase 1: B0 sequential baseline

**Environment:** Windows 11 (10.0.26200), Intel 64 Family 6 Model 186, 20 logical CPUs, CPython
3.13.3, aiohttp 3.14.5, generator v1, seed 1, 50 linked resources, 200-byte descriptions,
page size 500. Client and simulator are separate processes on the same machine and talk over
loopback. Latency is **simulated** by the server. Run on 2026-12-04 on a desktop with no other
deliberate load.

**Validity:** every run listed below matched the reference digest, and its client request counts
equalled the simulator's counters (`all_runs_valid: true`).

| Records | Simulated latency (configured → measured mean) | Runs | Median s | Min–max s | Records/s | Requests/record | ms per request | Peak RSS (MiB) | Detail request p50 / p99 ms |
|---:|---|---:|---:|---|---:|---:|---:|---:|---|
| 1,000 | none | 5 | 0.564 | 0.553–0.586 | 1,773 | 2.002 | 0.28 | 42.2 | 0.26 / 0.45 |
| 10,000 | none | 5 | 5.495 | 5.407–5.608 | 1,820 | 2.002 | 0.27 | 44.0 | 0.26 / 0.50 |
| 50,000 | none | 3 | 27.654 | 27.646–27.915 | 1,808 | 2.002 | 0.28 | 48.0 | 0.26 / 0.50 |
| 1,000 | 2 ms → 2.76 ms | 5 | 7.078 | 6.990–7.200 | 141 | 2.002 | 3.54 | 42.2 | 3.35 / 5.39 |
| 1,000 | 10 ms → 10.77 ms | 5 | 24.865 | 24.629–24.932 | 40 | 2.002 | 12.42 | 42.2 | 12.72 / 15.39 |

"ms per request" is calculated as median wall time divided by total requests. Per-request
percentiles come from about 1,000–50,000 samples per run. With n ≤ 5 runs, no percentiles of
run time are reported.

## What the baseline shows

- **Linear scaling.** Throughput stays at about 1,800 records/s from 1k to 50k. Per-record cost is
  constant, so there is no superlinear behaviour in validation, writing or verification.
- **Sequential is latency-bound.** Run time ≈ requests × (per-request latency + ~0.3–1.6 ms of
  overhead). At 10 ms, B0 manages 40 records/s. *Calculated, not measured:* 300k records at that
  latency would take about 2 hours. This is the bottleneck that bounded concurrency (B1, Phase 2)
  targets.
- **Redundant linked-resource requests.** Half the requests (one per record) fetch a linked
  resource, yet the 1k dataset references only 48 distinct resources, and the top 5 account for
  47% of references. *Calculated upper bound for Phase 3 caching:* about 1.05 requests/record
  instead of 2.002. That roughly halves request volume, and the measured benefit will be reported
  separately from the concurrency gain.
- **Memory.** Peak RSS grows by about 6 MiB from 1k to 50k records, roughly 120 bytes per record.
  This matches the documented O(unique ids) duplicate-detection set. All other structures are
  bounded.
- **Where the time goes at zero latency** is not profiled yet. Both processes are CPython on one
  machine, so this number measures Python HTTP overhead on loopback, not a network.

## Negative result: simulated latency was inflated on Windows (fixed)

The first latency runs (kept as `benchmarks/results/INVALID-phase1-b0-latency-timer-quantized.json`)
configured 2 ms and 10 ms, but the client observed median detail latencies of **11.6 ms and
20.5 ms**. The default Windows timer granularity (~15.6 ms) quantizes `asyncio.sleep`. Had the
latency been taken from configuration, every later speed-up claim at "2 ms" would have been
inflated.

Fix: the simulator requests 1 ms timer resolution (`timeBeginPeriod(1)`) on Windows when latency
is enabled. It also **measures the delay it actually injects** and reports it in `/_sim/stats`,
and every benchmark run records that value. After the fix, injected delay is the configured value
+0.7–0.8 ms (mean). Remaining limits: sleep precision on other OSes is untested, and on Python
before 3.13 asyncio's own Windows clock resolution may differ. The measured value is what counts.

## Not yet measured
B1–B6, ablations, change-rate scenarios, server-capacity limits, 100k+ scales, Linux. See the
roadmap.
