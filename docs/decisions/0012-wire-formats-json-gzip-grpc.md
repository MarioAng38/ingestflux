# ADR 0012: Wire formats: JSON, JSON + gzip, gRPC (toggle and discovery)

Status: accepted, implemented (owner request 2026-12-05). Measured on the simulator; no real API
offering gRPC has been tested.

## Problem
The owner asked for three things:
- test gRPC and gzip-compressed JSON against plain JSON;
- make the wire format a toggle;
- include it in discovery (`ingestflux tune`).

The comparison is only meaningful if everything else stays identical: data, engine, retries,
concurrency, sharing and correctness checks.

## Decision
- **Toggle:** `source.wire = auto | json | json-gzip | grpc` (default `auto`).
  - `auto` uses a fresh tuned wire for this source, otherwise `json`.
  - An explicit value must be one the adapter offers (`adapter.wires`).
  - `grpc` also needs `source.grpc_target` and the optional extra `ingestflux[grpc]`
    (grpcio 1.86, Apache-2.0; protobuf 7.36, BSD-3-Clause). The core stays aiohttp-only.
- **JSON / JSON + gzip:**
  - The client sends `Accept-Encoding: identity` or `gzip` explicitly; aiohttp would otherwise
    advertise gzip, deflate and br. The simulator compresses on request at `--gzip-level` (6).
  - The client disables aiohttp's automatic decompression and gunzips itself. That yields exact
    wire bytes and an explicit output cap (`http.max_response_bytes` applies *after*
    decompression).
  - Unsupported encodings are refused. A gzip body is decoded even when it wasn't requested.
- **gRPC** (`wire_grpc.py`):
  - Unary calls over one HTTP/2 channel, through the same `RetryingClient` base as REST: bounded
    retries and budget, pacing, AIMD observer, single-flight and cache. gRPC's own retries are
    disabled, so there is exactly one retry policy.
  - Status codes map to the HTTP statuses the policies already understand: `UNAVAILABLE`→503,
    `RESOURCE_EXHAUSTED`→429, `DEADLINE_EXCEEDED`→timeout, `NOT_FOUND`→404,
    `PERMISSION_DENIED`→403. `Retry-After` comes from trailing metadata (a simulator convention).
  - Responses are received as raw bytes and decoded by us. grpc.aio **swallows deserializer
    exceptions and returns `None`**; a test found this.
  - Plaintext is allowed only to loopback with the local-test switch; anything else uses TLS.
  - The message cap is `grpc.max_receive_message_length = http.max_response_bytes`.
- **Simulator:** one protocol-independent core (admission, data, faults, counters) with REST
  and gRPC front ends. It records per-route wire bytes and its own CPU seconds. An optional shared
  bandwidth-limited link (`--bandwidth-mbps`) models a slow network, because on loopback bytes
  are free.
- **Incremental cache:** the dependency keys differ (URL vs `grpc:resource:<id>`), so the cache
  identity includes the *wire family*. `json` and `json-gzip` share a cache; switching to or from
  gRPC means a cold run.
- **Discovery:** `tune` stage 2 compares the offered wires at the chosen concurrency. Among
  acceptable wires within 5% of the best throughput, it picks the one with the **fewest bytes
  per record**: when speed is a tie, fewer bytes costs less on any real network.

## Results (`benchmarks/results/wire-*.json`)
Setup: same engine and fixed concurrency per scenario, sharing on, the three wires interleaved.
**Every run produced the reference output and reconciled request counts.** CPU figures are
process CPU seconds: the client from the manifest, the server as measured by the simulator.

| Scenario | Wire | Median | Bytes/record (server-counted) | CPU client / server |
|---|---|---:|---:|---:|
| **W1** latency-bound: 2k records, 10 ms, conc 64 | json | **0.513 s** | 545 | 0.44 / 0.39 s |
| | json-gzip | 0.539 s (+5%) | 311 (−43%) | 0.44 / 0.41 s |
| | grpc | 0.720 s (+40%) | 328 (−40%) | 0.66 / 0.81 s |
| **W2** CPU-bound: 10k records, 0 ms, conc 16 | json | **1.770 s** | 544 | 1.61 / 1.42 s |
| | json-gzip | 1.933 s (+9%) | 310 | 1.86 / 1.77 s |
| | grpc | 2.829 s (+60%) | 328 | 3.13 / **4.34 s** |
| **W3** 20 Mbit/s link, small records | json | 0.596 s | 545 | |
| | json-gzip | **0.561 s** (−6%) | 311 | |
| | grpc | 0.764 s (+28%) | 328 | |
| **W4** 20 Mbit/s link, large records (2 KB text) | json | 2.023 s (link-bound) | 2,345 | |
| | json-gzip | **0.875 s (2.3× faster)** | 707 (−70%) | |
| | grpc | 1.887 s (−7%) | 2,128 (−9%) | |
| **W5** loopback, large records | json | **0.734 s** | 2,345 | |
| | json-gzip | 0.826 s (+13%) | 707 | |
| | grpc | 0.976 s (+33%) | 2,128 | |

Discovery (`wire-T*.json`):
- **20 Mbit/s with large records:** chose concurrency 64 + `json-gzip`. The export took 1.23 s,
  against 2.28 s for AIMD with plain JSON (1.85×).
- **CPU-bound:** chose `json`, which is correct for the wire. It chose concurrency 4, which is the
  known Phase 3 weakness of short trials on CPU-bound work: 3.19 s against 2.61 s for AIMD.

## Pros and cons, as measured here
**JSON (plain)**
- \+ Lowest CPU per request on both sides and the fastest whenever bandwidth is free (W1, W2, W5).
- \+ Universal; every REST API speaks it, and it can be debugged with curl.
- − Largest on the wire: field names repeat in every record, numbers are text.

**JSON + gzip**
- \+ **The biggest win of the three when bandwidth matters.** 43% fewer bytes on small structured
  records; 70% fewer on text-heavy ones, which made it 2.3× faster over a 20 Mbit/s link (W4).
- \+ Same API, same tooling. A header and a server switch; almost every HTTP server supports it.
- − Costs CPU on both ends: +5–13% wall time on loopback, +15–25% CPU (W2).
- − Decompression is an attack surface (bombs). It is handled here with an explicit output cap,
  and a test with a gzip bomb proves it.

**gRPC (protobuf over HTTP/2)**
- \+ Compact binary *structure*: 40% fewer bytes than JSON on small structured records, close to
  gzip, without spending compression CPU on the wire format.
- \+ A typed schema with presence (`optional`), status codes, deadlines, and one multiplexed
  connection. Valuable for service-to-service APIs.
- − **Slower than plain JSON in four of five scenarios (+28% to +60% wall time).** The exception
  is W4 (link-bound, large text), where it beat plain JSON by 7% but was still 2.2× slower than
  gzip. It used 1.5–3× more CPU per request on both client and server, coming from the Python
  grpcio stack (aio layer, per-call objects). The comparison is against aiohttp's lean HTTP/1.1 path with
  keep-alive. It is not a statement about gRPC in Go, C++ or Java.
- − Protobuf barely shrinks text: −9% on text-heavy records (W4), where gzip gave −70%. gRPC's
  message compression could close that gap, but it was **not evaluated**.
- − Needs a gRPC endpoint. None of the planned real sources (GitHub REST, IBM ETM) offer one.
  Also adds about 4–8 MiB of resident memory and a native dependency.
- − Debugging needs grpcurl or reflection; HTTP caching and conditional requests do not apply.

## Limitations of the measurement
- **Headers are not counted** by the bandwidth model, only bodies. HTTP/1.1 response headers here
  are about 150–200 bytes per response, while gRPC/HTTP-2 headers are HPACK-compressed to a few
  bytes. Counting headers would add roughly 25–35% to the byte count of the small-record JSON
  variants, which would narrow, and possibly reverse, gRPC's loss in W3. This is an estimate, not
  a measurement.
- Client and server share one machine; their CPU competes with each other.
- Only Python implementations were tested, on both sides. gzip level 6 throughout. One-way
  bodies only; request bodies are negligible (GETs and tiny protobuf requests).
- No TLS. TLS adds per-connection cost that favours fewer connections (gRPC) on real networks.

## Recommendation
- Use **`auto`** and let `tune` decide per source.
- If tuning is not possible: use **`json`** on fast or local networks, and **`json-gzip`** on
  constrained links or for text-heavy records.
- Use **`grpc`** only where the source's gRPC API is the primary or only interface, or where
  bandwidth is constrained *and* gRPC message compression is enabled and measured. On the Python
  client, the measurements here do not support gRPC for speed.

## Evidence
- `tests/integration/test_wire_formats.py`: on each of the three wires, reference output,
  reconciled requests and **exactly reconciled wire bytes** (client = server). Also: identical
  failure semantics (flaky, 404, 403, malformed), snapshot restart and parallel pages, AIMD and
  single-flight over gRPC, incremental reuse over gRPC, and that a wire-family switch makes the
  cache cold.
- `tests/unit/test_transport.py`: gzip bomb, chunked body, unsupported encoding, and a gzip body
  sent although not requested.
- `tests/integration/test_tune_command.py`: wire comparison on a bandwidth-limited link; auto
  mode then uses the winner. Unit tests cover `choose_wire`.
- Mutants for wire behaviour are in the full mutation run (ROADMAP).
