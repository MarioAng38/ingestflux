# Threat model

## Scope and trust boundaries

| Input | Trust | Why |
|---|---|---|
| Configuration file, CLI flags, environment | Trusted operator, but validated | Typos and unsafe settings (plain HTTP, credentials in URLs) are rejected early |
| Remote API responses: bodies, headers, **embedded links** | **Untrusted** | A compromised or buggy API, or an on-path attacker on plain HTTP |
| Output directory | Trusted location, shared with readers | Readers must never see partial output |
| Credentials *(none in Phase 1; GitHub token in Phase 5)* | Secret | Only taken from environment variables, never logged |

Out of scope: a malicious local user who can write to the output directory or the virtual
environment, a compromised Python interpreter, and dependency supply-chain attacks. For the last,
dependency auditing is planned in CI, but it is a mitigation and not a guarantee.

## Controls and their evidence

| Threat | Control | Status / evidence |
|---|---|---|
| SSRF through API-provided links | Every request URL must have the same scheme, host and port as `base_url` (`Http.check_url`) | implemented; `test_cross_origin_links_are_refused` |
| Credential forwarding on redirect | Redirects are never followed; a 3xx is an error | implemented; `/redirect` case in `test_failures_are_classified` |
| Plaintext or credential leakage via config | Plain HTTP is allowed only for loopback hosts with `allow_insecure_loopback = true`. Userinfo, query and fragment in `base_url` are rejected | implemented; `test_base_url_policy` |
| Implicit proxy or netrc credentials | `trust_env=False` on the session | implemented (configuration, no dedicated test) |
| Unbounded responses and decompression bombs | Raw body is capped as read. gzip is decoded by IngestFlux with a hard output cap (`http.max_response_bytes`), never by the library. Content-Length is pre-checked. Unsupported Content-Encodings are refused. gRPC: `grpc.max_receive_message_length` uses the same cap | implemented; `/big`, `/gzip-bomb`, `/chunked`, `/brotli` cases |
| gRPC transport security | Plaintext channels only to loopback with `allow_insecure_loopback`; otherwise TLS with the platform trust store. gRPC's own retries are disabled (one bounded policy). Responses are decoded by IngestFlux, so malformed messages become errors, not `None` | implemented; `test_grpc_needs_a_target_and_respects_the_loopback_rule`, malformed-record case over gRPC |
| Malformed or deeply nested JSON | `ValueError` and `RecursionError` are mapped to `MalformedResponse`. Fields are read through `field_of` with type checks | implemented; `/deep`, malformed-record test |
| Path traversal through record ids | Ids are URL-quoted with `safe=''` before being placed in paths. Output filenames are fixed and never derived from data | implemented; no dedicated test yet *(Phase 6)* |
| Spreadsheet formula injection | String cells starting with `= + - @ TAB CR` get a `'` prefix by default (`output.formula_escape`) | implemented; `test_cell`, reference digest |
| Log injection and secret leakage in errors | Errors print redacted URLs (no userinfo, query or fragment), never record contents | implemented; `test_redact_strips_secrets` |
| Concurrent output corruption | OS file lock and generation-based publication | implemented; `test_concurrent_writer_is_rejected`, crash matrix |
| Infinite pagination loops | `source.max_pages`, contiguous page-number check | implemented |
| Resource exhaustion from concurrency | Concurrent fetches ≤ `run.concurrency`; unwritten records ≤ `run.window`; connection pool ≤ concurrency + 1 | implemented; `tests/concurrency/test_pipeline.py` |
| Uncontrolled retries and retry storms | Bounded per request (`max_attempts`), per run (retry budget ∝ traffic), by a Retry-After cap, and by `run.deadline_s`. 4xx, auth errors and malformed data are never retried | implemented; `test_concurrent_export.py`, ADR 0006 |
| XML external entities and entity expansion | *(Phase 5, RQM adapter)*: parser with DTDs and entities disabled | planned |
| Cache poisoning and cross-auth contamination (in-run cache) | Key = (origin, exact URL, SHA-256 fingerprint of all session headers). Callers get deep copies, so one caller cannot alter another's view. Failures are never cached | implemented; `test_cache_identity_separates_auth_scopes`, `test_callers_get_private_copies` |
| Persistent cache poisoning, corruption or cross-source reuse | The cache lives inside the committed generation. Its SHA-256 and identity (source, adapter, mapping version, columns, output options) are verified before any use; otherwise the run is cold. Dependency URLs read back from it still pass the same-origin check | implemented; `test_corrupted_cache_is_never_trusted`, `test_cache_copied_from_another_generation_is_rejected`, `test_incompatible_cache_is_ignored` |
| Private-network access by DNS rebinding | Not addressed. The origin check is by hostname, so a hostname that resolves to a private address is allowed. Acceptable because `base_url` is operator-trusted and links cannot change host | residual risk |

## Residual risks

- TLS verification uses aiohttp's default, Python's default SSL context with the platform trust
  store. Certificate pinning is not offered. No HTTPS source has been exercised yet: the only
  Phase 1 source is the loopback simulator.
- A trusted-but-wrong `base_url` is trusted. IngestFlux protects against the API, not against its
  operator.
- IngestFlux is not "secure" in a general sense. The list above is complete for Phase 4 and the wire formats, and
  anything not on it is unaddressed.
