# Failure model and publication guarantees

## Guarantees (strict mode)

1. **No invalid publication.** A generation becomes visible only if traversal completed, all
   consistency and identity invariants held, and the staged CSV was re-read and verified (header,
   row shape, row count equal to the processed count). Its SHA-256 is then recorded in the manifest.
2. **Previous output preserved.** No failure before the commit point changes `CURRENT`, and no
   failure changes the files of the committed generation.
3. **Single commit point.** `CURRENT` is replaced with `os.replace` after the generation directory
   is complete. Readers that resolve `CURRENT` first see either the old generation or the new one.
   They never see a mix.
4. **Crash recovery.** After a crash at any point, the next run (under the lock) deletes staging
   directories, uncommitted generations and `CURRENT.tmp`, then proceeds normally.
5. **Single writer.** An OS-level lock on `<out>/.lock` (`msvcrt.locking` on Windows, `flock`
   elsewhere) rejects concurrent writers with exit code 5. The OS releases it when the process
   dies, so a stale lock cannot block recovery.
6. **Tamper and bit-rot detection.** `ingestflux validate <out>` re-hashes the committed output
   against its manifest.

## Crash matrix (tested with real process termination)

`tests/fault_injection/test_crash_points.py` runs the CLI as a child process with
`INGESTFLUX_TEST_CRASH_AT=<point>`. The process calls `os._exit(86)` at that point, so no
`finally` blocks or cleanup run. The test then asserts the on-disk state and that a normal run
recovers.

| Crash point | `CURRENT` afterwards | Debris removed by next run |
|---|---|---|
| `mid_stream` (after the first row is written) | previous | staging dir |
| `staged` (after traversal, before validation) | previous | staging dir |
| `validated` (after validation, before manifest) | previous | staging dir |
| `before_rename` (manifest written) | previous | staging dir |
| `before_commit` (generation renamed, `CURRENT` not yet replaced) | previous | uncommitted generation |
| `after_commit` | **new** | nothing (old generation pruned by retention) |
| `during_cleanup` | **new** | leftover old generation pruned |

Every row also runs `validate`, both after the crash and after recovery.

## Atomic visibility vs durability

| Platform | Atomic visibility of `CURRENT` | Crash (process) safety | Power-loss durability |
|---|---|---|---|
| Linux/macOS, local FS | `rename(2)` is atomic | yes | Files and directories are fsynced before and after the commit. A committed generation survives power loss if the filesystem honours fsync. Not tested by power-cutting hardware |
| Windows, NTFS | `os.replace` → `MoveFileExW(MOVEFILE_REPLACE_EXISTING)`. Atomic in practice on NTFS, but **not formally documented as atomic** by Microsoft | yes (tested) | Files are fsynced. **Directory metadata cannot be fsynced** from Python on Windows, so after power loss the last commit may roll back. If `CURRENT` names a generation whose manifest is missing, IngestFlux fails loudly (`PublicationError`) and does not guess |
| Network filesystems (SMB/NFS) | not guaranteed | locks may be advisory or unreliable | **unsupported** |

## Output and cache association (G19)

The persistent cache is `generations/<gen>/cache.sqlite`. It is written in staging and
published by the same `CURRENT` replace as the CSV, with its SHA-256 and identity in the same
manifest. Every crash point in the matrix above therefore applies to it unchanged: a crash
before commit discards it together with the staged CSV. A later run reads only the cache of the
committed generation, and only if its checksum and identity match (ADR 0010). `validate` also
re-hashes the cache.

## Multi-resource transactions

Replacing two files separately is not atomic. IngestFlux avoids the problem by never replacing
individual files: a generation directory contains everything (CSV and manifest), and the single
`CURRENT` replace switches all of it at once.

The persistent cache follows the same rule: it lives inside the generation directory (see above).

## Known residual risks

- Retention cleanup may fail on Windows while a reader has an old generation's file open. The
  error is ignored and cleanup is retried on the next run.
- A reader that holds an old generation path for longer than `keep_generations` commits can find
  it deleted.
- Transient errors are retried within the bounds of ADR 0006: attempts, a run retry budget,
  a Retry-After cap and the run deadline. A record that still fails, fails the whole strict run,
  and the previous output is preserved.
- Cancellation: on any failure, deadline or external cancel, every in-flight fetch task is
  cancelled and awaited before `export()` returns. No background work survives a run (tested).
- The staged CSV is closed and the staging directory deleted on every non-crash failure path.
  Crash leftovers are removed by the next run.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | success |
| 1 | unexpected error (bug) |
| 2 | configuration or usage error |
| 3 | source error (transport, HTTP status, malformed response, auth, retries exhausted, run deadline exceeded) |
| 4 | integrity or consistency violation |
| 5 | publication error or output directory locked |
| 86 | test-only crash hook (`INGESTFLUX_TEST_CRASH_AT`) |
| 130 | interrupted (Ctrl-C) |
