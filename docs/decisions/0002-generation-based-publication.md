# ADR 0002: Generation directories with a single CURRENT pointer

Status: accepted, implemented (Phase 1).

## Problem
A failed or interrupted export must never replace the last valid output. Later phases add a
persistent cache and a manifest that must stay consistent with the published output. Several
files must therefore change together.

## Constraints
- Cross-platform (Windows and POSIX) with the standard library only.
- Consumers read plain files (CSV).
- Survive hard process crashes, not only exceptions.

## Alternatives
| Option | Why not / why |
|---|---|
| Write the CSV in place | Readers see partial files. A crash destroys the old output |
| Temp file + `os.replace` for the CSV only | Atomic for **one** file. The manifest and (later) the cache would be replaced separately, so a crash in between yields a mismatched set |
| Symlink swap (`latest -> gen-N`) | Atomic on POSIX, but creating symlinks on Windows needs Developer Mode or admin rights |
| SQLite as the output store | Transactional, but the product output is files for other tools |
| **Generation directory + pointer file** | Everything for one run lives in an immutable directory. One `os.replace` of a small pointer file is the commit |

## Decision
`staging/<gen>` → validate → manifest → rename to `generations/<gen>` → replace `CURRENT`.
Generation ids are monotonic sequence numbers (`g00000001`), not timestamps, so ordering does not
depend on clock correctness. Anything newer than `CURRENT` at startup was never committed and is
deleted. Exclusive OS file locks (released by the OS when a process dies) prevent concurrent writers.

## Tradeoffs
- Consumers must resolve `CURRENT`. There is no fixed `out/records.csv` path. A convenience copy
  could be added (temp file + replace after the commit), but it would be a second, non-atomic
  view, so it is deferred until someone needs it.
- Retention deletes old generations, so a slow reader can lose its directory after
  `keep_generations` commits.
- Windows: directory renames are not fsync-able, so power-loss durability is weaker (FAILURE_MODEL.md).

## Evidence
- The crash matrix covers 7 points with real `os._exit` crashes, followed by a recovery run:
  `tests/fault_injection/test_crash_points.py` (7/7 pass on Windows, Python 3.13 and 3.14).
- Six failure scenarios over real HTTP preserve the previous generation byte for byte
  (`test_failed_export_preserves_previous_generation`).

## Remaining work
Cache-to-generation binding (Phase 4) must follow the same rule: state not tied to a committed
generation is never trusted.
