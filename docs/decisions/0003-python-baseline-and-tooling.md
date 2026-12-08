# ADR 0003: Python 3.11+ baseline, stdlib-first, minimal tooling

Status: accepted (Phase 0).

## Problem
Choose the supported interpreter range and the development toolchain for a new open-source project.

## Facts (checked 2026-12-04, python devguide "Status of Python versions")
3.10 reached end of life on 2026-10-01. 3.11 gets security fixes until 2027-10. 3.14 and 3.15
(released 2026-10-09) are in bugfix. Supported versions are therefore 3.11–3.15.

## Decision
- `requires-python = ">=3.11"`. This gives `tomllib`, `asyncio.TaskGroup`/`timeout`, and
  `ExceptionGroup`. Python 3.6 compatibility is not a requirement.
- **Standard library first:** `argparse` for the CLI, `tomllib` and dataclasses with explicit
  validation for configuration, `csv`, `hashlib`, `sqlite3` (Phase 4). The only runtime dependency
  is `aiohttp` (ADR 0001).
- Dev tools: **ruff** (lint and format, replacing flake8, black and isort), **mypy --strict**
  (pip-installable, unlike pyright, which needs Node), **pytest** without pytest-asyncio (tests
  call `asyncio.run`; one fewer plugin). **hypothesis** is added in Phase 6 for property tests
  (MPL-2.0, dev-only). **pip-audit** runs in CI for vulnerability checks.

## Rejected
- pydantic for config: about 30 lines of explicit validation cover the need, without the
  dependency.
- click or typer: argparse is enough for a handful of subcommands.

## Evidence
The suite passes on 3.13 and 3.14 locally. 3.11, 3.12 and 3.15 are covered only by the
CI matrix, which has not run yet (see RELEASE_CHECKLIST.md). The dataset generator is pinned by
digest on 3.13 and 3.14. Python's `random` algorithms with `str` seeds are stable across versions,
and the pin will detect it if they are not.
