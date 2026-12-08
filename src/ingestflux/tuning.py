"""Concurrency discovery (``ingestflux tune``, ADR 0009).

Runs short, non-publishing trial exports up a ladder of fixed concurrency values, stops when more
concurrency stops paying (or starts causing failures/retries), and keeps the *smallest* setting
whose throughput is within ``NEAR_BEST`` of the best - the cheapest setting that is nearly as fast,
which also leaves headroom on the server. A second stage compares the wire formats the source
offers (ADR 0012) at the chosen concurrency. The result is saved per source in
``<output.directory>/tuning.json``; ``run.adaptive = auto`` (the default) uses it while fresh.
"""

from __future__ import annotations

import json
import os
import statistics
import time
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

TUNING_FILE = "tuning.json"
DEFAULT_CANDIDATES = (1, 2, 4, 8, 16, 32, 64)
GAIN = 1.05  # a step must improve throughput by >= 5% to keep climbing
NEAR_BEST = 0.95  # choose the smallest candidate within 5% of the best
MAX_RETRY_RATE = 0.01  # a candidate needing retries on > 1% of requests overloads the source

Probe = Callable[[int, int], Awaitable[dict[str, Any]]]


def acceptable(c: dict[str, Any]) -> bool:
    return bool(c["failures"] == 0 and c["retry_rate"] <= MAX_RETRY_RATE and c["records_per_s"] > 0)


def choose(candidates: Sequence[dict[str, Any]]) -> int | None:
    ok = [c for c in candidates if acceptable(c)]
    if not ok:
        return None
    best = max(c["records_per_s"] for c in ok)
    return int(min(c["concurrency"] for c in ok if c["records_per_s"] >= NEAR_BEST * best))


async def discover(
    probe: Probe,
    *,
    candidates: Sequence[int],
    sample: int,
    trials: int,
    progress: Callable[[dict[str, Any]], None] = lambda c: None,
) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    best = 0.0
    for conc in candidates:
        # Enough records that the trial is not dominated by ramp-up at this concurrency.
        n = max(sample, 8 * conc)
        runs = [await probe(conc, n) for _ in range(trials)]
        agg = {
            "concurrency": conc,
            "records_per_trial": n,
            "records_per_s": statistics.median(r["records_per_s"] for r in runs),
            "failures": sum(r["error"] is not None for r in runs),
            "retry_rate": max(r["retry_rate"] for r in runs),
            "requests": sum(r["requests"] for r in runs),
            "errors": [r["error"] for r in runs if r["error"]],
        }
        results.append(agg)
        progress(agg)
        if not acceptable(agg):
            break  # past what the source tolerates
        if agg["records_per_s"] < GAIN * best:
            break  # past the knee: more concurrency no longer pays
        best = max(best, agg["records_per_s"])
    return {
        "chosen": choose(results),
        "candidates": results,
        "requests_used": sum(c["requests"] for c in results),
    }


def save(
    directory: Path,
    source: str,
    result: dict[str, Any],
    context: dict[str, Any],
    wires: dict[str, Any] | None = None,
) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / TUNING_FILE
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            data = {}
    except (OSError, ValueError):
        data = {}
    data[source] = {
        "concurrency": result["chosen"],
        "measured_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "measured_at_epoch": time.time(),
        "context": context,
        "candidates": result["candidates"],
    }
    if wires is not None and wires.get("chosen"):
        data[source]["wire"] = wires["chosen"]
        data[source]["wire_candidates"] = wires["candidates"]
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
    os.replace(tmp, path)
    return path


def load(
    directory: Path, source: str, max_age_s: float, now: float | None = None
) -> dict[str, Any] | None:
    """The tuned entry for ``source`` if present, well-formed and fresh; otherwise None. A broken
    file is ignored (auto mode then falls back to AIMD) rather than trusted."""
    try:
        entry = json.loads((directory / TUNING_FILE).read_text(encoding="utf-8")).get(source)
        conc, at = int(entry["concurrency"]), float(entry["measured_at_epoch"])
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return None
    age = (time.time() if now is None else now) - at
    if conc < 1 or not 0 <= age <= max_age_s:
        return None
    result: dict[str, Any] = entry
    return result


# --- wire formats (ADR 0012) ---------------------------------------------------------------------

WireProbe = Callable[[str, int, int], Awaitable[dict[str, Any]]]


def choose_wire(candidates: Sequence[dict[str, Any]]) -> str | None:
    """Among acceptable wires within NEAR_BEST of the best throughput, the fewest bytes/record."""
    ok = [c for c in candidates if acceptable(c)]
    if not ok:
        return None
    best = max(c["records_per_s"] for c in ok)
    near = [c for c in ok if c["records_per_s"] >= NEAR_BEST * best]
    return str(min(near, key=lambda c: c["wire_bytes_per_record"])["wire"])


async def compare_wires(
    probe: WireProbe,
    *,
    wires: Sequence[str],
    concurrency: int,
    sample: int,
    trials: int,
    progress: Callable[[dict[str, Any]], None] = lambda c: None,
) -> dict[str, Any]:
    results = []
    n = max(sample, 8 * concurrency)
    for wire in wires:
        runs = [await probe(wire, concurrency, n) for _ in range(trials)]
        agg = {
            "wire": wire,
            "concurrency": concurrency,
            "records_per_trial": n,
            "records_per_s": statistics.median(r["records_per_s"] for r in runs),
            "wire_bytes_per_record": statistics.median(r["wire_bytes_per_record"] for r in runs),
            "client_cpu_s": statistics.median(r["cpu_s"] for r in runs),
            "failures": sum(r["error"] is not None for r in runs),
            "retry_rate": max(r["retry_rate"] for r in runs),
            "requests": sum(r["requests"] for r in runs),
            "errors": [r["error"] for r in runs if r["error"]],
        }
        results.append(agg)
        progress(agg)
    return {
        "chosen": choose_wire(results),
        "candidates": results,
        "requests_used": sum(c["requests"] for c in results),
    }
