"""Discovery rule, ladder stopping, persistence and auto-mode resolution (no network)."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

from ingestflux import tuning
from ingestflux.adapters.synthetic import SyntheticAdapter
from ingestflux.config import load_config
from ingestflux.engine import resolve_concurrency, source_key


def cand(c: int, rps: float, failures: int = 0, retry_rate: float = 0.0) -> dict[str, Any]:
    return {"concurrency": c, "records_per_s": rps, "failures": failures, "retry_rate": retry_rate}


def test_choose_smallest_within_five_percent_of_best():
    rs = [cand(1, 40), cand(4, 160), cand(8, 320), cand(16, 330), cand(32, 331)]
    assert tuning.choose(rs) == 8  # 320 >= 0.95 * 331: cheapest nearly-best setting


def test_choose_excludes_failures_and_retry_heavy_candidates():
    rs = [cand(4, 160), cand(8, 330, retry_rate=0.02), cand(16, 400, failures=1)]
    assert tuning.choose(rs) == 4
    assert tuning.choose([cand(4, 0, failures=2)]) is None


def fake_probe(curve: dict[int, dict[str, Any]], calls: list[tuple[int, int]]) -> Any:
    async def probe(conc: int, n: int) -> dict[str, Any]:
        calls.append((conc, n))
        r = {"records_per_s": 0.0, "retry_rate": 0.0, "requests": 2 * n, "error": None}
        r.update(curve[conc])
        return r

    return probe


def test_ladder_stops_at_the_knee_and_scales_sample():
    curve = {
        1: {"records_per_s": 40},
        2: {"records_per_s": 80},
        4: {"records_per_s": 160},
        8: {"records_per_s": 162},
        16: {"records_per_s": 170},
    }
    calls: list[tuple[int, int]] = []
    res = asyncio.run(
        tuning.discover(fake_probe(curve, calls), candidates=[1, 2, 4, 8, 16], sample=20, trials=2)
    )
    assert [c["concurrency"] for c in res["candidates"]] == [1, 2, 4, 8]  # 8 gained < 5%: stop
    assert res["chosen"] == 4
    assert (8, 64) in calls and (1, 20) in calls  # n = max(sample, 8 x concurrency)
    assert res["requests_used"] == sum(2 * n for _, n in calls)


def test_ladder_stops_at_first_unacceptable_candidate():
    curve = {
        1: {"records_per_s": 40},
        2: {"records_per_s": 80},
        4: {"records_per_s": 100, "retry_rate": 0.2},
        8: {"records_per_s": 400},
    }
    res = asyncio.run(
        tuning.discover(fake_probe(curve, []), candidates=[1, 2, 4, 8], sample=10, trials=1)
    )
    assert [c["concurrency"] for c in res["candidates"]] == [1, 2, 4]
    assert res["chosen"] == 2


def test_save_load_freshness_and_corruption(tmp_path):
    res = {"chosen": 8, "candidates": []}
    tuning.save(tmp_path, "synthetic:http://a", res, {})
    tuning.save(tmp_path, "synthetic:http://b", {"chosen": 2, "candidates": []}, {})
    assert tuning.load(tmp_path, "synthetic:http://a", 3600)["concurrency"] == 8
    assert tuning.load(tmp_path, "synthetic:http://b", 3600)["concurrency"] == 2
    assert tuning.load(tmp_path, "synthetic:http://c", 3600) is None  # other source
    assert tuning.load(tmp_path, "synthetic:http://a", 3600, now=time.time() + 7200) is None
    assert not list(tmp_path.glob("*.tmp"))
    (tmp_path / tuning.TUNING_FILE).write_text("{not json")
    assert tuning.load(tmp_path, "synthetic:http://a", 3600) is None  # ignored, not trusted
    (tmp_path / tuning.TUNING_FILE).write_text(
        json.dumps(
            {"synthetic:http://a": {"concurrency": "many", "measured_at_epoch": time.time()}}
        )
    )
    assert tuning.load(tmp_path, "synthetic:http://a", 3600) is None


def test_resolution_explicit_tuned_and_auto(tmp_path):
    def cfg(**sets: str) -> Any:
        base = {"output.directory": str(tmp_path), "source.base_url": "https://api.example.com"}
        return load_config(None, {**base, **sets}, env={})

    a = SyntheticAdapter(100)
    assert resolve_concurrency(cfg(**{"run.adaptive": "true"}), a)[:2] == (True, 4)
    assert resolve_concurrency(cfg(**{"run.adaptive": "false"}), a)[:2] == (False, 4)
    assert resolve_concurrency(cfg(), a)[0] is True  # auto, nothing tuned -> AIMD
    tuning.save(tmp_path, source_key(cfg(), a), {"chosen": 24, "candidates": []}, {})
    adaptive, limit, why = resolve_concurrency(cfg(), a)
    assert (adaptive, limit) == (False, 24) and "tuned" in why
    assert resolve_concurrency(cfg(**{"run.max_concurrency": "16"}), a)[1] == 16  # ceiling wins
    assert resolve_concurrency(cfg(**{"run.adaptive": "true"}), a)[0] is True  # explicit wins
    assert resolve_concurrency(cfg(**{"run.tuning_max_age_s": "0.000001"}), a)[0] is True


def wire(w: str, rps: float, bpr: float, failures: int = 0) -> dict[str, Any]:
    return {
        "wire": w,
        "records_per_s": rps,
        "wire_bytes_per_record": bpr,
        "failures": failures,
        "retry_rate": 0.0,
    }


def test_choose_wire_prefers_fewer_bytes_when_speed_ties():
    assert (
        tuning.choose_wire(
            [wire("json", 100, 400), wire("json-gzip", 98, 250), wire("grpc", 99, 170)]
        )
        == "grpc"
    )


def test_choose_wire_takes_the_clearly_faster_wire_and_skips_failures():
    assert tuning.choose_wire([wire("json", 200, 400), wire("grpc", 120, 170)]) == "json"
    assert (
        tuning.choose_wire([wire("json", 200, 400, failures=1), wire("grpc", 120, 170)]) == "grpc"
    )
    assert tuning.choose_wire([wire("json", 0, 0, failures=2)]) is None
