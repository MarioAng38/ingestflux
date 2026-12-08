"""Scheduler invariants, driven deterministically: coordination uses asyncio events and
``sleep(0)`` yields, never wall-clock sleeps."""

from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest

from ingestflux.config import load_config
from ingestflux.engine import export
from ingestflux.errors import DeadlineExceeded, SourceError
from ingestflux.source import Page, Record, RecordRef


class Scripted:
    """Adapter whose fetch behaviour is a coroutine supplied by the test."""

    name = "scripted"
    columns: tuple[str, ...] = ("id", "revision")
    snapshot_tokens = False

    def __init__(self, n: int, behave: Callable[[str], Awaitable[None]], page_size: int = 10):
        self.ids = [f"r{i:04d}" for i in range(n)]
        self.page_size = page_size
        self.behave = behave
        self.started: list[str] = []
        self.finished: list[str] = []
        self.active = 0
        self.peak_active = 0

    async def pages(self, http: Any) -> AsyncIterator[Page]:
        for i in range(0, len(self.ids), self.page_size):
            await asyncio.sleep(0)
            yield Page(
                [RecordRef(r, "1") for r in self.ids[i : i + self.page_size]], total=len(self.ids)
            )

    async def fetch(self, http: Any, ref: RecordRef) -> Record:
        self.started.append(ref.id)
        self.active += 1
        self.peak_active = max(self.peak_active, self.active)
        try:
            await self.behave(ref.id)
            self.finished.append(ref.id)
        finally:
            self.active -= 1
        return Record(ref.id, "1", {"id": ref.id, "revision": "1"})


def _cfg(out: Path, **sets: object) -> Any:
    base = {
        "output.directory": str(out),
        "source.base_url": "https://example.invalid",
        "run.adaptive": "false",
    }
    base.update({k.replace("__", "."): str(v) for k, v in sets.items()})
    return load_config(None, base, env={})


async def _yield(n: int) -> None:
    for _ in range(n):
        await asyncio.sleep(0)


def _rows(out: Path, m: dict[str, Any]) -> list[str]:
    text = (out / "generations" / m["generation"] / "records.csv").read_text()
    return [line.split(",")[0] for line in text.splitlines()[1:]]


def test_output_order_equals_enumeration_order_under_random_completion(tmp_path):
    rng = random.Random(42)
    delays = {f"r{i:04d}": rng.randint(0, 30) for i in range(200)}
    a = Scripted(200, lambda rid: _yield(delays[rid]))
    m = asyncio.run(export(_cfg(tmp_path, run__concurrency=16), a))
    assert _rows(tmp_path, m) == a.ids
    assert a.finished != a.ids  # completions really were out of order


@pytest.mark.parametrize("concurrency", [1, 3, 16])
def test_concurrency_limit_is_reached_and_never_exceeded(tmp_path, concurrency):
    a = Scripted(100, lambda rid: _yield(5))
    m = asyncio.run(export(_cfg(tmp_path, run__concurrency=concurrency), a))
    assert a.peak_active == concurrency
    assert m["telemetry"]["peaks"]["window"] <= 4 * concurrency


def test_window_bounds_work_when_head_of_line_is_blocked(tmp_path):
    """Back-pressure: while record 0 is stuck, at most ``window`` records may be started."""
    release = asyncio.Event()

    async def behave(rid: str) -> None:
        if rid == "r0000":
            await release.wait()

    async def scenario() -> tuple[dict[str, Any], int]:
        a = Scripted(500, behave)
        run = asyncio.create_task(export(_cfg(tmp_path, run__concurrency=4, run__window=12), a))
        for _ in range(2000):  # let the pipeline run until it can make no more progress
            await asyncio.sleep(0)
        started_while_blocked = len(a.started)
        release.set()
        return await run, started_while_blocked

    m, started = asyncio.run(scenario())
    assert started == 12  # exactly the window: 1 stuck + 11 finished-but-unwritten
    assert m["telemetry"]["peaks"]["window"] == 12
    assert m["telemetry"]["counters"]["published"] == 500


@pytest.mark.parametrize("when", ["early", "after_stall"])
def test_failure_aborts_fast_and_cancels_everything(tmp_path, when):
    """r0005 fails while the head (r0000) and others hang forever: the run must still stop
    promptly, and no task may survive it.

    ``after_stall`` fails r0005 only once the window is full and the producer is parked on the
    head, so only the abort signal - not the producer's own error check - can end the run."""
    never, fail_now = asyncio.Event(), asyncio.Event()

    async def behave(rid: str) -> None:
        if rid == "r0005":
            if when == "after_stall":
                await fail_now.wait()
            raise SourceError("injected")
        await never.wait()

    async def scenario() -> set[asyncio.Task[Any]]:
        a = Scripted(100, behave)
        run = asyncio.create_task(export(_cfg(tmp_path, run__concurrency=8), a))
        for _ in range(2000):  # until quiescent: window full, producer waiting on the head
            await asyncio.sleep(0)
        if when == "after_stall":
            assert not run.done()
            assert len(a.started) == 8  # concurrency-limited; the rest wait for the semaphore
        fail_now.set()
        with pytest.raises(SourceError, match="injected"):
            async with asyncio.timeout(5):  # guard: a hang here is the bug
                await run
        await asyncio.sleep(0)
        return {t for t in asyncio.all_tasks() if t is not asyncio.current_task()}

    assert asyncio.run(scenario()) == set()
    assert not (tmp_path / "CURRENT").exists()
    assert list((tmp_path / "staging").iterdir()) == []


def test_external_cancellation_is_clean(tmp_path):
    started = asyncio.Event()

    async def behave(rid: str) -> None:
        started.set()
        await asyncio.Event().wait()

    async def scenario() -> set[asyncio.Task[Any]]:
        run = asyncio.create_task(export(_cfg(tmp_path, run__concurrency=4), Scripted(50, behave)))
        await started.wait()
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
        return {t for t in asyncio.all_tasks() if t is not asyncio.current_task()}

    assert asyncio.run(scenario()) == set()
    assert list((tmp_path / "staging").iterdir()) == []


def test_run_deadline_is_enforced(tmp_path):
    async def behave(rid: str) -> None:
        await asyncio.Event().wait()

    with pytest.raises(DeadlineExceeded):
        asyncio.run(export(_cfg(tmp_path, run__deadline_s=0.2), Scripted(5, behave)))
    assert not (tmp_path / "CURRENT").exists()
