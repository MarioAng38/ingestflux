"""Limiter and AIMD controller decisions, with a fake clock and synthetic signals."""

from __future__ import annotations

import asyncio

import pytest

from ingestflux.control import AimdController, AimdPolicy, Limiter
from ingestflux.telemetry import Telemetry

# --- Limiter -----------------------------------------------------------------------------------


async def spin(n: int = 20) -> None:
    for _ in range(n):
        await asyncio.sleep(0)


def test_limiter_bounds_fifo_and_resize():
    async def go() -> None:
        lim = Limiter(2)
        order: list[int] = []

        async def worker(i: int, hold: asyncio.Event) -> None:
            await lim.acquire()
            order.append(i)
            await hold.wait()
            lim.release()

        holds = [asyncio.Event() for _ in range(5)]
        tasks = [asyncio.create_task(worker(i, holds[i])) for i in range(5)]
        await spin()
        assert (lim.active, lim.waiting, order) == (2, 3, [0, 1])
        lim.set_limit(1)  # shrinking never revokes
        holds[0].set()
        await spin()
        assert (lim.active, order) == (1, [0, 1])  # 0 left, nobody admitted (active 1 == limit)
        lim.set_limit(4)  # growing admits waiters in FIFO order
        await spin()
        assert order == [0, 1, 2, 3, 4]
        for h in holds:
            h.set()
        await asyncio.gather(*tasks)
        assert (lim.active, lim.waiting) == (0, 0)

    asyncio.run(go())


def test_limiter_cancellation_never_leaks_permits():
    async def go() -> None:
        lim = Limiter(1)
        await lim.acquire()
        waiting = asyncio.create_task(lim.acquire())
        await spin()
        waiting.cancel()  # cancelled while queued
        await spin()
        assert lim.waiting == 0
        granted = asyncio.create_task(lim.acquire())
        await spin()
        lim.release()  # grants `granted` ...
        granted.cancel()  # ... which is cancelled before it resumes: permit must come back
        await spin()
        assert lim.active == 0

    asyncio.run(go())


def test_limiter_pause_delays_new_grants():
    async def go() -> None:
        now = [0.0]
        lim = Limiter(4, clock=lambda: now[0])
        lim.pause(0.05)
        t = asyncio.create_task(lim.acquire())
        await spin()
        assert not t.done()
        now[0] = 1.0  # time moves past the pause; the sleeping acquirer re-checks and proceeds
        await asyncio.wait_for(t, 2)
        assert lim.active == 1

    asyncio.run(go())


# --- AIMD --------------------------------------------------------------------------------------


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def make(limit: int = 16, **policy: float) -> tuple[AimdController, Limiter, Clock, Telemetry]:
    clock, t = Clock(), Telemetry()
    lim = Limiter(limit, clock=clock)
    p = AimdPolicy(**{"initial": limit, "minimum": 1, "maximum": 64, **policy})  # type: ignore[arg-type]
    return AimdController(lim, p, t, clock=clock), lim, clock, t


def saturate(lim: Limiter) -> None:
    lim.active = lim.limit


def test_one_decrease_per_congestion_event():
    ctl, lim, clock, t = make(16)
    sent = clock.now
    clock.now += 1
    for _ in range(10):  # a burst of 503s from requests that were all in flight together
        ctl.observe("detail", sent, 0.01, 503, None, True)
    assert lim.limit == 8
    assert t.counters["aimd_decreases"] == 1
    assert t.counters["aimd_same_event_ignored"] == 9
    clock.now += 1
    ctl.observe("detail", clock.now - 0.5, 0.01, 503, None, True)  # sent after the cut
    assert lim.limit == 4


def test_floor_and_ceiling_hold():
    ctl, lim, clock, _ = make(4, minimum=2, maximum=6, slow_start=False)
    for _ in range(10):
        clock.now += 1
        ctl.observe("detail", clock.now, 0.01, 429, None, True)
    assert lim.limit == 2
    for _ in range(500):
        saturate(lim)
        clock.now += 0.01
        ctl.observe("detail", clock.now, 0.01, 200, None, False)
    assert lim.limit == 6


def test_additive_increase_needs_saturation():
    ctl, lim, clock, t = make(8, latency_tolerance=0, slow_start=False)
    for _ in range(100):  # plenty of successes, but the limiter is idle
        clock.now += 0.01
        ctl.observe("detail", clock.now, 0.01, 200, None, False)
    assert lim.limit == 8 and t.counters["aimd_increases"] == 0
    # One saturated "round" adds just under +1 (8 x 1/cwnd with cwnd rising past 8): 9 to cross.
    for _ in range(9):
        saturate(lim)
        clock.now += 0.01
        ctl.observe("detail", clock.now, 0.01, 200, None, False)
    assert lim.limit == 9


def test_slow_start_doubles_per_round_until_first_congestion():
    ctl, lim, clock, _ = make(4, latency_tolerance=0)
    for expected in (8, 16, 32):  # each saturated round of `limit` successes doubles it
        for _ in range(lim.limit):
            saturate(lim)
            clock.now += 0.001
            ctl.observe("detail", clock.now, 0.01, 200, None, False)
        assert lim.limit == expected
    clock.now += 1
    ctl.observe("detail", clock.now, 0.01, 503, None, True)
    assert lim.limit == 16
    for _ in range(16):  # after congestion: additive, about +1 per round
        saturate(lim)
        clock.now += 0.001
        ctl.observe("detail", clock.now, 0.01, 200, None, False)
    assert lim.limit == 16 or lim.limit == 17


def test_congestion_within_one_rtt_of_a_cut_is_the_same_event():
    """Retries of already-admitted records go out right after a cut and meet a server that is
    still overloaded: their failures must not cut again."""
    ctl, lim, clock, t = make(16)
    for _ in range(30):  # establish ~50 ms round-trips
        clock.now += 0.001
        ctl.observe("detail", clock.now, 0.050, 200, None, False)
    clock.now += 1
    ctl.observe("detail", clock.now - 0.01, 0.0, 503, None, True)
    assert lim.limit == 8
    cut = clock.now
    clock.now = cut + 0.02
    ctl.observe("detail", cut + 0.001, 0.0, 503, None, True)  # sent 1 ms after the cut
    assert lim.limit == 8 and t.counters["aimd_same_event_ignored"] == 1
    clock.now = cut + 0.2
    ctl.observe("detail", cut + 0.1, 0.0, 503, None, True)  # sent > 1 RTT after: new event
    assert lim.limit == 4


def test_successes_from_before_a_cut_do_not_grow_the_limit():
    ctl, lim, clock, _ = make(8, latency_tolerance=0)
    old = clock.now
    clock.now += 1
    ctl.observe("detail", clock.now, 0.01, 503, None, True)
    assert lim.limit == 4
    for _ in range(50):
        saturate(lim)
        ctl.observe("detail", old, 0.01, 200, None, False)
    assert lim.limit == 4


def test_latency_signal_is_per_kind_and_triggers_on_sustained_growth():
    ctl, lim, clock, t = make(16)
    for _ in range(30):
        clock.now += 0.01
        ctl.observe("detail", clock.now, 0.010, 200, None, False)
        ctl.observe("list", clock.now, 0.200, 200, None, False)  # slow kind, but steady
    assert t.counters["aimd_decreases"] == 0
    for _ in range(30):  # detail latency triples and stays there
        clock.now += 0.01
        ctl.observe("detail", clock.now, 0.030, 200, None, False)
    assert t.counters["aimd_decreases"] >= 1
    assert any("detail latency" in e["why"] for e in ctl.events)
    assert lim.limit < 16


def test_stationary_jitter_does_not_starve_the_limit():
    """Latency uniformly 2..15 ms (timer jitter, noisy networks): no sustained *growth*, so no
    latency-driven decrease - a min-based baseline would pin the limit at the floor here."""
    import random

    rng = random.Random(1)
    ctl, lim, clock, t = make(16)
    for _ in range(2000):
        clock.now += 0.001
        ctl.observe("detail", clock.now, rng.uniform(0.002, 0.015), 200, None, False)
    assert t.counters["aimd_decreases"] == 0 and lim.limit == 16


def test_permanent_level_shift_costs_one_decrease():
    ctl, _, clock, t = make(16)
    for i in range(3000):
        clock.now += 0.001
        ctl.observe("detail", clock.now, 0.010 if i < 300 else 0.040, 200, None, False)
    assert t.counters["aimd_decreases"] == 1


def test_gradual_queue_growth_is_detected():
    """Latency creeping from 10 to 40 ms over 3000 samples (a queue filling as the limit grows):
    a short-vs-long comparison follows the creep and never fires; the reference does not."""
    ctl, _, clock, t = make(16)
    for i in range(3000):
        clock.now += 0.001
        ctl.observe("detail", clock.now, 0.010 + 0.030 * i / 3000, 200, None, False)
    assert t.counters["aimd_decreases"] >= 1


def test_sub_millisecond_noise_is_ignored():
    ctl, _, clock, t = make(16)
    for i in range(200):  # 0.2 ms -> 0.9 ms: 4.5x, but below the 1 ms floor
        clock.now += 0.01
        ctl.observe("detail", clock.now, 0.0002 if i < 30 else 0.0009, 200, None, False)
    assert t.counters["aimd_decreases"] == 0


def test_retry_after_pauses_the_whole_client():
    ctl, lim, clock, _ = make(8)
    ctl.observe("detail", clock.now, 0.01, 429, 2.0, True)
    assert lim._paused_until == pytest.approx(clock.now + 2.0)


def test_every_adjustment_is_explained():
    ctl, _, clock, _ = make(8, latency_tolerance=0)
    clock.now += 1
    ctl.observe("detail", clock.now, 0.01, 503, None, True)
    s = ctl.summary()
    assert [e["event"] for e in s["events"]] == ["start", "decrease"]
    assert s["events"][1]["why"] == "HTTP 503" and (
        s["events"][1]["from"],
        s["events"][1]["to"],
    ) == (8, 4)
    assert s["min_limit_seen"] == 4 and s["final_limit"] == 4
