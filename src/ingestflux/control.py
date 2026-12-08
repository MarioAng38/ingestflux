"""Concurrency limiting: a resizable limiter and an AIMD controller that resizes it.

The controller is *application-level* congestion control. It borrows the additive-increase /
multiplicative-decrease shape and the "one reduction per congestion event" rule from TCP, but it
sees HTTP outcomes and request latency, not packets, and it makes no claim to TCP's fairness or
convergence properties.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .telemetry import Telemetry


class Limiter:
    """Like a semaphore whose size can change while tasks hold or wait for permits.

    Lowering the limit never revokes a permit: holders finish, and new permits are granted only
    once ``active < limit`` again. Waiters are served FIFO. ``pause()`` delays *new* grants until
    a point in time (provider asked everyone to back off)."""

    def __init__(self, limit: int, clock: Callable[[], float] = time.monotonic) -> None:
        self._limit = limit
        self.active = 0
        self._waiters: deque[asyncio.Future[None]] = deque()
        self._paused_until = 0.0
        self._clock = clock

    @property
    def limit(self) -> int:
        return self._limit

    @property
    def waiting(self) -> int:
        return len(self._waiters)

    def set_limit(self, limit: int) -> None:
        self._limit = limit
        self._wake()

    def pause(self, seconds: float) -> None:
        self._paused_until = max(self._paused_until, self._clock() + seconds)

    async def acquire(self) -> None:
        # Re-check after sleeping: another Retry-After may have extended the pause.
        while (delay := self._paused_until - self._clock()) > 0:  # noqa: ASYNC110
            await asyncio.sleep(delay)
        if self.active < self._limit and not self._waiters:
            self.active += 1
            return
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiters.append(fut)
        try:
            await fut
        except asyncio.CancelledError:
            if fut.done() and not fut.cancelled():
                self.release()  # granted just before we were cancelled: hand it back
            else:
                with contextlib.suppress(ValueError):
                    self._waiters.remove(fut)
            raise

    def release(self) -> None:
        self.active -= 1
        self._wake()

    def _wake(self) -> None:
        while self._waiters and self.active < self._limit:
            fut = self._waiters.popleft()
            if not fut.done():
                self.active += 1
                fut.set_result(None)


@dataclass(frozen=True)
class AimdPolicy:
    initial: int = 4
    minimum: int = 1
    maximum: int = 64
    decrease_factor: float = 0.5  # multiplicative decrease
    latency_tolerance: float = 2.0  # short-term > tolerance x long-term latency; 0 = off
    min_latency_samples: int = 20  # per request kind, before the latency signal is trusted
    latency_floor_s: float = 0.001  # ignore rises smaller than this (sub-ms noise)
    slow_start: bool = True  # +1 per success (doubling per round) until the first congestion


class AimdController:
    """Feeds on every HTTP attempt (``observe``) and resizes ``limiter``.

    * **Decrease** on throttling (429, 503, Retry-After), other transient 5xx/timeouts, or
      sustained latency *growth* - short-term latency (EWMA, alpha 0.1) above
      ``latency_tolerance`` x long-term latency (EWMA, alpha 0.01): ``limit *= decrease_factor``.
      Comparing two averages (not latency vs. its minimum) makes stationary jitter harmless and
      means a permanent level shift costs one decrease, after which the long average catches
      up - no starvation.
    * **One decrease per congestion event:** a signal from a request sent before the last
      decrease, or within one smoothed round-trip after it, reflects the load from before the
      cut and is ignored (counted as ``same_event``). The round-trip grace matters because a
      lower limit revokes no permits: retries of already-admitted records go out right after a
      cut and meet the still-overloaded server.
    * **Slow start, then additive increase:** until the first congestion signal the limit grows
      by +1 per success (doubling per saturated round); afterwards by +1/limit per success
      (about +1 per round). Only successes sent after the last decrease count, and only while
      the limiter is saturated - an idle limit (output back-pressure, head-of-line blocking)
      gives no evidence that more concurrency would help, so it does not grow.
    * Bounds ``[minimum, maximum]`` always hold; ``maximum`` is where provider limits apply.
    * Retry-After additionally pauses new requests for that long (whole client, not one request).
    """

    MAX_EVENTS = 500

    def __init__(
        self,
        limiter: Limiter,
        policy: AimdPolicy,
        telemetry: Telemetry,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.limiter = limiter
        self.p = policy
        self._t = telemetry
        self._clock = clock
        self._t0 = clock()
        self._cwnd = float(policy.initial)  # fractional limit; limiter gets floor()
        self._last_decrease = -math.inf
        self._grace_until = -math.inf  # end of the current congestion event
        self._slow_start = policy.slow_start
        self._lat: dict[str, list[float]] = {}  # kind -> [baseline, smoothed, samples]
        self.events: list[dict[str, Any]] = []
        limiter.set_limit(policy.initial)
        self._record("start", policy.initial, policy.initial, "initial limit")

    def observe(
        self,
        kind: str,
        started: float,
        latency: float,
        status: int | None,
        retry_after: float | None,
        congestion: bool,
    ) -> None:
        """One finished HTTP attempt. ``started`` is the clock() value when it was sent.
        ``congestion`` = the transport classified the outcome as transient (5xx/429/timeout)."""
        if retry_after is not None and retry_after > 0:
            self.limiter.pause(retry_after)
        if congestion:
            why = f"HTTP {status}" if status is not None else "timeout/connection error"
            self._congestion(started, why)
            return
        self._latency(kind, latency, started)
        if started < self._last_decrease:
            return  # success from before the cut says nothing about the new limit
        lim = self.limiter
        if lim.active + lim.waiting >= lim.limit and self._cwnd < self.p.maximum:
            old = math.floor(self._cwnd)
            step = 1.0 if self._slow_start else 1.0 / self._cwnd
            self._cwnd = min(float(self.p.maximum), self._cwnd + step)
            if math.floor(self._cwnd) != old:
                why = "slow start" if self._slow_start else "saturated, no congestion"
                self._apply(old, "increase", why)

    def _latency(self, kind: str, latency: float, started: float) -> None:
        """Per request kind (list pages and details have very different natural latencies)."""
        if self.p.latency_tolerance <= 0:
            return
        # [long-term EWMA, short-term EWMA, samples, reference = lowest long-term level since the
        #  last latency-triggered cut]
        s = self._lat.get(kind)
        if s is None:
            self._lat[kind] = [latency, latency, 1.0, latency]
            return
        s[2] += 1
        n = s[2]
        # Bias-corrected warm-up: plain running mean (alpha = 1/n) until it reaches the EWMA's
        # alpha, so one unrepresentative first sample cannot set the reference.
        s[0] += max(0.01, 1 / n) * (latency - s[0])
        s[1] += max(0.1, 1 / n) * (latency - s[1])
        s[3] = min(s[3], s[0]) if n > self.p.min_latency_samples else s[0]
        short, ref = s[1], s[3]
        if (
            s[2] >= self.p.min_latency_samples
            and short > self.p.latency_tolerance * ref
            and short - ref > self.p.latency_floor_s
        ) and self._congestion(
            started,
            f"{kind} latency {short * 1000:.1f}ms > {self.p.latency_tolerance}x "
            f"reference {ref * 1000:.1f}ms",
        ):
            # Reacted once to this level: adopt it as the new reference, so a permanent shift
            # costs one cut. If the cut relieved the server, latency falls, the long-term average
            # follows it down and the reference (a running minimum) regains sensitivity.
            for t in self._lat.values():
                t[0] = t[3] = t[1]

    def _congestion(self, started: float, why: str) -> bool:
        """Returns True if this signal caused a decrease (False: same event, ignored)."""
        if started < self._grace_until:
            self._t.counters["aimd_same_event_ignored"] += 1
            return False
        old = math.floor(self._cwnd)
        self._cwnd = max(float(self.p.minimum), self._cwnd * self.p.decrease_factor)
        self._slow_start = False
        self._last_decrease = self._clock()
        rtt = max((s[1] for s in self._lat.values()), default=0.0)
        self._grace_until = self._last_decrease + rtt
        self._apply(old, "decrease", why)
        return True

    def _apply(self, old: int, kind: str, why: str) -> None:
        new = max(self.p.minimum, min(self.p.maximum, math.floor(self._cwnd)))
        self.limiter.set_limit(new)
        self._t.counters[f"aimd_{kind}s"] += 1
        self._t.peak("aimd_limit", new)
        self._record(kind, old, new, why)

    def _record(self, kind: str, old: int, new: int, why: str) -> None:
        if len(self.events) < self.MAX_EVENTS:
            self.events.append({"t": round(self._clock() - self._t0, 4), "event": kind,
                                "from": old, "to": new, "why": why})  # fmt: skip
        else:
            self._t.counters["aimd_events_not_recorded"] += 1

    def summary(self) -> dict[str, Any]:
        limits = [e["to"] for e in self.events]
        return {
            "mode": "aimd",
            "policy": self.p.__dict__,
            "final_limit": self.limiter.limit,
            "min_limit_seen": min(limits),
            "max_limit_seen": max(limits),
            "events": self.events,
        }
