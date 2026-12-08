"""Run telemetry with bounded memory: counters plus fixed-size log-bucket latency histograms."""

from __future__ import annotations

import math
import sys
from collections import Counter

_GROWTH = 1.1  # bucket upper bounds grow 10% per bucket -> percentile error <= 10%
_MIN_S = 1e-5
_BUCKETS = 200  # 10 us .. ~1.9e3 s


class Histogram:
    def __init__(self) -> None:
        self.counts = [0] * _BUCKETS
        self.n = 0
        self.total = 0.0
        self.max = 0.0

    def add(self, seconds: float) -> None:
        i = (
            0
            if seconds <= _MIN_S
            else min(_BUCKETS - 1, math.ceil(math.log(seconds / _MIN_S, _GROWTH)))
        )
        self.counts[i] += 1
        self.n += 1
        self.total += seconds
        self.max = max(self.max, seconds)

    def percentile(self, p: float) -> float | None:
        """Upper bound of the bucket holding the p-th percentile sample."""
        if not self.n:
            return None
        rank = math.ceil(p / 100 * self.n)
        seen = 0
        for i, c in enumerate(self.counts):
            seen += c
            if seen >= rank:
                return min(self.max, _MIN_S * _GROWTH**i)
        return self.max

    def summary(self) -> dict[str, float | int | None]:
        return {
            "count": self.n,
            "mean_ms": round(self.total / self.n * 1000, 3) if self.n else None,
            **{f"p{p}_ms": _ms(self.percentile(p)) for p in (50, 90, 99)},
            "max_ms": round(self.max * 1000, 3),
        }


def _ms(s: float | None) -> float | None:
    return None if s is None else round(s * 1000, 3)


class Telemetry:
    def __init__(self) -> None:
        self.counters: Counter[str] = Counter()
        self.requests: Counter[str] = Counter()  # by kind
        self.responses: Counter[str] = Counter()  # by "kind:status-class"
        self.latency: dict[str, Histogram] = {}  # per HTTP request kind
        self.timings: dict[str, Histogram] = {}  # engine-internal waits
        self.peaks: Counter[str] = Counter()  # high-water marks of gauges
        self.bytes_received = 0  # decoded payload bytes
        self.wire_bytes_received = 0  # bytes as received (compressed if the server compressed)

    def peak(self, name: str, value: int) -> None:
        if value > self.peaks[name]:
            self.peaks[name] = value

    def timer(self, name: str) -> Histogram:
        return self.timings.setdefault(name, Histogram())

    def request(
        self, kind: str, status: int | None, seconds: float, nbytes: int, wire: int | None = None
    ) -> None:
        self.wire_bytes_received += nbytes if wire is None else wire
        self.requests[kind] += 1
        self.responses[f"{kind}:{'error' if status is None else f'{status // 100}xx'}"] += 1
        self.latency.setdefault(kind, Histogram()).add(seconds)
        self.bytes_received += nbytes

    def snapshot(self) -> dict[str, object]:
        return {
            "counters": dict(self.counters),
            "http_requests": {**self.requests, "total": sum(self.requests.values())},
            "http_responses": dict(self.responses),
            "http_bytes_received": self.bytes_received,
            "wire_bytes_received": self.wire_bytes_received,
            "latency": {k: h.summary() for k, h in sorted(self.latency.items())},
            "timings": {k: h.summary() for k, h in sorted(self.timings.items())},
            "peaks": dict(self.peaks),
            "peak_rss_bytes": peak_rss_bytes(),
        }


def peak_rss_bytes() -> int | None:
    """Peak resident set size of this process (Windows: peak working set)."""
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        class _PMC(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD)] + [
                (n, ctypes.c_size_t)
                for n in (
                    "PeakWorkingSetSize",
                    "WorkingSetSize",
                    "QuotaPeakPagedPoolUsage",
                    "QuotaPagedPoolUsage",
                    "QuotaPeakNonPagedPoolUsage",
                    "QuotaNonPagedPoolUsage",
                    "PagefileUsage",
                    "PeakPagefileUsage",
                )
            ]

        k32, psapi = ctypes.windll.kernel32, ctypes.windll.psapi
        k32.GetCurrentProcess.restype = wintypes.HANDLE
        psapi.GetProcessMemoryInfo.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(_PMC),
            wintypes.DWORD,
        ]
        pmc = _PMC()
        pmc.cb = ctypes.sizeof(pmc)
        if psapi.GetProcessMemoryInfo(k32.GetCurrentProcess(), ctypes.byref(pmc), pmc.cb):
            return int(pmc.PeakWorkingSetSize)
        return None
    import resource

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(peak if sys.platform == "darwin" else peak * 1024)
