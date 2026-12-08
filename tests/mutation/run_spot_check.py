"""Targeted mutation spot check: disable one safety mechanism at a time in a *temporary copy* of
the tree and confirm the test suite fails. A surviving mutant is a test gap.

    python tests/mutation/run_spot_check.py [name-substring ...]
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# (name, file, original, mutated)
MUTANTS = [
    ("ignore duplicate ids", "src/ingestflux/engine.py", "if r.id in self.seen:", "if False:"),
    (
        "ignore declared-total mismatch",
        "src/ingestflux/engine.py",
        "if self.total is not None and len(self.seen) != self.total:",
        "if False:",
    ),
    (
        "ignore page-number gaps",
        "src/ingestflux/engine.py",
        "if p.number is not None and p.number != n:",
        "if False:",
    ),
    (
        "ignore snapshot change",
        "src/ingestflux/engine.py",
        "elif p.snapshot != self.snapshot:",
        "elif False:",
    ),
    (
        "ignore listing/detail revision skew",
        "src/ingestflux/engine.py",
        "if rec.id != ref.id or rec.revision != ref.revision:",
        "if rec.id != ref.id:",
    ),
    (
        "skip staged row-count check",
        "src/ingestflux/engine.py",
        'if rows != t.counters["processed"]:',
        "if False:",
    ),
    (
        "snapshot level without contract",
        "src/ingestflux/engine.py",
        "if adapter.snapshot_tokens and self.snapshot",
        "if self.snapshot",
    ),
    (
        "keep uncommitted generations",
        "src/ingestflux/publish.py",
        "if _seq(p.name) > cur_seq:",
        "if False:",
    ),
    (
        "keep stale staging",
        "src/ingestflux/publish.py",
        '                shutil.rmtree(p)\n                removed.append(f"staging/{p.name}")',
        "                pass",
    ),
    (
        "no writer lock",
        "src/ingestflux/publish.py",
        "msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)"
        if sys.platform == "win32"
        else "fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)",
        "pass",
    ),
    (
        "never write CURRENT",
        "src/ingestflux/publish.py",
        'crashpoint("before_commit")\n',
        'crashpoint("before_commit")\n        return final\n',
    ),
    (
        "follow cross-origin links",
        "src/ingestflux/transport.py",
        "        if not same:\n",
        "        if False:\n",
    ),
    (
        "follow redirects",
        "src/ingestflux/transport.py",
        "allow_redirects=False",
        "allow_redirects=True",
    ),
    ("no body size limit", "src/ingestflux/transport.py", "if len(buf) > limit:", "if False:"),
    (
        "no formula escaping",
        "src/ingestflux/output.py",
        "if formula_escape and value.startswith",
        "if False and value.startswith",
    ),
    (
        "plain http off-loopback",
        "src/ingestflux/transport.py",
        'if scheme == "http" and not (allow_insecure_loopback and is_loopback(host)):',
        'if scheme == "http" and not allow_insecure_loopback:',
    ),
    # --- Phase 2: scheduling, cancellation, retries ---
    (
        "no window bound",
        "src/ingestflux/engine.py",
        "while len(pending) >= window:",
        "while False:",
    ),
    (
        "no concurrency limit",
        "src/ingestflux/control.py",
        "if self.active < self._limit and not self._waiters:",
        "if True:",
    ),
    ("no fail-fast abort", "src/ingestflux/engine.py", "abort.set()", "pass"),
    (
        "no cancellation on exit",
        "src/ingestflux/engine.py",
        "        for task in tasks:\n            task.cancel()\n",
        "",
    ),
    ("no run deadline", "src/ingestflux/engine.py", "async with deadline:", "if True:"),
    (
        "unbounded attempts",
        "src/ingestflux/transport.py",
        "if attempt >= p.max_attempts:",
        "if False:",
    ),
    (
        "no retry budget",
        "src/ingestflux/transport.py",
        "if self._retries >= p.budget_min + p.budget_ratio * self._attempts:",
        "if False:",
    ),
    (
        "ignore Retry-After",
        "src/ingestflux/transport.py",
        'return max(backoff, e.retry_after), "ok"',
        'return backoff, "ok"',
    ),
    (
        "accept any Retry-After",
        "src/ingestflux/transport.py",
        "if e.retry_after is not None and e.retry_after > p.max_retry_after_s:",
        "if False:",
    ),
    (
        "retry permanent 4xx",
        "src/ingestflux/transport.py",
        "        if status != 200:\n            raise SourceError(where, status)",
        "        if status != 200:\n            raise TransientSourceError(where, status)",
    ),
    (
        "never retry",
        "src/ingestflux/transport.py",
        "                delay, reason = self._retry_delay(e, n)",
        '                delay, reason = None, "disabled"',
    ),
    # --- Phase 3: single-flight, shared cache, adaptive concurrency ---
    (
        "P3 no single-flight",
        "src/ingestflux/sharing.py",
        "flight = self._flights.get(key) if self._single_flight else None",
        "flight = None",
    ),
    (
        "P3 cache key ignores auth scope",
        "src/ingestflux/transport.py",
        "return await self.shared.get((*key, self.scope), fetch)",
        "return await self.shared.get(key, fetch)",
    ),
    (
        "P3 any waiter cancel kills shared work",
        "src/ingestflux/sharing.py",
        "if flight.waiters == 0 and not flight.task.done():",
        "if not flight.task.done():",
    ),
    (
        "P3 abandoned flight stays joinable",
        "src/ingestflux/sharing.py",
        "                self._forget(key, flight.task)\n",
        "",
    ),
    (
        "P3 callers share one object",
        "src/ingestflux/sharing.py",
        "        return copy.deepcopy(value)",
        "        return value",
    ),
    ("P3 ttl ignored", "src/ingestflux/sharing.py", "if hit[0] > self._clock():", "if True:"),
    (
        "P3 no LRU touch on hit",
        "src/ingestflux/sharing.py",
        '                self._done.move_to_end(key)\n                self._c["shared_cache_hits"]',
        '                self._c["shared_cache_hits"]',
    ),
    (
        "P3 several cuts per congestion event",
        "src/ingestflux/control.py",
        "        if started < self._grace_until:\n            self._t.counters",
        "        if False:\n            self._t.counters",
    ),
    (
        "P3 no RTT grace after a cut",
        "src/ingestflux/control.py",
        "        self._grace_until = self._last_decrease + rtt",
        "        self._grace_until = self._last_decrease",
    ),
    (
        "P3 slow start never ends",
        "src/ingestflux/control.py",
        "        self._slow_start = False\n",
        "",
    ),
    (
        "P3 no pacing",
        "src/ingestflux/transport.py",
        "        if self._interval:",
        "        if False:",
    ),
    (
        "P3 grow without saturation",
        "src/ingestflux/control.py",
        "if lim.active + lim.waiting >= lim.limit and self._cwnd < self.p.maximum:",
        "if self._cwnd < self.p.maximum:",
    ),
    (
        "P3 pre-cut successes grow limit",
        "src/ingestflux/control.py",
        "        if started < self._last_decrease:\n            return",
        "        if False:\n            return",
    ),
    (
        "P3 ignore Retry-After pause",
        "src/ingestflux/control.py",
        "            self.limiter.pause(retry_after)",
        "            pass",
    ),
    (
        "P3 one latency estimate for all kinds",
        "src/ingestflux/control.py",
        "        s = self._lat.get(kind)\n",
        "        kind = 'all'\n        s = self._lat.get(kind)\n",
    ),
    (
        "P3 reference = raw minimum latency",
        "src/ingestflux/control.py",
        "        s[3] = min(s[3], s[0]) if n > self.p.min_latency_samples else s[0]",
        "        s[3] = min(s[3], latency)",
    ),
    (
        "P3 reference follows long-term (no minimum)",
        "src/ingestflux/control.py",
        "        s[3] = min(s[3], s[0]) if n > self.p.min_latency_samples else s[0]",
        "        s[3] = s[0]",
    ),
    (
        "P3 retry budget floor ignores concurrency",
        "src/ingestflux/engine.py",
        "max(h.retry_budget_min, cfg.run.ceiling + 1)",
        "h.retry_budget_min",
    ),
    (
        "P3 limiter leaks permit on cancel",
        "src/ingestflux/control.py",
        "                self.release()  # granted just before we were cancelled: hand it back",
        "                pass",
    ),
    (
        "P3 writer on the event loop",
        "src/ingestflux/engine.py",
        "        job = asyncio.ensure_future(asyncio.to_thread(write_job, recs))",
        "        write_job(recs)\n        job = asyncio.ensure_future(asyncio.sleep(0))",
    ),
    # --- Discovery (tune) ---
    (
        "T choose fastest, not cheapest near-best",
        "src/ingestflux/tuning.py",
        'return int(min(c["concurrency"] for c in ok if c["records_per_s"] >= NEAR_BEST * best))',
        'return int(max(ok, key=lambda c: c["records_per_s"])["concurrency"])',
    ),
    (
        "T ladder ignores unacceptable candidates",
        "src/ingestflux/tuning.py",
        "        if not acceptable(agg):\n            break",
        "        if False:\n            break",
    ),
    (
        "T stale tuned setting used",
        "src/ingestflux/tuning.py",
        "if conc < 1 or not 0 <= age <= max_age_s:",
        "if conc < 1:",
    ),
    # --- Phase 4: persistent incremental cache, pagination ---
    (
        "P4 reuse despite revision change",
        "src/ingestflux/engine.py",
        "        if hit.revision != ref.revision:",
        "        if False:",
    ),
    (
        "P4 skip dependency revalidation",
        "src/ingestflux/engine.py",
        "if await revalidate(http, url) != rev:",
        "if False:",
    ),
    (
        "P4 trust corrupt cache",
        "src/ingestflux/incremental.py",
        'if file_sha256(path) != meta.get("sha256"):',
        "if False:",
    ),
    (
        "P4 trust incompatible cache",
        "src/ingestflux/incremental.py",
        'if meta.get("identity") != identity.fingerprint():',
        "if False:",
    ),
    (
        "P4 trust unverifiable dependencies",
        "src/ingestflux/engine.py",
        "if hit.dependencies and revalidate is None:",
        "if False:",
    ),
    (
        "P4 self-reported cache row count",
        "src/ingestflux/incremental.py",
        "return int(stored), file_sha256(self.path)",
        "return self.rows, file_sha256(self.path)",
    ),
    (
        "P4 counters not reset on restart",
        "src/ingestflux/engine.py",
        "for k in TRAVERSAL_COUNTERS:\n                        t.counters[k] = 0",
        "",
    ),
    (
        "P4 previous cache open during commit",
        "src/ingestflux/engine.py",
        "            if reader is not None:\n                # Release",
        "            if False:\n                # Release",
    ),
    # --- Wire formats (ADR 0012) ---
    (
        "W gzip never requested",
        "src/ingestflux/transport.py",
        '"Accept-Encoding": "gzip" if accept_gzip else "identity",',
        '"Accept-Encoding": "identity",',
    ),
    (
        "W gzip output uncapped",
        "src/ingestflux/transport.py",
        "    if len(out) > limit or d.unconsumed_tail:",
        "    if False:",
    ),
    (
        "W unsupported encoding accepted",
        "src/ingestflux/transport.py",
        'if encoding not in ("identity", "gzip", "x-gzip"):',
        "if False:",
    ),
    (
        "W grpc retries NOT_FOUND",
        "src/ingestflux/wire_grpc.py",
        "_TRANSIENT = {429, 500, 503}",
        "_TRANSIENT = {404, 429, 500, 503}",
    ),
    (
        "W grpc plaintext off-loopback",
        "src/ingestflux/wire_grpc.py",
        "insecure = allow_insecure_loopback and is_loopback(host)",
        "insecure = allow_insecure_loopback",
    ),
    (
        "W cache identity ignores wire family",
        "src/ingestflux/engine.py",
        "        wire_family(wire),",
        '        "rest",',
    ),
    (
        "W tune picks fastest wire regardless of bytes",
        "src/ingestflux/tuning.py",
        'return str(min(near, key=lambda c: c["wire_bytes_per_record"])["wire"])',
        'return str(max(ok, key=lambda c: c["records_per_s"])["wire"])',
    ),
]


def main() -> int:
    only = sys.argv[1:]  # optional substrings selecting mutants by name
    selected = [m for m in MUTANTS if not only or any(o in m[0] for o in only)]
    survivors = []
    for name, rel, old, new in selected:
        with tempfile.TemporaryDirectory(prefix="hf-mut-") as tmp:
            dst = Path(tmp)
            for part in ("src", "tests", "pyproject.toml"):
                s = ROOT / part
                (shutil.copytree if s.is_dir() else shutil.copy)(s, dst / part)
            target = dst / rel
            text = target.read_text(encoding="utf-8")
            assert text.count(old) == 1, f"mutation anchor not unique/found: {name}"
            target.write_text(text.replace(old, new), encoding="utf-8")
            env = {**os.environ, "PYTHONPATH": str(dst / "src")}
            probe = subprocess.run(
                [sys.executable, "-c", "import ingestflux;print(ingestflux.__file__)"],
                env=env,
                capture_output=True,
                text=True,
                cwd=dst,
            )
            assert str(dst) in probe.stdout, "mutated copy is not the imported package"
            try:
                r = subprocess.run(
                    [sys.executable, "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider"],
                    env=env,
                    capture_output=True,
                    text=True,
                    cwd=dst,
                    timeout=300,
                )
                killed = r.returncode != 0
                how = "tests failed" if killed else "suite passed"
            except subprocess.TimeoutExpired:
                killed, how = True, "suite hung (timeout)"
            print(f"{'KILLED  ' if killed else 'SURVIVED'} {name}  [{how}]", flush=True)
            if not killed:
                survivors.append(name)
    print(f"\n{len(selected) - len(survivors)}/{len(selected)} mutants killed")
    return 1 if survivors else 0


if __name__ == "__main__":
    sys.exit(main())
