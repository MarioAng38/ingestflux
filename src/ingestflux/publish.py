"""Generation-based publication with a single commit point.

Layout of an output directory::

    .lock                       OS-level exclusive lock (released by the OS if the process dies)
    CURRENT                     text: id of the committed generation  <- the commit point
    staging/<gen>/              in-progress, never visible to readers
    generations/<gen>/          records.csv + manifest.json, immutable once renamed here

Lifecycle: stage -> validate -> write manifest (fsync) -> rename staging/<gen> to
generations/<gen> -> atomically replace CURRENT (write tmp, fsync, os.replace) -> cleanup.
A generation is committed iff CURRENT names it. Anything else found at startup is debris from an
interrupted run and is removed by ``recover()``. Readers must resolve CURRENT, then open files
inside that generation; they never see partially written files.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import sys
from pathlib import Path
from types import TracebackType
from typing import IO, Any

from .errors import LockBusy, PublicationError

CRASH_ENV = "INGESTFLUX_TEST_CRASH_AT"
_GEN_RE = re.compile(r"^g(\d{8})$")


def crashpoint(name: str) -> None:
    """Test hook: hard-exit (no cleanup, no finally blocks) at a named lifecycle point."""
    if os.environ.get(CRASH_ENV) == name:
        os._exit(86)


def _seq(gen: str) -> int:
    m = _GEN_RE.match(gen)
    if not m:
        raise PublicationError(f"unrecognised generation name {gen!r}")
    return int(m.group(1))


def _fsync_dir(path: Path) -> None:
    if sys.platform == "win32":
        return  # not supported on Windows; see docs/FAILURE_MODEL.md
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_durable(path: Path, data: bytes) -> None:
    with path.open("wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


class Publisher:
    def __init__(self, root: Path, keep_generations: int = 3) -> None:
        self.root = root
        self.keep = keep_generations
        self.staging_dir = root / "staging"
        self.generations_dir = root / "generations"
        self._lock: IO[bytes] | None = None

    # -- lock ---------------------------------------------------------------------------------
    def __enter__(self) -> Publisher:
        self.root.mkdir(parents=True, exist_ok=True)
        f = (self.root / ".lock").open("a+b")
        try:
            if sys.platform == "win32":
                import msvcrt

                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            f.close()
            raise LockBusy(f"another ingestflux run holds the lock on {self.root}") from None
        self._lock = f
        try:
            self.recover()
        except BaseException:
            self._release()
            raise
        return self

    def __exit__(
        self, et: type[BaseException] | None, e: BaseException | None, tb: TracebackType | None
    ) -> None:
        self._release()

    def _release(self) -> None:
        if self._lock is None:
            return
        if sys.platform == "win32":
            import msvcrt

            self._lock.seek(0)
            msvcrt.locking(self._lock.fileno(), msvcrt.LK_UNLCK, 1)
        self._lock.close()  # closing also drops a POSIX flock
        self._lock = None

    # -- state --------------------------------------------------------------------------------
    def current(self) -> str | None:
        try:
            gen = (self.root / "CURRENT").read_text(encoding="ascii").strip()
        except FileNotFoundError:
            return None
        _seq(gen)
        if not (self.generations_dir / gen / "manifest.json").is_file():
            raise PublicationError(f"CURRENT names {gen} but its manifest is missing")
        return gen

    def current_manifest(self) -> dict[str, Any] | None:
        gen = self.current()
        if gen is None:
            return None
        data: dict[str, Any] = json.loads(
            (self.generations_dir / gen / "manifest.json").read_text(encoding="utf-8")
        )
        return data

    def recover(self) -> list[str]:
        """Remove debris of interrupted runs. Caller must hold the lock."""
        removed: list[str] = []
        (self.root / "CURRENT.tmp").unlink(missing_ok=True)
        if self.staging_dir.exists():
            for p in self.staging_dir.iterdir():
                shutil.rmtree(p)
                removed.append(f"staging/{p.name}")
        cur = self.current()
        cur_seq = _seq(cur) if cur else 0
        if self.generations_dir.exists():
            for p in self.generations_dir.iterdir():
                if _seq(p.name) > cur_seq:  # renamed but never committed
                    shutil.rmtree(p)
                    removed.append(f"generations/{p.name}")
        return removed

    # -- lifecycle ----------------------------------------------------------------------------
    def begin(self) -> tuple[str, Path]:
        cur = self.current()
        gen = f"g{(_seq(cur) if cur else 0) + 1:08d}"
        path = self.staging_dir / gen
        path.mkdir(parents=True)
        return gen, path

    def abort(self, staging: Path) -> None:
        shutil.rmtree(staging, ignore_errors=True)

    def commit(self, gen: str, staging: Path, manifest: dict[str, Any]) -> Path:
        write_durable(
            staging / "manifest.json",
            json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8"),
        )
        _fsync_dir(staging)
        crashpoint("before_rename")
        self.generations_dir.mkdir(exist_ok=True)
        final = self.generations_dir / gen
        os.replace(staging, final)
        _fsync_dir(self.generations_dir)
        crashpoint("before_commit")
        tmp = self.root / "CURRENT.tmp"
        write_durable(tmp, gen.encode("ascii") + b"\n")
        os.replace(tmp, self.root / "CURRENT")  # <- commit point
        _fsync_dir(self.root)
        crashpoint("after_commit")
        self.cleanup()
        return final

    def cleanup(self) -> list[str]:
        """Keep the newest ``keep`` committed generations. Best effort: a reader holding a file
        open on Windows can block deletion; it is retried on the next run."""
        cur = self.current()
        if cur is None:
            return []
        committed = sorted(
            (p for p in self.generations_dir.iterdir() if _seq(p.name) <= _seq(cur)),
            key=lambda p: _seq(p.name),
        )
        removed = []
        for p in committed[: -self.keep]:
            crashpoint("during_cleanup")
            shutil.rmtree(p, ignore_errors=True)
            removed.append(p.name)
        return removed
