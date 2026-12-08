"""Persistent incremental cache, stored *inside* each generation (ADR 0010).

Every generation directory carries ``cache.sqlite``: for each published record its listing
revision, the rendered output row, and the revisions of the linked resources the row was built
from. It is written in staging next to ``records.csv`` and published by the same ``CURRENT``
replace, so output and cache can never come from different generations; a crash discards both.

A cached row is reused only if all of these hold, otherwise the record is fetched again:
  * the cache's identity (format, source, adapter, mapping version, columns, output options)
    equals the current run's - otherwise the whole cache is ignored ("incompatible");
  * the file's SHA-256 equals the one recorded in that generation's manifest - otherwise it is
    ignored ("corrupt"); it is never repaired or partially trusted;
  * the record's listing revision equals the cached revision;
  * every dependency (linked resource) still has the cached revision, revalidated once per run
    per distinct resource.
The cache is an optimisation, never a source of truth: any doubt means a cold (full) fetch.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import sqlite3
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from .source import Record, Scalar

FORMAT = 2  # 2: identity includes the wire family
FILE = "cache.sqlite"
_LOOKUP_CHUNK = 500  # ids per IN (...) query; well under SQLite's variable limit


@dataclass(frozen=True)
class Identity:
    format: int
    source: str
    adapter: str
    mapping_version: str
    columns: tuple[str, ...]
    formula_escape: bool
    wire: str = "rest"  # wire family: dependency keys differ between REST and gRPC

    def fingerprint(self) -> str:
        raw = json.dumps(asdict(self), sort_keys=True).encode()
        return hashlib.sha256(raw).hexdigest()[:24]


@dataclass(frozen=True)
class CachedRow:
    revision: str
    row: dict[str, Scalar]
    dependencies: dict[str, str]


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


class CacheReader:
    """Read-only access to the previous generation's cache. Construct with ``open``."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    @classmethod
    def open(
        cls, gen_dir: Path | None, manifest: dict[str, Any] | None, identity: Identity
    ) -> tuple[CacheReader | None, str]:
        """(reader, status). Status explains why the cache is or is not used."""
        if gen_dir is None or manifest is None:
            return None, "cold: no previous generation"
        meta = manifest.get("cache")
        if not isinstance(meta, dict):
            return None, "cold: previous generation has no cache"
        if meta.get("identity") != identity.fingerprint():
            return None, "cold: incompatible cache (format, source, mapping or output changed)"
        path = gen_dir / FILE
        try:
            if file_sha256(path) != meta.get("sha256"):
                return None, "cold: cache checksum mismatch (corrupt), ignored"
            conn = sqlite3.connect(f"file:{path.as_posix()}?mode=ro&immutable=1", uri=True)
            stored = dict(conn.execute("SELECT key, value FROM meta").fetchall())
            if stored.get("identity") != identity.fingerprint():
                conn.close()
                return None, "cold: cache metadata does not match its manifest, ignored"
        except (OSError, sqlite3.Error):
            return None, "cold: cache unreadable, ignored"
        return cls(conn), f"warm: reusing cache of {manifest.get('generation')}"

    def lookup(self, ids: list[str]) -> dict[str, CachedRow]:
        out: dict[str, CachedRow] = {}
        for i in range(0, len(ids), _LOOKUP_CHUNK):
            chunk = ids[i : i + _LOOKUP_CHUNK]
            marks = ",".join("?" * len(chunk))
            q = f"SELECT id, revision, row, deps FROM records WHERE id IN ({marks})"  # noqa: S608
            for rid, rev, row, deps in self._conn.execute(q, chunk):
                out[rid] = CachedRow(rev, json.loads(row), json.loads(deps))
        return out

    def close(self) -> None:
        self._conn.close()


class CacheWriter:
    """Writes the new generation's cache in staging. Used from one thread at a time."""

    def __init__(self, path: Path, identity: Identity) -> None:
        self.path = path
        path.unlink(missing_ok=True)
        # Staging is disposable (a crash discards it), so no journal; durability comes from the
        # fsync in close() before the generation is committed.
        self._conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._conn.execute("PRAGMA journal_mode=OFF")
        self._conn.execute("PRAGMA synchronous=OFF")
        self._conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        self._conn.execute(
            "CREATE TABLE records (id TEXT PRIMARY KEY, revision TEXT NOT NULL, "
            "row TEXT NOT NULL, deps TEXT NOT NULL)"
        )
        self._conn.executemany(
            "INSERT INTO meta VALUES (?, ?)",
            [("identity", identity.fingerprint()), ("format", str(FORMAT))],
        )
        self._conn.execute("BEGIN")
        self.rows = 0

    def add_many(self, records: list[Record]) -> None:
        self._conn.executemany(
            "INSERT INTO records VALUES (?, ?, ?, ?)",
            [
                (r.id, r.revision, json.dumps(r.row), json.dumps(r.dependencies, sort_keys=True))
                for r in records
            ],
        )
        self.rows += len(records)

    def close(self) -> tuple[int, str]:
        """Commit, close, fsync; return (rows actually stored - counted from the file, not
        self-reported - and the file's SHA-256)."""
        self._conn.execute("COMMIT")
        (stored,) = self._conn.execute("SELECT COUNT(*) FROM records").fetchone()
        self._conn.close()
        fd = os.open(self.path, os.O_RDWR)  # Windows: FlushFileBuffers needs write access
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return int(stored), file_sha256(self.path)

    def abort(self) -> None:
        with contextlib.suppress(sqlite3.Error):
            self._conn.close()
        self.path.unlink(missing_ok=True)
