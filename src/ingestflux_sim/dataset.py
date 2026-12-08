"""Deterministic synthetic dataset.

Every record is derived from ``(seed, record_id, revision)`` alone, so the server never needs to
hold the dataset in memory and any process can regenerate any record. ``random.Random`` seeded with
a ``str`` hashes the seed with SHA-512, which is stable across platforms and independent of
``PYTHONHASHSEED``.

Bump ``GENERATOR_VERSION`` whenever generated content changes; the pinned digest test enforces it.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

GENERATOR_VERSION = "1"

STATUSES = ("draft", "active", "blocked", "done", "archived")
WORDS = (
    "alpha",
    "bravo",
    "cache",
    "delta",
    "engine",
    "fetch",
    "gamma",
    "harbor",
    "index",
    "join",
    "kernel",
    "lambda",
    "matrix",
    "node",
    "orbit",
    "packet",
    "quorum",
    "relay",
    "shard",
    "token",
)
# Deliberately hostile cell values: CSV metacharacters, Unicode, spreadsheet formula prefixes.
TRICKY = (
    "Comma, inside",
    'Quote "inside"',
    "Line\nbreak",
    "Crlf\r\nbreak",
    "Ünïcödé ✓ 測試 🚀",
    "=SUM(1,2)",
    "+cmd",
    "-1",
    "@ref",
    "\tTabbed",
    "  padded  ",
    "",
)
TAGS = ("api", "backend", "ui", "perf", "security", "docs", "infra", "data")
BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class DatasetSpec:
    seed: int = 1
    records: int = 1000
    resources: int = 50
    description_bytes: int = 200

    def __post_init__(self) -> None:
        if not (0 <= self.records <= 9_999_999):
            raise ValueError("records must be in [0, 9999999]")
        if self.resources < 1 or self.description_bytes < 0:
            raise ValueError("resources must be >= 1 and description_bytes >= 0")


def record_id(index: int) -> str:
    """0-based index -> id. Zero padding makes lexical order equal numeric order."""
    return f"R{index + 1:07d}"


def record_index(rid: str) -> int | None:
    if len(rid) != 8 or rid[0] != "R" or not rid[1:].isdigit():
        return None
    return int(rid[1:]) - 1


def resource_id(index: int) -> str:
    return f"U{index + 1:05d}"


def resource_index(uid: str) -> int | None:
    if len(uid) != 6 or uid[0] != "U" or not uid[1:].isdigit():
        return None
    return int(uid[1:]) - 1


def record(spec: DatasetSpec, rid: str, revision: int = 1) -> dict[str, object]:
    rng = random.Random(f"record:{spec.seed}:{rid}:{revision}")
    if rng.random() < 0.08:
        title = rng.choice(TRICKY)
    else:
        title = " ".join(rng.choice(WORDS) for _ in range(rng.randint(2, 6))).capitalize()
    # Skewed owner distribution: low-numbered resources are referenced far more often.
    owner = resource_id(min(spec.resources - 1, int(spec.resources ** rng.random()) - 1))
    words: list[str] = []
    size = 0
    while size < spec.description_bytes:
        w = rng.choice(WORDS)
        words.append(w)
        size += len(w) + 1
    updated = BASE_TIME + timedelta(seconds=rng.randrange(365 * 86400))
    return {
        "id": rid,
        "revision": revision,
        "updated_at": updated.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "title": title,
        "status": rng.choice(STATUSES),
        "priority": None if rng.random() < 0.1 else rng.randint(1, 5),
        "tags": sorted(rng.sample(TAGS, rng.randint(0, 3))),
        "owner": owner,
        "description": " ".join(words)[: spec.description_bytes],
    }


def resource(spec: DatasetSpec, uid: str, revision: int = 1) -> dict[str, object]:
    rng = random.Random(f"resource:{spec.seed}:{uid}:{revision}")
    return {
        "id": uid,
        "revision": revision,
        "name": f"Team {rng.choice(WORDS).capitalize()} {uid[1:]}",
        "kind": "team",
    }


@dataclass(frozen=True)
class Mutation:
    """A deterministic change set applied to the base dataset (epoch 0 = unchanged).

    Membership is decided per id by a seeded draw, so any process can recompute the mutated
    dataset. Changed records and changed resources get revision ``1 + epoch`` (new content);
    inserted records get ids after the base range; deleted records disappear from the listing
    and their detail endpoint returns 404. ``resource_change`` changes linked resources *without*
    changing the revision of any record that links to them.
    """

    epoch: int = 0
    change: float = 0.0  # fraction of base records whose content and revision change
    insert: int = 0  # number of new records
    delete: float = 0.0  # fraction of base records removed
    resource_change: float = 0.0  # fraction of linked resources whose content changes

    def __post_init__(self) -> None:
        for f in (self.change, self.delete, self.resource_change):
            if not 0.0 <= f <= 1.0:
                raise ValueError("mutation fractions must be in [0, 1]")
        if self.epoch < 0 or self.insert < 0:
            raise ValueError("epoch and insert must be >= 0")


def _drawn(spec: DatasetSpec, m: Mutation, kind: str, key: str, fraction: float) -> bool:
    if m.epoch == 0 or fraction <= 0.0:
        return False
    return random.Random(f"mutation:{spec.seed}:{m.epoch}:{kind}:{key}").random() < fraction


class View:
    """The dataset as the API currently serves it: base spec plus one mutation."""

    def __init__(self, spec: DatasetSpec, mutation: Mutation | None = None) -> None:
        self.spec = spec
        self.m = mutation or Mutation()
        m = self.m
        if spec.records + m.insert > 9_999_999:
            raise ValueError("too many records")
        self.indices = [
            i for i in range(spec.records) if not _drawn(spec, m, "delete", str(i), m.delete)
        ] + list(range(spec.records, spec.records + m.insert))
        self._present = set(self.indices)

    def __len__(self) -> int:
        return len(self.indices)

    def exists(self, index: int) -> bool:
        return index in self._present

    def record_revision(self, index: int) -> int:
        changed = index < self.spec.records and _drawn(
            self.spec, self.m, "change", str(index), self.m.change
        )
        return 1 + self.m.epoch if changed else 1

    def record(self, index: int) -> dict[str, object]:
        return record(self.spec, record_id(index), self.record_revision(index))

    def resource_revision(self, uid: str) -> int:
        changed = _drawn(self.spec, self.m, "resource", uid, self.m.resource_change)
        return 1 + self.m.epoch if changed else 1

    def resource(self, uid: str) -> dict[str, object]:
        return resource(self.spec, uid, self.resource_revision(uid))
