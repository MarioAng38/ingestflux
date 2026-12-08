"""Trusted reference export, computed straight from the generator (no HTTP, no engine code).

This is a deliberately separate, minimal implementation of the synthetic export contract
(docs/ADAPTERS.md, "synthetic"). Engine output is correct when its SHA-256 equals this digest.
"""

from __future__ import annotations

import csv
import hashlib
import io
from collections.abc import Iterator

from . import dataset as ds

HEADER = [
    "id",
    "revision",
    "updated_at",
    "title",
    "status",
    "priority",
    "tags",
    "owner_id",
    "owner_name",
    "description",
]


def _cell(value: object, formula_escape: bool) -> str:
    if value is None:
        return ""
    s = str(value)
    if formula_escape and isinstance(value, str) and s[:1] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + s
    return s


def expected_rows(
    spec: ds.DatasetSpec, formula_escape: bool = True, mutation: ds.Mutation | None = None
) -> Iterator[list[str]]:
    view = ds.View(spec, mutation)
    yield HEADER
    for i in view.indices:
        r = view.record(i)
        owner = view.resource(str(r["owner"]))
        tags = r["tags"]
        assert isinstance(tags, list)
        raw = [
            r["id"],
            r["revision"],
            r["updated_at"],
            r["title"],
            r["status"],
            r["priority"],
            "|".join(tags),
            owner["id"],
            owner["name"],
            r["description"],
        ]
        yield [_cell(v, formula_escape) for v in raw]


def expected_digest(
    spec: ds.DatasetSpec, formula_escape: bool = True, mutation: ds.Mutation | None = None
) -> tuple[str, int]:
    """Return (sha256 hex, data row count) of the expected CSV bytes."""
    h = hashlib.sha256()
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    rows = -1
    for row in expected_rows(spec, formula_escape, mutation):
        w.writerow(row)
        h.update(buf.getvalue().encode("utf-8"))
        buf.seek(0)
        buf.truncate()
        rows += 1
    return h.hexdigest(), rows


def main(argv: list[str] | None = None) -> None:
    import argparse
    import json

    p = argparse.ArgumentParser(prog="python -m ingestflux_sim.reference")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--records", type=int, default=1000)
    p.add_argument("--resources", type=int, default=50)
    p.add_argument("--description-bytes", type=int, default=200)
    a = p.parse_args(argv)
    spec = ds.DatasetSpec(a.seed, a.records, a.resources, a.description_bytes)
    digest, rows = expected_digest(spec)
    print(json.dumps({"sha256": digest, "rows": rows, "generator_version": ds.GENERATOR_VERSION}))


if __name__ == "__main__":
    main()
