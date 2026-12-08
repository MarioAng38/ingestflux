"""Cache module: identity sensitivity, faithful round-trip, refusal reasons."""

from __future__ import annotations

import dataclasses

from ingestflux.incremental import CacheReader, CacheWriter, Identity
from ingestflux.source import Record

BASE = Identity(1, "synthetic:http://h", "synthetic", "1", ("id", "v"), True)


def test_identity_changes_with_every_field():
    changes = {"format": 2, "source": "x", "adapter": "y", "mapping_version": "2",
               "columns": ("id", "w"), "formula_escape": False}  # fmt: skip
    prints = {dataclasses.replace(BASE, **{k: v}).fingerprint() for k, v in changes.items()}
    assert len(prints) == len(changes) and BASE.fingerprint() not in prints


def test_round_trip_preserves_values_and_types(tmp_path):
    w = CacheWriter(tmp_path / "c.sqlite", BASE)
    rows = [
        Record("a", "1", {"id": "a", "v": None}, {"http://h/r/1": "3"}),
        Record("b", "2", {"id": "b", "v": 7}, {}),
        Record("c", "1", {"id": "c", "v": 'Ünïcödé ✓ =x\n"q"'}, {}),
        Record("d", "1", {"id": "d", "v": True}, {}),
    ]
    w.add_many(rows)
    n, sha = w.close()
    manifest = {"generation": "g1", "cache": {"identity": BASE.fingerprint(), "sha256": sha}}
    (tmp_path / "cache.sqlite").write_bytes((tmp_path / "c.sqlite").read_bytes())
    reader, status = CacheReader.open(tmp_path, manifest, BASE)
    assert reader is not None and status == "warm: reusing cache of g1" and n == 4
    got = reader.lookup(["a", "b", "c", "d", "missing"])
    reader.close()
    assert {k: (v.revision, v.row, v.dependencies) for k, v in got.items()} == {
        r.id: (r.revision, r.row, r.dependencies) for r in rows
    }


def test_refusal_reasons(tmp_path):
    assert CacheReader.open(None, None, BASE) == (None, "cold: no previous generation")
    assert CacheReader.open(tmp_path, {"cache": None}, BASE)[1].startswith("cold: previous")
    other = dataclasses.replace(BASE, mapping_version="2")
    m = {"cache": {"identity": other.fingerprint(), "sha256": "x"}}
    assert CacheReader.open(tmp_path, m, BASE)[1].startswith("cold: incompatible")
    m = {"cache": {"identity": BASE.fingerprint(), "sha256": "x"}}
    assert CacheReader.open(tmp_path, m, BASE)[1].startswith("cold: cache unreadable")
