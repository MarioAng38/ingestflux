"""Unit tests: config, CSV output, dataset determinism, engine invariants."""

from __future__ import annotations

import asyncio
import csv
import io
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from ingestflux.config import load_config
from ingestflux.engine import export
from ingestflux.errors import ConfigError, IntegrityError
from ingestflux.output import CsvSink, cell, verify_csv
from ingestflux.source import Page, Record, RecordRef
from ingestflux_sim import dataset as ds
from ingestflux_sim.reference import expected_digest

# --- config ----------------------------------------------------------------------------------


def test_config_layering(tmp_path):
    f = tmp_path / "c.toml"
    f.write_text("[source]\npage_size = 10\n[http]\nread_timeout_s = 2\n")
    env = {"INGESTFLUX_SOURCE_PAGE_SIZE": "20", "INGESTFLUX_TEST_CRASH_AT": "x"}
    cfg = load_config(f, {"output.keep_generations": "5"}, env=env)
    assert cfg.source.page_size == 20  # env beats file
    assert cfg.http.read_timeout_s == 2.0  # int accepted for float
    assert cfg.output.keep_generations == 5
    assert load_config(f, {"source.page_size": "30"}, env=env).source.page_size == 30


@pytest.mark.parametrize(
    ("sets", "msg"),
    [
        ({"source.page_sise": "1"}, "unknown key"),
        ({"sauce.page_size": "1"}, "unknown config section"),
        ({"source.page_size": "0"}, "page_size"),
        ({"source.page_size": "ten"}, "cannot parse"),
        ({"source.allow_insecure_loopback": "yes"}, "cannot parse"),
    ],
)
def test_config_rejects_bad_input(sets, msg):
    with pytest.raises(ConfigError, match=msg):
        load_config(None, sets, env={})


def test_config_rejects_wrong_toml_type(tmp_path):
    f = tmp_path / "c.toml"
    f.write_text('[source]\npage_size = "10"\n')
    with pytest.raises(ConfigError, match="expected int"):
        load_config(f, env={})


# --- CSV output ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "escaped"),
    [
        (None, ""),
        (True, "true"),
        (False, "false"),
        (3, "3"),
        (-1, "-1"),
        (0.5, "0.5"),
        ("=SUM(A1)", "'=SUM(A1)"),
        ("+x", "'+x"),
        ("-x", "'-x"),
        ("@x", "'@x"),
        ("\tx", "'\tx"),
        ("\rx", "'\rx"),
        ("plain", "plain"),
        ("a=b", "a=b"),
        ("", ""),
    ],
)
def test_cell(value, escaped):
    assert cell(value, formula_escape=True) == escaped


def test_cell_raw_mode_and_non_scalar():
    assert cell("=1", formula_escape=False) == "=1"
    with pytest.raises(IntegrityError):
        cell([1], formula_escape=True)  # type: ignore[arg-type]


def test_csv_round_trip_of_hostile_strings(tmp_path):
    p = tmp_path / "x.csv"
    sink = CsvSink(p, ("id", "v"), formula_escape=False)
    for i, v in enumerate(ds.TRICKY):
        sink.write({"id": str(i), "v": v})
    sink.close()
    with p.open(encoding="utf-8", newline="") as f:
        rows = list(csv.reader(f))
    assert [r[1] for r in rows[1:]] == list(ds.TRICKY)
    assert verify_csv(p, ("id", "v"))[0] == len(ds.TRICKY)


def test_csv_schema_mismatch_and_truncation(tmp_path):
    p = tmp_path / "x.csv"
    sink = CsvSink(p, ("a", "b"), formula_escape=True)
    with pytest.raises(IntegrityError):
        sink.write({"a": 1})
    sink.write({"a": 1, "b": 2})
    sink.close()
    p.write_bytes(p.read_bytes() + b"3\n")  # a short row
    with pytest.raises(IntegrityError, match="fields"):
        verify_csv(p, ("a", "b"))


# --- dataset ---------------------------------------------------------------------------------


def test_dataset_is_deterministic_and_seed_sensitive():
    a = ds.DatasetSpec(seed=1, records=50)
    assert ds.record(a, "R0000007") == ds.record(a, "R0000007")
    assert ds.record(a, "R0000007") != ds.record(ds.DatasetSpec(seed=2), "R0000007")
    assert ds.record(a, "R0000007", 1) != ds.record(a, "R0000007", 2)


def test_reference_digest_is_pinned():
    """Changing generated content must bump GENERATOR_VERSION and this pin together."""
    digest, rows = expected_digest(ds.DatasetSpec(seed=1, records=200))
    assert rows == 200
    assert (ds.GENERATOR_VERSION, digest) == ("1", PINNED_DIGEST_SEED1_200)


PINNED_DIGEST_SEED1_200 = "64fd86599a7e861d6e35c84afe3b9badf8dcdf031884b91d9459991c7495abed"


def test_generated_data_exercises_hostile_values():
    spec = ds.DatasetSpec(seed=1, records=2000)
    titles = {ds.record(spec, ds.record_id(i))["title"] for i in range(spec.records)}
    assert {"=SUM(1,2)", "Line\nbreak", 'Quote "inside"', "Ünïcödé ✓ 測試 🚀"} <= titles
    priorities = {ds.record(spec, ds.record_id(i))["priority"] for i in range(spec.records)}
    assert None in priorities


# --- engine invariants with a scripted in-memory adapter ---------------------------------------


class ScriptedAdapter:
    name = "scripted"
    columns: tuple[str, ...] = ("id", "revision")
    snapshot_tokens = False

    def __init__(self, pages: list[Page], details: dict[str, Record]) -> None:
        self._pages, self._details = pages, details

    async def pages(self, http) -> AsyncIterator[Page]:  # type: ignore[no-untyped-def]
        for p in self._pages:
            yield p

    async def fetch(self, http, ref: RecordRef) -> Record:  # type: ignore[no-untyped-def]
        return self._details[ref.id]


def _rec(i: str, rev: str = "1") -> Record:
    return Record(i, rev, {"id": i, "revision": rev})


def _run(tmp_path: Path, adapter: ScriptedAdapter) -> dict:  # type: ignore[type-arg]
    cfg = load_config(
        None,
        {"output.directory": str(tmp_path), "source.base_url": "https://example.invalid"},
        env={},
    )
    return asyncio.run(export(cfg, adapter))  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("pages", "details", "msg"),
    [
        ([Page([RecordRef("a", "1")])], {"a": _rec("a", "2")}, "revision"),
        ([Page([RecordRef("a", "1")])], {"a": _rec("b")}, "id/revision"),
        ([Page([RecordRef("a", "1")], number=2)], {"a": _rec("a")}, "expected page 1"),
        ([Page([RecordRef("a", "1")], total=2)], {"a": _rec("a")}, "declared 2"),
        (
            [Page([RecordRef("a", "1")], total=1), Page([], total=3)],
            {"a": _rec("a")},
            "total changed",
        ),
        (
            [Page([RecordRef("a", "1")], snapshot="s1"), Page([], snapshot="s2")],
            {"a": _rec("a")},
            "snapshot token changed",
        ),
    ],
)
def test_engine_rejects_inconsistent_sources(tmp_path, pages, details, msg):
    with pytest.raises(IntegrityError, match=msg):
        _run(tmp_path, ScriptedAdapter(pages, details))
    assert not (tmp_path / "CURRENT").exists()


def test_engine_rejects_staged_file_that_lost_rows(tmp_path, monkeypatch):
    """Guards the re-read check: a writer that silently drops a row must not publish."""
    import ingestflux.engine as engine

    class LossySink(CsvSink):
        def write(self, row):  # type: ignore[no-untyped-def]
            if row["id"] == "b":
                self.rows += 1  # pretend success
                return
            super().write(row)

    monkeypatch.setattr(engine, "CsvSink", LossySink)
    refs = [RecordRef(i, "1") for i in "abc"]
    with pytest.raises(IntegrityError, match="staged 2 rows, processed 3"):
        _run(tmp_path, ScriptedAdapter([Page(refs)], {i: _rec(i) for i in "abc"}))
    assert not (tmp_path / "CURRENT").exists()


def test_engine_reports_best_effort_without_snapshot_contract(tmp_path):
    m = _run(
        tmp_path,
        ScriptedAdapter([Page([RecordRef("a", "1")], snapshot="s", total=1)], {"a": _rec("a")}),
    )
    assert m["consistency"] == "best_effort"  # token observed, but no contractual guarantee
    assert (
        io.StringIO((tmp_path / "generations" / m["generation"] / "records.csv").read_text()).read()
        == "id,revision\na,1\n"
    )
