"""CSV output: streaming writer plus an independent on-disk verification pass.

Format contract: UTF-8 (no BOM), ``\\n`` line endings, RFC 4180-style minimal quoting, header row
first. ``None`` -> empty cell (indistinguishable from an empty string by design; documented).
Booleans -> ``true``/``false``. With formula escaping on, *string* cells beginning with
``= + - @ TAB CR`` are prefixed with ``'`` so spreadsheets do not evaluate them.
"""

from __future__ import annotations

import csv
import hashlib
import os
from collections.abc import Mapping
from pathlib import Path

from .errors import IntegrityError
from .source import Scalar

_FORMULA_PREFIXES = ("=", "+", "-", "@", "\t", "\r")


def cell(value: Scalar, formula_escape: bool) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return repr(value) if isinstance(value, float) else str(value)
    if isinstance(value, str):
        if formula_escape and value.startswith(_FORMULA_PREFIXES):
            return "'" + value
        return value
    raise IntegrityError(f"non-scalar output value of type {type(value).__name__}")


class CsvSink:
    def __init__(self, path: Path, columns: tuple[str, ...], formula_escape: bool) -> None:
        self.path = path
        self.columns = columns
        self._escape = formula_escape
        self._keys = set(columns)
        self._file = path.open("w", encoding="utf-8", newline="")
        self._writer = csv.writer(self._file, lineterminator="\n")
        self._writer.writerow(columns)
        self.rows = 0

    def write(self, row: Mapping[str, Scalar]) -> None:
        if row.keys() != self._keys:
            raise IntegrityError(f"row columns {sorted(row)} do not match schema")
        self._writer.writerow([cell(row[c], self._escape) for c in self.columns])
        self.rows += 1

    def write_many(self, rows: list[dict[str, Scalar]]) -> None:
        for row in rows:
            self.write(row)

    def close(self, durable: bool = True) -> None:
        if self._file.closed:
            return
        self._file.flush()
        if durable:
            os.fsync(self._file.fileno())
        self._file.close()


def verify_csv(path: Path, columns: tuple[str, ...]) -> tuple[int, int, str]:
    """Re-read the staged file: check header and row shape; return (rows, bytes, sha256)."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    rows = 0
    with path.open(encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        if tuple(next(reader, ())) != columns:
            raise IntegrityError("staged CSV header does not match schema")
        for row in reader:
            if len(row) != len(columns):
                raise IntegrityError(f"staged CSV row {rows + 1} has {len(row)} fields")
            rows += 1
    return rows, path.stat().st_size, h.hexdigest()
