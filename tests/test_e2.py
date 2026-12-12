"""E2 reader tests against reviewed real-world corpus outcomes.

Unsupported encodings must fail with the hash-specific error and record number
recorded below. Every other fixture must decode completely.
"""

from __future__ import annotations

import hashlib
from functools import lru_cache
from pathlib import Path

import openyxdb
import pytest
from conftest import corpus_files
from openyxdb._openyxdb import Reader

ALL_FILES = corpus_files("e2")

if not ALL_FILES:
    pytest.skip("E2 corpus not available", allow_module_level=True)


# Reviewed strict-decoder baseline. Key by content hash so a renamed or
# replaced fixture cannot inherit an expected failure by accident.
KNOWN_UNSUPPORTED: dict[str, str] = {}


@lru_cache(maxsize=None)
def _digest(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def _supported_files() -> list[Path]:
    return [path for path in ALL_FILES if _digest(path) not in KNOWN_UNSUPPORTED]


def test_format_autodetect_smoke() -> None:
    """Every file in the E2 corpus must be detected as E2."""
    for path in ALL_FILES:
        with Reader(str(path)) as reader:
            assert reader.format == "E2", path.name


def test_schema_decodes_for_corpus() -> None:
    """Every reviewed E2 fixture must expose a schema."""
    for path in ALL_FILES:
        with Reader(str(path)) as reader:
            assert reader.schema, path.name


@pytest.mark.parametrize("path", ALL_FILES, ids=lambda p: p.name)
def test_num_records_matches_decoded_rows(path: Path) -> None:
    """``num_records`` must equal the number of rows the reader decodes."""
    with Reader(str(path)) as r:
        if r.format != "E2":
            pytest.skip("not an E2 file")
        declared = r.num_records
        expected_error = KNOWN_UNSUPPORTED.get(_digest(path))
        if expected_error:
            with pytest.raises(openyxdb.FormatError, match=expected_error):
                r.read_columns()
            return
        columns = r.read_columns()
    decoded = len(next(iter(columns.values()))) if columns else 0
    assert declared == decoded, path.name


def test_num_records_is_stable_across_calls() -> None:
    """Repeated reads must not change the reported record count."""
    for path in _supported_files():
        with Reader(str(path)) as r:
            if r.format != "E2":
                continue
            first = r.num_records
            if first == 0:
                continue
            assert r.num_records == first, path.name
            return
    pytest.skip("no non-empty E2 file in corpus")


def test_amazon_int32_prices_use_the_valid_exact_interpretation() -> None:
    """Verify reviewed Amazon Int32 price rows decode cleanly."""
    amazon_hash = "9291a2eb0e072dbfb8b49757b5f06374d6ef8af1470921b1ad05c254ddb16262"
    path = next((item for item in ALL_FILES if _digest(item) == amazon_hash), None)
    if path is None:
        pytest.skip("reviewed Amazon fixture not present")
    expected = {
        32: ("B0BLV1GNLN", 6_490, 9_990),
        43: ("B0B997FBZT", 35_999, 49_990),
        60: ("B0B15GSPQW", 47_990, 70_900),
    }
    for row, values in expected.items():
        with Reader(str(path)) as reader:
            columns = reader.read_columns_subset(
                ["product_id", "discounted_price", "actual_price"], row, 1
            )
        assert tuple(column[0] for column in columns.values()) == values


def test_limited_subset_read_does_not_change_num_records() -> None:
    """A windowed read must not redefine the file's total record count."""
    for path in _supported_files():
        with Reader(str(path)) as r:
            if r.format != "E2":
                continue
            total = r.num_records
            if total < 3:
                continue
            r.read_columns_subset(None, 0, 2)
            assert r.num_records == total, path.name
            return
    pytest.skip("no E2 file with >=3 records in corpus")


def test_read_columns_subset_projection() -> None:
    """Projection must return only the requested columns, in order."""
    for path in _supported_files():
        with Reader(str(path)) as r:
            schema = r.schema
            if len(schema) < 2:
                continue
            wanted = [schema[1].name, schema[0].name]
            cols = r.read_columns_subset(wanted, 0, 8)
            assert list(cols.keys()) == wanted
            return
    pytest.skip("no E2 file with >=2 columns in corpus")


def test_read_columns_subset_offset_limit() -> None:
    """Offset + limit must clamp gracefully."""
    for path in _supported_files():
        with Reader(str(path)) as r:
            cols = r.read_columns_subset(None, 0, 3)
            lengths = {len(v) for v in cols.values()}
            assert len(lengths) == 1
            assert next(iter(lengths)) <= 3
            return
    pytest.skip("no E2 file produced a window read")


def test_to_polars_smoke() -> None:
    """High-level ``to_polars`` must work end-to-end for at least one E2 file."""
    pytest.importorskip("polars")
    for path in _supported_files():
        df = openyxdb.to_polars(str(path))
        assert df.width >= 0
        return
    pytest.skip("no E2 file successfully converted via to_polars")


def test_scan_yxdb_matches_eager_read() -> None:
    """The lazy scan must return every row, matching the eager read."""
    pytest.importorskip("polars")
    checked = 0
    supported = _supported_files()
    for path in supported[:: max(1, len(supported) // 15)][:15]:
        ref = openyxdb.to_polars(str(path))
        got = openyxdb.scan_yxdb(str(path)).collect()
        assert got.columns == ref.columns, path.name
        assert got.height == ref.height, path.name
        assert got.equals(ref), path.name
        checked += 1
    assert checked > 0, "no E2 file exercised through scan_yxdb"


def test_scan_yxdb_head_matches_prefix() -> None:
    """Row-limit pushdown on an E2 scan must return the first k rows."""
    pytest.importorskip("polars")
    for path in _supported_files():
        ref = openyxdb.to_polars(str(path))
        if ref.height < 5:
            continue
        k = min(3, ref.height)
        got = openyxdb.scan_yxdb(str(path)).head(k).collect()
        assert got.height == k, path.name
        assert got.equals(ref.head(k)), path.name
        return
    pytest.skip("no E2 file with >=5 rows in corpus")
