"""Focused tests for strict E2 record framing and ambiguity handling."""

from __future__ import annotations

import datetime
import struct
from pathlib import Path

import pytest

import openyxdb

from openyxdb._openyxdb import Reader


def _snappy_literal(data: bytes) -> bytes:
    """Encode one raw Snappy literal, sufficient for the tiny test blocks."""
    remaining = len(data)
    varint = bytearray()
    while remaining >= 0x80:
        varint.append((remaining & 0x7F) | 0x80)
        remaining >>= 7
    varint.append(remaining)

    size_minus_one = len(data) - 1
    if len(data) <= 60:
        tag = bytes([size_minus_one << 2])
    else:
        width = max(1, (size_minus_one.bit_length() + 7) // 8)
        tag = bytes([(59 + width) << 2]) + size_minus_one.to_bytes(width, "little")
    return bytes(varint) + tag + data


def _write_e2(path: Path, fields: list[tuple[str, str]], record: bytes,
              *, record_count: int = 1, trailer: bytes = b"\x00YXE2",
              xml_override: str | None = None, extra_record_bytes: bytes = b"") -> Path:
    xml = xml_override.encode() if xml_override is not None else (
        "<MetaInfo><RecordInfo>"
        + "".join(
            f'<Field name="{name}" type="{type_name}" size="64"/>'
            for name, type_name in fields
        )
        + "</RecordInfo></MetaInfo>"
    ).encode()
    header = bytearray(100)
    header[:24] = b"Alteryx e2 Database file"
    struct.pack_into("<I", header, 64, 0x00440208)
    struct.pack_into("<I", header, 96, len(xml))
    block = (b"\0" * 4 + struct.pack("<II", record_count, len(record)) + record
             + extra_record_bytes)
    compressed = b"\x0a" + _snappy_literal(block)
    path.write_bytes(
        header + xml + b"\x02" + struct.pack("<I", len(compressed))
        + compressed + trailer
    )
    return path


def test_mixed_int32_widths_have_one_exact_parse(tmp_path: Path) -> None:
    path = _write_e2(
        tmp_path / "mixed.yxdb",
        [("annual", "Int32"), ("weekly", "Int32")],
        bytes.fromhex("09 C0 CD 17 00 08 30 75"),
    )
    with Reader(str(path)) as reader:
        assert reader.read_columns() == {
            "annual": [1_560_000],
            "weekly": [30_000],
        }


def test_negative_two_byte_and_four_byte_integers(tmp_path: Path) -> None:
    path = _write_e2(
        tmp_path / "neg-ints.yxdb",
        [
            ("i16_neg2", "Int16"),
            ("i32_neg2", "Int32"),
            ("i64_neg2", "Int64"),
            ("i64_pos4", "Int64"),
            ("i32_neg4", "Int32"),
            ("i64_neg8", "Int64"),
        ],
        (
            bytes.fromhex("08 CA FF")  # -54 as 2-byte signed
            + bytes.fromhex("08 CA FF")  # -54 as 2-byte signed
            + bytes.fromhex("08 CA FF")  # -54 as 2-byte signed
            + bytes.fromhex("09 1C DC 00 00")  # 56,348 as 4-byte signed
            + b"\x09" + struct.pack("<i", -50_000)
            + b"\x0a" + struct.pack("<q", -10_000_000_000)
        ),
    )
    with Reader(str(path)) as reader:
        assert reader.read_columns() == {
            "i16_neg2": [-54],
            "i32_neg2": [-54],
            "i64_neg2": [-54],
            "i64_pos4": [56_348],
            "i32_neg4": [-50_000],
            "i64_neg8": [-10_000_000_000],
        }


def test_one_byte_prefix_is_unsigned_for_all_integer_types(tmp_path: Path) -> None:
    path = _write_e2(
        tmp_path / "u8-ints.yxdb",
        [("b", "Byte"), ("i16", "Int16"), ("i32", "Int32"), ("i64", "Int64")],
        bytes.fromhex("07 C8 07 C8 07 FF 07 FF"),
    )
    with Reader(str(path)) as reader:
        assert reader.read_columns() == {
            "b": [200],
            "i16": [200],
            "i32": [255],
            "i64": [255],
        }


def test_integer_prefix_wider_than_field_type_raises(tmp_path: Path) -> None:
    cases = [
        ("Byte", bytes.fromhex("08 01 00")),
        ("Int16", bytes.fromhex("09 01 00 00 00")),
        ("Int32", bytes.fromhex("0A 01 00 00 00 00 00 00 00")),
        ("Int64", bytes.fromhex("0B 01 02 03 04")),
    ]
    for field_type, payload in cases:
        path = _write_e2(tmp_path / f"wide-{field_type}.yxdb", [("v", field_type)], payload)
        with Reader(str(path)) as reader:
            with pytest.raises(openyxdb.FormatError, match="E2 Int:"):
                reader.read_columns()


def test_int32_before_date_needs_no_date_flag(tmp_path: Path) -> None:
    # 4-byte Int32 ending in 0x00 followed directly by Date 2016-09-05.
    path = _write_e2(
        tmp_path / "int-then-date.yxdb",
        [("id", "Int32"), ("d", "Date")],
        bytes.fromhex("09 41 9A 01 00 0D 7A A6 00"),
    )
    with Reader(str(path)) as reader:
        assert reader.read_columns() == {
            "id": [105_025],
            "d": [datetime.date(2016, 9, 5)],
        }


def test_float_zero_prefix_0x06_decodes(tmp_path: Path) -> None:
    path = _write_e2(
        tmp_path / "float-zero.yxdb",
        [("z", "Float"), ("n", "Float"), ("v", "Float")],
        b"\x06\x4b\x0b" + struct.pack("<f", 1.5),
    )
    with Reader(str(path)) as reader:
        assert reader.read_columns() == {"z": [0.0], "n": [None], "v": [1.5]}


def test_float_rejects_old_prefixes_and_truncated_payload(tmp_path: Path) -> None:
    for prefix in (0x07, 0x08, 0x09, 0x0A, 0x0C):
        path = _write_e2(
            tmp_path / f"float-bad-{prefix:02x}.yxdb",
            [("v", "Float")],
            bytes([prefix, 0, 0, 0, 0]),
        )
        with Reader(str(path)) as reader:
            with pytest.raises(openyxdb.FormatError, match="E2 Float: invalid prefix"):
                reader.read_columns()
    trunc = _write_e2(tmp_path / "float-trunc.yxdb", [("v", "Float")], b"\x0b\x01\x02\x03")
    with Reader(str(trunc)) as reader:
        with pytest.raises(openyxdb.FormatError):
            reader.read_columns()


def test_truncated_integer_payloads_raise(tmp_path: Path) -> None:
    cases = [
        ("Int32", b"\x09\x01\x02\x03"),
        ("Int64", b"\x0a\x01\x02\x03\x04"),
    ]
    for field_type, payload in cases:
        path = _write_e2(tmp_path / f"trunc-{field_type}.yxdb", [("v", field_type)], payload)
        with Reader(str(path)) as reader:
            with pytest.raises(openyxdb.FormatError):
                reader.read_columns()


def test_invalid_integer_prefix_does_not_become_null(tmp_path: Path) -> None:
    path = _write_e2(tmp_path / "invalid-int.yxdb", [("value", "Int32")], b"\0")
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="E2 Int: invalid prefix"):
            reader.read_columns()


def test_trailing_record_bytes_raise(tmp_path: Path) -> None:
    path = _write_e2(tmp_path / "trailing.yxdb", [("value", "Int32")], b"\x07\x2a\x00")
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="trailing byte"):
            reader.read_columns()


def test_nine_byte_inline_blob_is_not_treated_as_reference(tmp_path: Path) -> None:
    payload = b"123456789"
    path = _write_e2(tmp_path / "inline-blob.yxdb", [("value", "Blob")], b"\x89" + payload)
    with Reader(str(path)) as reader:
        assert reader.read_columns() == {"value": [payload]}


def test_unresolved_blob_reference_raises(tmp_path: Path) -> None:
    path = _write_e2(
        tmp_path / "unresolved-blob.yxdb",
        [("value", "Blob")],
        b"\x12" + b"\0" * 8,
    )
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="unresolved file-offset blob reference"):
            reader.read_columns()


def test_record_count_is_bounded_by_block_framing(tmp_path: Path) -> None:
    path = _write_e2(
        tmp_path / "record-count.yxdb",
        [("value", "Int32")],
        b"",
        record_count=0xFFFFFFFF,
    )
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="record count exceeds"):
            _ = reader.num_records


def test_byte_values_above_127_are_unsigned(tmp_path: Path) -> None:
    path = _write_e2(tmp_path / "byte.yxdb", [("b", "Byte")], b"\x07\xc8")
    with Reader(str(path)) as reader:
        assert reader.read_columns() == {"b": [200]}


def test_time_with_fraction_raises(tmp_path: Path) -> None:
    centi = 360055
    path = _write_e2(
        tmp_path / "frac.yxdb", [("t", "Time")], b"\x0f" + centi.to_bytes(3, "little")
    )
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="sub-second"):
            reader.read_columns()


def test_time_of_30_hours_raises(tmp_path: Path) -> None:
    centi = 30 * 3600 * 100
    path = _write_e2(
        tmp_path / "hours.yxdb", [("t", "Time")], b"\x0f" + centi.to_bytes(3, "little")
    )
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="24 hours"):
            reader.read_columns()


def test_whole_second_time_reads(tmp_path: Path) -> None:
    centi = 3661 * 100
    path = _write_e2(
        tmp_path / "ok.yxdb", [("t", "Time")], b"\x0f" + centi.to_bytes(3, "little")
    )
    with Reader(str(path)) as reader:
        assert reader.read_columns() == {"t": [datetime.time(1, 1, 1)]}


def test_datetime_with_fraction_raises(tmp_path: Path) -> None:
    raw = (45000 << 24) | 55
    path = _write_e2(
        tmp_path / "dt.yxdb", [("t", "DateTime")], b"\x0d" + raw.to_bytes(5, "little")
    )
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="sub-second"):
            reader.read_columns()


def test_missing_end_marker_raises(tmp_path: Path) -> None:
    path = _write_e2(
        tmp_path / "cut.yxdb", [("value", "Blob")], b"\x89" + b"123456789", trailer=b""
    )
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="end-of-data marker"):
            reader.read_columns()
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="end-of-data marker"):
            reader.num_records


def test_missing_trailer_raises(tmp_path: Path) -> None:
    path = _write_e2(
        tmp_path / "notrailer.yxdb", [("value", "Blob")], b"\x89" + b"123456789",
        trailer=b"\x00",
    )
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="trailer"):
            reader.read_columns()


def test_wrong_trailer_raises(tmp_path: Path) -> None:
    path = _write_e2(
        tmp_path / "badtrailer.yxdb", [("value", "Blob")], b"\x89" + b"123456789",
        trailer=b"\x00ABCD",
    )
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="YXE2"):
            reader.read_columns()


def test_bytes_after_last_record_raise(tmp_path: Path) -> None:
    path = _write_e2(
        tmp_path / "extra.yxdb", [("value", "Blob")], b"\x89" + b"123456789",
        extra_record_bytes=b"\x00\x00",
    )
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="unread bytes"):
            reader.read_columns()


def test_field_without_a_name_raises(tmp_path: Path) -> None:
    xml = '<MetaInfo><RecordInfo><Field type="Blob" size="64"/></RecordInfo></MetaInfo>'
    path = _write_e2(tmp_path / "noname.yxdb", [], b"\x89" + b"123456789", xml_override=xml)
    with pytest.raises(openyxdb.FormatError, match="no name or no type"):
        Reader(str(path))


def test_attribute_names_match_whole_words(tmp_path: Path) -> None:
    # 'rename' must not be read as 'name'.
    xml = (
        '<MetaInfo><RecordInfo><Field rename="x" name="real" type="Blob" size="64"/>'
        "</RecordInfo></MetaInfo>"
    )
    path = _write_e2(tmp_path / "attr.yxdb", [], b"\x89" + b"123456789", xml_override=xml)
    with Reader(str(path)) as reader:
        assert [f.name for f in reader.schema] == ["real"]


def test_empty_block_with_payload_raises(tmp_path: Path) -> None:
    path = _write_e2(
        tmp_path / "empty-payload.yxdb", [("value", "Blob")], b"\x89" + b"123456789",
        record_count=0,
    )
    with Reader(str(path)) as reader:
        with pytest.raises(openyxdb.FormatError, match="declares no records"):
            reader.read_columns()
