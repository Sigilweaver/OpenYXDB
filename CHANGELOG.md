# Changelog

All notable changes to this project will be documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
This project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [2.0.1] - 2026-12-26

### Fixed

- E2 reader: compact integers now decode using width tags (`0x06` = 0, `0x07` =
  1-byte unsigned, `0x08` = 2-byte signed LE, `0x09` = 4-byte signed LE, `0x0A`
  = 8-byte signed LE) instead of `prefix - base`, and `Float` accepts `0x06`
  for `0.0` alongside `0x0B` for 4-byte IEEE-754 floats. This resolves the
  "ambiguous Int32 encoding" and trailing-byte refusals on mixed-width records,
  removes the obsolete base-detection and date-flag heuristics, and fixes
  silent misdecoding of negative 2-byte values in `Int32`/`Int64` columns
  (previously zero-extended instead of sign-extended, e.g. `-54` read as
  `65482`).

### Changed

- `CITATION.cff` identifies the Zenodo concept DOI (10.5281/zenodo.20470610),
  which resolves to the latest archived version, instead of the DOI of the
  1.4.1 version record.
- `CITATION.cff` now gives the license as GPL-3.0-only, matching `LICENSE`. It
  listed Apache-2.0.

## [2.0.0] - 2026-11-19

### Security

- Reading a crafted E1 `.yxdb` file could corrupt heap memory: compression
  chunk lengths, the metadata length and the record block index were trusted
  and used to size reads into fixed buffers (GHSA-6q2j-23mc-2h87). Every
  release up to 1.5.0 is affected. The E1 and E2 readers now validate these
  values against the file and the schema; see the E1 and E2 entries under
  Fixed.

### Added

- Exception hierarchy: `OpenYXDBError` (a `ValueError`) with subclasses
  `OpenYXDBIOError` (also an `OSError`), `FormatError`, `SchemaError`,
  `ConversionError` and `UnsupportedError`. The set of subclasses may grow, so
  catch `OpenYXDBError`.
- `SRC::Error` carries an `ErrorKind` (`GetKind()`) that the Python bindings
  map to those classes.
- A missing or unreadable file raises `OpenYXDBFileNotFoundError` or
  `OpenYXDBPermissionError`, which are also `FileNotFoundError` and
  `PermissionError`, with `errno` and `filename` set.
- `ReadOptions` and `WriteOptions` (keyword-only, immutable) passed as
  `options=` to `Reader`, `Writer` and every `to_*`, `from_*`, `scan_yxdb`,
  `sink_yxdb`, `read_yxdb` and `write_yxdb` function. `leniency` takes a
  `Leniency` flag set; strict (`Leniency.NONE`) is the default. The first flag,
  `RENAME_DUPLICATE_FIELDS`, keeps the renaming of duplicate E1 field names.
  Further flags and options will be added as new members and fields.
- Warnings: `Reader.warnings` and `Table.warnings` list a `Diagnostic` (a
  `WarningKind`, a code, a message, the field and record) for everything a
  lenient option relaxed. Each is also issued with `warnings.warn` as
  `OpenYXDBWarning`. `WarningKind` is an open set; unknown kinds read as
  `OTHER` with the specific name in `code`.
- `Table` and `Column`: the result of `Reader.read(columns=None, *, offset=0,
  limit=None)`. A `Table` keeps file order, carries its `FieldInfo`s, converts
  with `to_dict`, `to_pyarrow`, `to_pandas` and `to_polars`, and implements the
  Arrow PyCapsule stream (`__arrow_c_stream__`), so Arrow consumers can read it
  directly. `Writer.write_columns` and `from_pyarrow` also accept a `Table`.
- `Reader.fields`, `Reader.warnings`, `Reader.closed`, `Writer.warnings`,
  `Writer.closed`, `openyxdb.__version__`.
- `FieldInfo(name=..., type=..., size=..., scale=...)` keyword-only constructor.

### Changed

- API breaks: `openyxdb.Reader` and `openyxdb.Writer` are Python classes over
  the compiled core (still available as `openyxdb._openyxdb.Reader` and
  `Writer`). `Reader.read_columns` and `read_columns_subset` are replaced by
  `Reader.read`; `Reader.read_records` remains. The `narrow_encoding` and
  `allow_unverified_types` arguments moved into `ReadOptions` and
  `WriteOptions`. `Writer.__exit__` takes the usual three arguments.
- API breaks: Date, Time and DateTime values are returned as `datetime.date`,
  `datetime.time` and `datetime.datetime` by `read_records`, `read_yxdb`,
  `Reader.read` and the core `Reader` (they were ISO strings, parsed later by
  the Arrow and Polars helpers). The writer accepts those objects as well as
  ISO strings. A stored value that is not a valid date or time raises
  `FormatError` naming the field and record.
- API breaks: `FieldInfo.size` is 0 for Blob and SpatialObj (it was 2147483647)
  and `FieldInfo.scale` is 0 for every type except FixedDecimal (it was -1 for
  most types).
- E2 FixedDecimal values are returned as `float`, like E1 (they were text, which
  `to_pyarrow` could not convert).
- Calling `read`, `read_records` or `num_records` on a closed `Reader`, or
  `write_record` or `write_columns` on a closed `Writer`, raises
  `OpenYXDBError` instead of crashing. `ReadOptions` and `WriteOptions` check
  their argument types; `Reader.read` rejects repeated column names and keeps
  the row count when `columns=[]`.

### Fixed

- E1 reader: field type names are matched exactly (case-insensitive) against
  the 17 known names. Previously a name was classified by a few of its
  characters, so an unrecognised name could be read as a real type with the
  wrong record width.
- E1 reader: a compression version other than 0 or 1, a negative record
  count, a header that does not start with "Alteryx Database File", and a
  schema with no `RecordInfo` element or no `Field` elements now raise.
- E1 reader: a file whose writer never finalized the header (record block
  index position still zero) now raises instead of reading as an empty file.
- A file that ends before the content it declares raises `FormatError` that
  reports the expected and actual byte counts and the file offset, instead of
  an I/O error carrying a stale `errno` string such as "Invalid argument" or
  "Success". `OpenYXDBIOError` is kept for failures reported by the operating
  system.
- Schema errors found while loading field definitions (a zero-length string
  field, a scale larger than the precision, too many fields, a record that is
  too large) are `SchemaError`.
- Writer: values that do not fit their field now raise `ConversionError`
  instead of being stored as NULL, `inf`, 0 or a cut-off string: out-of-range
  Byte, Int16, Float and FixedDecimal values, NaN or infinity in a
  FixedDecimal, integers a floating point field cannot hold exactly, strings
  longer than their field, and dates before 1400.
- Writer: `Decimal` values written to a FixedDecimal field keep their digits
  instead of passing through a binary double.
- Writer: timezone-aware values, and Time or DateTime values with a
  sub-second part, raise `ConversionError` instead of being converted to naive
  local time or rounded down.
- Writer: variable-length string columns written by `from_pyarrow`,
  `from_pandas`, `from_polars`, `from_duckdb`, `sink_yxdb` and `write_yxdb`
  are sized from the longest value instead of 262144 characters, so long
  strings are no longer cut.
- Writer: field names and types are validated and XML-escaped in the schema.
  Names containing `&`, `<`, `>`, quotes or supplementary characters round
  trip; unknown type names and control characters raise `SchemaError`.
- Writer: supplementary characters (such as emoji) in values, field names and
  paths are written as surrogate pairs instead of `?`. Invalid UTF-8 raises.
- Writer: a field name the library would rename (case-insensitive duplicate,
  empty, longer than 255 characters) raises `SchemaError`, as does a column
  key in `write_record` or `write_columns` that is not a field in the schema.
- Writer: output is written to a temporary `<path>.<pid>-<n>.partial` file,
  synced to disk, and moved to `<path>` only by `close()`. A process that
  stops early leaves no file at `<path>` that reads as complete; an exception
  inside a `with Writer(...)` block discards the output and leaves any
  existing file at `<path>` untouched; a `Writer` that is dropped without
  `close()` discards its output and issues a `ResourceWarning`. A failure to
  sync, close or move the file raises `OpenYXDBIOError`. `Writer.abort()`
  discards the output explicitly. A schema that cannot be written (empty, a
  zero-length string, a scale larger than the size) raises `SchemaError`
  before any file is created.
- Writer: a value of the wrong type (a string for a number, an integer too
  large for the field, a list) raises `ConversionError` naming the column,
  the row and the value, instead of `RuntimeError: std::bad_cast`.
- Writer: `write_record` and `write_columns` on a closed `Writer` raise
  `OpenYXDBError` instead of crashing.
- Writer: output files are created with the usual permissions (mode 0666
  filtered by the umask) instead of owner-only.
- Reader: a wide-string value containing a lone UTF-16 surrogate raises
  `ConversionError` instead of returning U+FFFD.
- `sink_yxdb` no longer catches `TypeError` from the query and re-runs it.
- String and V_String values (E1 files) are decoded with one encoding for the
  whole file, chosen with the `narrow_encoding` argument (default `utf-8`,
  strict), instead of guessing UTF-8 or Latin-1 per value. Bytes that are not
  valid in the encoding raise `ConversionError` naming the field, the record
  and the byte offset. The writer encodes with the same codec and raises
  `ConversionError` for characters it cannot represent. Field sizes count
  encoded bytes. Any ASCII-compatible Python codec name is accepted; codecs
  that add a prefix or widen ASCII (utf-16, utf-32, utf-8-sig) raise
  `UnsupportedError`.
- Reader: a FixedDecimal value that is not entirely a decimal number (for
  example `12abc`) raises `ConversionError` instead of returning the digits
  before the bad character. Values are the correctly rounded double of the
  stored text.
- Reader: `read_columns`, `read_records`, `read_columns_subset`, `to_pyarrow`
  and `scan_yxdb` raise `SchemaError` when two fields share a name, instead
  of returning one column that holds only the later field. (E1 files never
  reach this: the E1 reader renames duplicates to `name2`, `name3`.)
- `scan_yxdb` raises `FormatError` when a batch comes back shorter than the
  file's record count, instead of ending the scan early without notice.
- E2: a decoded cell whose kind does not match the field type raises
  `FormatError` instead of becoming NULL.
- A read that runs out of records before the declared count raises instead
  of returning fewer rows.
- E2: Byte values above 127 are read as unsigned (200 was returned as -56 by
  `read_columns` and `read_records`).
- E2: Time and DateTime values with a sub-second part, or a time of day of 24
  hours or more, raise `FormatError` instead of dropping the fraction or
  printing an hour such as `30:00:00`.
- E2: a file must contain the end-of-data marker and end with the `YXE2`
  trailer, and the records of a block must fill the block exactly. A file cut
  off after a block, or with extra bytes in a block, raises `FormatError`
  instead of returning the rows read so far.
- E2: a `<Field>` element without a name or type raises, and attribute names in
  the metadata match whole words (`rename` is no longer read as `name`).
- E2: a block that declares no records must contain nothing after its header.
- E2: an inline blob reference seen after more than one blob block raises,
  because the reference does not say which block it points into.
- E2: only format errors mean "this is not the right record layout" while the
  reader probes candidate layouts; any other error (running out of memory, a
  bug) propagates instead of being read as a wrong layout.
- E1 reader: compression chunk lengths, the metadata length, the record
  block index (entry count, order and range), the record count, and each
  record's variable-length data are validated against the file and the
  schema. Corrupt values raise instead of overrunning a buffer or returning
  stale or shifted rows. A failed decompression raises. The last record
  must end where the block index (or spatial index) begins.
- Wide-string fields with an odd byte length raise.
- E1 reader: a spatial index position in a version 4 file, or outside the record
  data in a version 5 file, and bytes after the block index raise. Header
  fields near the 64-bit limits are rejected without overflow.
- E2 reader: block and metadata sizes are checked against the file size before
  memory is reserved, and a Snappy block cannot declare more output than its
  input can produce or write past its declared length.

### Behavior changes

- Errors raised from C++ are now `OpenYXDBError` subclasses instead of
  `RuntimeError`. Code that catches `RuntimeError` for file and schema errors
  must catch `OpenYXDBError` (or `OSError` for I/O errors).
- E1 files with file version other than 4 or 5 now raise. No file in the
  1001-file test corpus uses another version.
- Writing values that do not fit, unknown or ambiguous column keys,
  names that would be renamed, tz-aware or sub-second temporal values, and
  invalid UTF-8 now raise where they previously wrote NULL, truncated or
  altered data. See the Fixed entries for the full list.
- A `Writer` that is not closed never produces `<path>`. An exception inside
  `with Writer(...)` removes the output; a dropped `Writer` discards it with a
  `ResourceWarning`.
- String and V_String values that are not valid UTF-8 (single-byte text such
  as Windows-1252) now raise `ConversionError` instead of being decoded as
  Latin-1 per value. Pass `narrow_encoding="cp1252"` or `"latin-1"` to read
  them. In the 1001-file test corpus 87 files raise; each holds at least one
  value that is not valid UTF-8; 81 of them read with `cp1252` and 6 need
  `latin-1` (cp1252 leaves five byte values undefined). Files that mix UTF-8
  and single-byte values need a per-value fallback, which is not offered.
- E2 errors are raised as `FormatError` instead of `RuntimeError`.
- E1 files whose field names are duplicated (ignoring case), empty or longer
  than 255 characters used to open with the fields silently renamed
  (`v`, `v2`, `Field_1`, ...). They now raise `SchemaError` naming the field;
  `ReadOptions(leniency=Leniency.RENAME_DUPLICATE_FIELDS)` keeps the rename and
  records a `Diagnostic` for each renamed field.
- A YXDB field type the Arrow and Polars mappings do not know raises
  `UnsupportedError` instead of becoming a string column.

## [1.5.0] - 2026-09-19

### Fixed

- `Reader.num_records` returned 0 for every E2 (AMP-engine) file. The
  lazy record count was guarded by a sentinel that its initial value
  already satisfied, so the count was never computed. Because
  `scan_yxdb` seeds its row budget from `num_records`, scanning an E2
  file returned an empty frame with no error.
- A windowed `read_columns_subset` on an E2 file cached its own row
  count as the file's total, so a later `num_records` on the same
  reader under-reported. The count is now only cached by an unlimited
  read.
- E2 record decoding now requires exact framing and unique values across the
  observed Int32 encodings. Mixed-width recovery uses a bounded search and
  raises on multiple complete interpretations instead of choosing one silently.
  Invalid scalar prefixes and unresolved blob references also raise instead of
  producing fabricated null values.
- Nine-byte inline E2 blob values were mistaken for internal blob-reference
  markers and replaced with nulls. Reference markers are now unambiguous.
- `Writer.write_columns` took the record count from the first schema
  field alone, and wrote nothing when that field was absent from the
  supplied dict. It now takes the count from the first field actually
  supplied, and raises `ValueError` when the supplied columns disagree
  on length instead of failing mid-write.

### Changed

- `from_pyarrow`, `from_pandas`, `from_polars`, and `from_duckdb` now
  batch their input by default (`DEFAULT_WRITE_CHUNK_SIZE`, 65 536
  rows) rather than converting the whole table to Python objects up
  front. Pass `chunk_size=0` for the previous single-pass behaviour.
- `to_pyarrow` releases each decoded column once its Arrow array is
  built, and no longer copies each column list or builds a second list
  for date/time fields. Peak memory is still set by `read_columns`
  materialising the whole file as Python objects; use `scan_yxdb` for a
  bounded-memory read.
- E2 reads avoid a per-record allocation, a copy of each decompressed
  blob block, and buffering of blob and spatial-index payloads that are
  only skipped over.
- E2 block framing bounds record counts before allocating. A small reviewed
  set of corpus files with unknown or ambiguous encodings remains unsupported
  and fails explicitly; exact parsing is validation, not proof that every E2
  producer variant is supported.
- README documents when to prefer SigilYX, and that `scan_yxdb` is the
  bounded-memory read path.

## [1.4.3] - 2026-07-18

### Fixed

- E2 (AMP-engine) reader now opens files through the wide-path Windows
  API (`_wopen`), matching the E1 reader. The previous narrow `_open`
  call went through the ANSI codepage and the legacy 260-char
  `MAX_PATH` limit, so it could fail to open UNC shares or `\\?\`
  long-path-escaped paths on Windows.
- The Python E2-format sniff check (`is_e2_file`) had the same narrow-
  path issue via `std::fopen`, which could silently mis-route a real
  E2 file on a UNC/long path to the E1 reader and produce a
  misleading wrong-format error. Switched to `_wfopen`.

## [1.4.2] - 2026-07-06

### Changed

- PyPI package now declares `keywords` (`alteryx`, `yxdb`, `arrow`,
  `polars`, `pandas`, `duckdb`) for better PyPI search discoverability.

## [1.4.1] - 2026-05-31

### Added

- `CITATION.cff`: author identity (Nathan Riley + ORCID) and a
  scaffolded `identifiers:` block ready for the Zenodo concept DOI.
- `SECURITY.md` with private GHSA reporting policy.
- `CONTRIBUTING.md` with PR checklist and DCO.
- README badges (CI, license, PyPI).

### Changed

- CI: pixi bumped to v0.69.0 to support lock file version 7.
- README badge block unified across the Sigilweaver portfolio.

## [1.4.0] - 2026-05-30

### Added

- **Dual-format read support.** The reader now auto-detects the file's
  on-disk layout from its magic bytes and dispatches to the appropriate
  decoder. Files written by the AMP engine -- previously rejected at open
  time -- are now read transparently through all of the high-level paths
  (`to_pyarrow`, `to_pandas`, `to_polars`, `scan_yxdb`, the Polars
  `DataFrame.yxdb` namespace, the DuckDB helpers, and `Reader`).
- **`Reader.format`** -- new read-only property that returns `"E1"` for the
  original layout or `"E2"` for the AMP-engine layout. Intended for
  diagnostics.
- **`Reader(path, allow_unverified_types=False)`** -- new optional flag.
  When `True`, decoding tolerates field types that have not been exercised
  against the project's corpus. Off by default.
- Vendored a small Snappy raw-block decoder (`src/e2/E2Snappy.cpp`) so the
  new read path adds no external compression dependencies and remains
  consistent with the existing in-tree LZF policy.
- New tests:
    - `test/test_e2_snappy.cpp` -- canned-vector coverage of the vendored
      Snappy decoder (literals, copy-1, copy-2, overlapping copies,
      multi-byte length prefixes, truncation handling).
    - `test/test_e2_header.cpp` -- magic-byte sniff and field-type-name
      roundtrip.
    - `tests/test_e2.py` -- corpus-driven smoke tests for auto-detection,
      lazy `num_records`, projection, offset/limit windowing, and
      end-to-end `to_polars`.

### Changed

- Documentation refreshed to reflect dual-format read support:
  `README.md`, `docs/docs/intro.md`, `docs/docs/format/overview.md` (new
  "Newer variant" section), and the reading / writing guides.
- Writes continue to produce the original layout. Round-tripping a file
  written by the AMP engine through OpenYXDB will rewrite it in the
  original layout; the data itself is preserved.

### Notes

- Random access by record index is not supported on the newer layout
  because records are variable-length;
  `Reader.read_columns_subset(offset=..., limit=...)` decodes sequentially
  from the start. `num_records` is computed lazily (and cached) on first
  access by walking the file's compressed record blocks.

## [1.3.0] - 2026-04-21

### Added
- **`openyxdb.sink_yxdb(lf, path, chunk_size=..., engine="streaming")`** - streaming-friendly write from a Polars `LazyFrame`. The plan is executed on Polars' streaming engine and written to disk in chunks so the YXDB writer never holds more than one batch in Python memory at a time. Accepts a `DataFrame` for convenience.
- **`df.yxdb.write(..., chunk_size=...)` / `lf.yxdb.sink(..., chunk_size=..., engine=...)`** - Polars namespace methods now forward `chunk_size` to the new batched writer. `lf.yxdb.sink` routes through `sink_yxdb`.
- **DuckDB integration** - three new top-level helpers:
    - `openyxdb.to_duckdb(path, con=None, table_name=None)` - load a YXDB file into a DuckDB connection as a relation (and optionally register it as a view).
    - `openyxdb.register_duckdb(con, name, path)` - register a YXDB file as a named view on an existing connection.
    - `openyxdb.from_duckdb(source, path, con=None, chunk_size=None)` - write a DuckDB SQL string or `DuckDBPyRelation` to a YXDB file (chunked). Normalises both `pyarrow.Table` and `pyarrow.RecordBatchReader` return shapes from `rel.arrow()` across DuckDB versions.

  New `duckdb` optional extra (`pip install openyxdb[duckdb]`) pulls in DuckDB + PyArrow. The `all` extra now includes DuckDB as well.
- **`from_pyarrow(table, path, chunk_size=...)`** and **`from_pandas(df, path, chunk_size=...)`** - optional chunked write paths for very large tables.

### Changed
- **`pyarrow` is now a required runtime dependency** (previously only an optional extra, but every high-level read/write function required it). This makes the published wheels self-sufficient for the common read/write paths.
- Arrow → YXDB write is factored through `_arrow_schema_to_yxdb` / `_arrow_batch_to_columns` helpers shared by the one-shot and streaming paths.
- `CMakeLists.txt` project version bumped from stale `1.0.0` to match the package version.

### Tested
- **Full E1 corpus** (1,012 files, 100% pass) exercised under the new sink and DuckDB paths:
    - `tests/test_scan_corpus.py::test_sink_yxdb_roundtrip` - parametrised across a 25-file sample of the corpus, round-trips each file through `sink_yxdb(lf, ...)` and compares bytes-equal to the eager read.
    - `tests/test_scan_corpus.py::test_duckdb_roundtrip_corpus` - registers a corpus file as a DuckDB view, counts rows, writes a projected query back out, and verifies the result.
    - `tests/test_scan_corpus.py::test_scan_head_then_sink` - end-to-end: lazy scan with `head` pushdown piped through `sink_yxdb` to a new file, chunk-size 64.
- `tests/test_openyxdb.py` gained a `TestSinkYxdb` class (5 tests) and `TestDuckDB` class (6 tests) covering filter/projection propagation, empty-result schema preservation, SQL and relation inputs, and round-trips.
- Full suite: **1,040 passed, 1 legitimate size-cap skip**.

### Documented honestly
- README now carries an explicit pushdown matrix for `scan_yxdb`:
    - Projection pushdown: **yes**, only requested columns are decoded from disk.
    - Row-limit pushdown: **yes**, decoding stops once `n_rows` produced.
    - Batched streaming: **yes**, default 65 536 rows, honours Polars' `batch_size` hint.
    - Predicate pushdown: **partial** - predicates are applied per batch after decode. YXDB has no per-block statistics, so genuine file-level predicate-skipping is impossible; combined with `head`, predicates still short-circuit once enough rows are collected.
- `sink_yxdb` still performs a single `collect()` under the hood because Polars 1.x does not expose a public plugin API for custom `sink_*` formats. The chunking happens on the write side; true per-batch push sinks require an upstream Polars plugin API.
- A native DuckDB `read_yxdb('file.yxdb')` SQL table function would require a C++ DuckDB extension (out of scope); the Python helpers give the same ergonomics via Arrow interop.

---

## [1.2.0] - 2026-04-18

### Added
- **Real pushdown for `scan_yxdb`** - the Polars IO plugin now performs true projection and row-limit pushdown at the C++ reader, instead of materialising the whole file and filtering in Python. `scan_yxdb(path).head(1000).collect()` on a 126 MB / 336k-row file drops from ~770 ms (full decode) to ~2 ms; projecting to a subset of columns further reduces decode work. Predicates are still applied per batch after decode (YXDB has no per-block statistics, so genuine predicate-pushdown at the file level is not possible).
- **`Reader.read_columns_subset(columns, offset, limit)`** - new low-level binding that decodes only the requested columns, starting at `offset`, up to `limit` records. This is the primitive the new `scan_yxdb` is built on, and is also useful directly for preview/inspection use cases.
- **Batch streaming in `scan_yxdb`** - the IO source now yields chunks (default 65 536 rows, honours Polars' `batch_size` hint) instead of one large frame, reducing peak memory on large files and letting `head`/limit short-circuit early.

### Fixed
- **`scan_yxdb` no longer re-decodes the whole file on every collect.** Previously the IO source called `to_pyarrow(path)` unconditionally inside the closure, so advertised pushdown was a lie and every `.collect()` paid the full decode cost. This was the root cause behind downstream freeze reports (e.g. studio preview stacking 5 s+ decodes on the event loop).

### Tested
- Added `tests/test_scan_corpus.py`: parametrised correctness tests across the full E1 corpus (973 files) plus dedicated projection, row-limit, offset, and perf-regression tests. Full suite: 1003 passed.

---

## [1.1.0] - 2026-04-18

### Added
- **Python 3.14 wheel builds** - added `cp314-*` to the cibuildwheel matrix in the publish workflow; bumped cibuildwheel from v2.22 to v3.4 which ships with CPython 3.14 support
- **`openyxdb.help()`** - new public function that prints quick-start examples, Polars integration usage, and the full list of supported field types
- **`python -m openyxdb`** - new module entry point; prints the same help text; `--version` flag prints the installed version
- **Polars monkey-patching docs** - added a dedicated "Polars integration" section to the README documenting the automatic `pl.read_yxdb()`, `pl.scan_yxdb()`, `df.yxdb.write()`, `lf.yxdb.sink()`, and `register_polars()` APIs that have been available since v1.0.1

### Changed
- Added `Programming Language :: Python :: 3.14` classifier to `pyproject.toml`

---

## [1.0.2] - 2026-04-04

### Fixed
- **C++ exception translation** - registered the library's `Error` exception class with nanobind so C++ errors now produce a Python `RuntimeError` with the original message instead of a cryptic `SystemError: nanobind exception could not be translated`
- **UTF-8 filename support on Linux** - replaced Latin-1 `ConvertToAString` path conversion with proper UTF-16 → UTF-8 conversion (`WStringToUtf8Path`), enabling files with non-ASCII names (accented characters, etc.) to be opened correctly; removed the artificial rejection of Unicode filenames
- **UTF-16 surrogate pair handling** - `u16_to_utf8` now correctly decodes surrogate pairs (characters above U+FFFF) into 4-byte UTF-8, and replaces lone surrogates with U+FFFD instead of producing invalid UTF-8
- **Non-UTF-8 narrow string fields** - added `narrow_to_python_str()` which tries UTF-8 first then falls back to Latin-1 for `String`/`V_String` fields, fixing `UnicodeDecodeError` on files with Windows-1252 encoded text (accented characters, currency symbols, etc.)
- **Zero-record file crash** - `read_records()` and `read_columns()` no longer call `GoRecord(0)` on files with 0 records, which previously threw because `0 >= 0` triggered the bounds check
- **PyPI license link** - changed relative `[LICENSE](LICENSE)` link in README to absolute GitHub URL so it resolves correctly on PyPI

### Changed
- Added `License` URL to `[project.urls]` in pyproject.toml for proper PyPI sidebar display

### Tested
- Verified all fixes by reading 1,012 real-world E1 YXDB files sourced from [YXDB-Sources](https://github.com/Sigilweaver/YXDB-Sources) - 100% pass rate (up from 90% on v1.0.1)

---

## [1.0.1] - 2026-04-04

### Added
- **Polars IO plugin** - `openyxdb.scan_yxdb()` returns a lazy `pl.LazyFrame` via `register_io_source`, with projection pushdown, predicate pushdown, and row limit support
- **Polars namespace plugins** - `df.yxdb.write(path)` and `lf.yxdb.sink(path)` via `@pl.api.register_dataframe_namespace` / `@pl.api.register_lazyframe_namespace`
- **Top-level Polars aliases** - `pl.read_yxdb(path)` and `pl.scan_yxdb(path)` monkey-patched onto the polars module on `import openyxdb`
- 9 new pytest tests covering scan, pushdown, namespace plugins, and monkey-patches (30 total)

### Fixed
- **Cross-platform wheel builds** - static library linking for Python wheels (fixes macOS delocate), `BUILDING_OPEN_ALTERYX` define to blank out `__declspec`, MSVC flag syntax, `_WIN32` guard corrections, `Threads::Threads` + `${CMAKE_DL_LIBS}` for portable linking
- **Windows test crash** - removed `sys.path.insert` that caused pytest to import source tree instead of installed wheel
- **Linux manylinux test skip** - `CIBW_TEST_SKIP` for manylinux containers where polars/pyarrow need glibc 2.28+
- **macOS build** - disabled PCH for Python builds (incompatible with multi-arch), dropped universal2 in favor of arm64-only
- **pixi dev workflow** - replaced fragile copy-so hack with `pip install -e .` editable install via scikit-build-core

### Changed
- Publish workflow no longer runs wheel builds on push to `main` - only on PRs (pre-merge check) and tags (publish to PyPI)
- Added `cmake>=3.20` and `ninja` to `[build-system] requires`

---

## [1.0.0] - 2026-04-03

First production release, forked from the dormant Alteryx repository and rebuilt as a cross-platform C++/Python library.

- **Python bindings** via nanobind with high-level and low-level APIs
  - `openyxdb.read_yxdb()` / `openyxdb.write_yxdb()` for dict-of-lists I/O
  - PyArrow integration (`to_pyarrow`, `from_pyarrow`)
  - Pandas integration (`to_pandas`, `from_pandas`)
  - Polars integration (`to_polars`, `from_polars`)
  - Low-level `Reader` / `Writer` classes with context manager support
  - Columnar read (`read_columns`) and write (`write_columns`) paths
  - Automatic schema inference for Python types (int, float, str, bool)
  - Null value support across all field types
- **Cross-platform C++ core** - block index write correctness, macOS (`__APPLE__`) platform guards, non-MSVC refcount fix
- **Modernized CMakeLists.txt** - proper shared library target, Catch2 integration, nanobind Python module, precompiled headers
- **Catch2 unit test suite** - 13 C++ tests (roundtrip, all field types, multi-block, random access, nulls, blob, schema validation)
- **Python test suite** - 21 pytest tests (low-level API, high-level API, PyArrow/Pandas/Polars roundtrips, schema inference)
- **GitHub Actions CI/CD** - automated testing on push/PR, uv-accelerated wheel builds via cibuildwheel
- **pixi project configuration** for reproducible dev environments
- **Cross-platform wheel builds** for Linux x64, macOS Intel/ARM, and Windows x64
- **Python 3.10+** required (3.9 EOL upstream, polars incompatible)
- **GPL-3.0-only license metadata** aligned across LICENSE, pyproject.toml, and README

---

## [0.0.0] - Alteryx (2022-03-09 to 2022-04-18)

> Original open-source release by Alteryx, Inc. under GPL-3.0.

### Added
- Initial open-source release of the Alteryx YXDB C++ reader/writer library
- Core `Open_AlteryxYXDB` class for reading and writing `.yxdb` files
- `RecordInfo` / `FieldBase` / `Record` classes for schema and record management
- Full field type support: Bool, Byte, Int16, Int32, Int64, Float, Double, FixedDecimal, String, WString, V_String, V_WString, Date, Time, DateTime, Blob, SpatialObj
- LZF compression for record blocks
- SpookyHash-based record hashing
- Embedded SQLite3 for internal metadata
- MiniXmlParser for RecordInfo XML serialization
- Unicode support with case-folding tables
- GPL-3.0 license

### Fixed
- GCC compilation warnings (PR #1)

### Changed
- README updated with build instructions and corrected VS version (PR #3)
