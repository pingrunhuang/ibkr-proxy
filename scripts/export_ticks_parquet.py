#!/usr/bin/env python3
"""Export IB proxy tick lines from logs to Parquet, one file per date and symbol.

Run once after the proxy stops each day:

    uv run python scripts/export_ticks_parquet.py
    uv run python scripts/export_ticks_parquet.py --input logs --output /path/to/ticks
    uv run python scripts/export_ticks_parquet.py --date 2026-12-17

Input defaults to logs/ (env IBKR_TICK_LOG_INPUT); output defaults to data/ticks
(env IBKR_TICK_PARQUET_DIR). CLI options override env vars.

Each tick line looks like:
    2026-12-17 20:30:17.912 | DEBUG | proxy:publish:1061 - Publishing ZMQ topic=marketdata.IB.673361355 payload={...}

Rows are grouped by the tick date in UTC+8 (from payload "time", falling back
to the log line prefix date when "time" is missing/invalid) and by
request_symbol (falling back to conId). Output:
<output>/<YYYY-MM-DD>/<request_symbol>_<YYYY-MM-DD>_00001.parquet (rolling to
_00002.parquet, ... once each file reaches --max-rows rows) with ':' and other
awkward filename characters replaced by '_'.

time_int follows strategy-engine src/gateways/ib_proxy.py (_process_tick):
payload "time" (ISO 8601, UTC) converted to UTC+8, formatted as HHMMSSmmm,
e.g. 2026-12-17T12:30:17.911832+00:00 -> 203017911. Missing/invalid time -> 0.

Re-running is safe: existing output files are merged and identical rows removed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import struct
import sys
import tempfile
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:  # pragma: no cover
    sys.exit("pyarrow is required: run uv sync (or uv pip install pyarrow)")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_INPUT = "logs"
DEFAULT_OUTPUT = "data/ticks"
DEFAULT_MAX_BUFFER_ROWS = 50_000
DEFAULT_MAX_ROWS_PER_FILE = 50_000
READ_BATCH_ROWS = 65_536
ENV_INPUT = "IBKR_TICK_LOG_INPUT"
ENV_OUTPUT = "IBKR_TICK_PARQUET_DIR"
ENV_MAX_ROWS = "IBKR_TICK_PARQUET_MAX_ROWS"

TOPIC_MARKER = "Publishing ZMQ topic=marketdata.IB."
TOPIC_MARKER_BYTES = TOPIC_MARKER.encode("ascii")

# Same offset as strategy-engine IB_DISPLAY_TIMEZONE_OFFSET_HOURS.
DISPLAY_TIMEZONE = timezone(timedelta(hours=8))

TICK_LINE_RE = re.compile(
    r"^(?P<date>\d{4}-\d{2}-\d{2}) (?P<clock>\d{2}:\d{2}:\d{2}(?:\.\d+)?)\s*\|"
    r".*?Publishing ZMQ topic=(?P<topic>marketdata\.IB\.\S+)\s+payload=(?P<payload>\{.*\})\s*$"
)
UNSAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")

STRING_FIELDS = {
    "symbol", "currency", "secType", "exchange", "localSymbol",
    "lastTradeDateOrContractMonth", "multiplier", "tradingClass",
    "symbol_key", "topic", "request_symbol", "time",
}
INTERNED_FIELDS = STRING_FIELDS - {"time"}
INT_FIELDS = {"conId", "time_int"}
EXTRA_DEPTH_FIELDS = [
    f"{field}{level}"
    for level in range(2, 6)
    for field in ("bid", "bidSize", "ask", "askSize")
]
REQUIRED_FIELDS = set(EXTRA_DEPTH_FIELDS)
FLOAT_FIELDS = {
    "bid", "bidSize", "ask", "askSize", "last", "lastSize", "volume",
    *EXTRA_DEPTH_FIELDS,
}
PREFERRED_ORDER = [
    "symbol", "currency", "secType", "exchange", "conId", "localSymbol",
    "lastTradeDateOrContractMonth", "multiplier", "tradingClass", "symbol_key",
    "topic", "request_symbol",
    "bid", "bidSize", "ask", "askSize",
    *EXTRA_DEPTH_FIELDS,
    "last", "lastSize", "volume", "time", "time_int",
]


def _constant_to_none(value: str) -> None:
    # NaN / Infinity / -Infinity are not valid JSON; store them as null.
    return None


def parse_payload(text: str) -> dict[str, Any] | None:
    try:
        data = json.loads(text, parse_constant=_constant_to_none)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def _parse_display_dt(time_str: Any) -> datetime | None:
    if not time_str or not isinstance(time_str, str):
        return None
    try:
        dt = datetime.fromisoformat(time_str)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(DISPLAY_TIMEZONE)
    except Exception:
        return None


def _time_int_from_dt(dt_local: datetime) -> int:
    return (
        dt_local.hour * 10_000_000
        + dt_local.minute * 100_000
        + dt_local.second * 1_000
        + dt_local.microsecond // 1000
    )


def compute_time_int(time_str: Any) -> int:
    """Mirror of strategy-engine IB gateway int_time for IB ticks."""
    dt_local = _parse_display_dt(time_str)
    if dt_local is None:
        return 0
    return _time_int_from_dt(dt_local)


def _clean(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def symbol_for(payload: dict[str, Any], topic: str) -> str:
    request_symbol = payload.get("request_symbol")
    if request_symbol not in (None, ""):
        return str(request_symbol)
    con_id = payload.get("conId")
    if con_id in (None, ""):
        con_id = topic.rsplit(".", 1)[-1]
    return str(con_id)


def safe_filename(name: str) -> str:
    cleaned = UNSAFE_FILENAME_RE.sub("_", name).strip("._")
    return cleaned or "unknown"


def part_path(out_dir: Path, date: str, symbol: str, part: int) -> Path:
    return out_dir / date / f"{safe_filename(symbol)}_{date}_{part:05d}.parquet"


def existing_part_files(out_dir: Path, date: str, symbol: str) -> list[tuple[int, Path]]:
    day_dir = out_dir / date
    if not day_dir.is_dir():
        return []
    prefix = f"{safe_filename(symbol)}_{date}_"
    pattern = re.compile(rf"^{re.escape(prefix)}(\d+)\.parquet$")
    found: list[tuple[int, Path]] = []
    for path in day_dir.iterdir():
        if not path.is_file():
            continue
        match = pattern.match(path.name)
        if match:
            found.append((int(match.group(1)), path))
    found.sort(key=lambda item: item[0])
    return found


def _parse_tick_line_unchecked(line: str) -> tuple[str, str, dict[str, Any]] | None:
    match = TICK_LINE_RE.match(line.rstrip("\r\n"))
    if not match:
        return None
    payload = parse_payload(match.group("payload"))
    if payload is None:
        return None
    row = {
        sys.intern(k): (sys.intern(v) if k in INTERNED_FIELDS and isinstance(v, str) else _clean(v))
        for k, v in payload.items()
    }
    dt_local = _parse_display_dt(payload.get("time"))
    if dt_local is not None:
        date = dt_local.strftime("%Y-%m-%d")
        row["time_int"] = _time_int_from_dt(dt_local)
    else:
        date = match.group("date")
        row["time_int"] = 0
    return date, symbol_for(payload, match.group("topic")), row


def parse_line(line: str) -> tuple[str, str, dict[str, Any]] | None:
    """Return (date, symbol, row) for a tick line, else None."""
    if TOPIC_MARKER not in line:
        return None
    return _parse_tick_line_unchecked(line)


def iter_log_files(path: Path) -> list[Path]:
    if path.is_file():
        return [path]
    if path.is_dir():
        return sorted(p for p in path.iterdir() if p.is_file() and not p.name.startswith("."))
    raise FileNotFoundError(f"input not found: {path}")


def _format_bytes(n: int) -> str:
    value = float(n)
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1024 or unit == "GB":
            if unit == "B":
                return f"{int(value)}{unit}"
            return f"{value:.1f}{unit}"
        value /= 1024
    return f"{n}B"


class ProgressBar:
    """Single-line progress bar on stderr.

    Draws a bar when stderr is a terminal. When stderr is redirected, prints a
    line at 0%, 25%, 50%, 75% and 100% so a log still shows progress.
    """

    def __init__(
        self,
        total: int,
        label: str,
        enabled: bool = True,
        stream=None,
        width: int = 28,
        count_unit: str = "bytes",
    ):
        self.total = max(int(total), 0)
        self.label = label
        self.count_unit = count_unit
        self.stream = sys.stderr if stream is None else stream
        self.enabled = enabled
        self.width = width
        self.done = 0
        self._last_pct = -1
        self._last_milestone = -1
        self._tty = bool(getattr(self.stream, "isatty", lambda: False)())
        self._closed = False
        if self.enabled:
            self._render(force=True)

    def __enter__(self) -> ProgressBar:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close(complete=exc_type is None)

    def advance(self, n: int = 1) -> None:
        if not self.enabled or self._closed:
            return
        self.done += n
        self._render()

    def _percent(self) -> int:
        if self.total <= 0:
            return 100
        return min(100, int(self.done * 100 / self.total))

    def _render(self, force: bool = False) -> None:
        pct = self._percent()
        if not force and pct == self._last_pct:
            return
        self._last_pct = pct
        filled = self.width if self.total <= 0 else int(self.width * min(self.done, self.total) / self.total)
        bar = "#" * filled + "-" * (self.width - filled)
        shown = min(self.done, self.total)
        if self.count_unit == "bytes":
            detail = f"{_format_bytes(shown)}/{_format_bytes(self.total)}"
        else:
            detail = f"{shown}/{self.total}"
        line = f"{self.label} [{bar}] {pct:3d}%  {detail}"
        if self._tty:
            self.stream.write("\r" + line + "\x1b[K")
            self.stream.flush()
            return
        milestone = pct // 25
        if force or milestone > self._last_milestone or pct == 100:
            self._last_milestone = milestone
            self.stream.write(line + "\n")
            self.stream.flush()

    def close(self, complete: bool = True) -> None:
        if self._closed or not self.enabled:
            self._closed = True
            return
        self._closed = True
        if complete and self.total > 0:
            self.done = self.total
        if complete or self._last_pct != self._percent():
            # Avoid printing the same non-terminal milestone twice.
            if self._tty or not (complete and self._last_pct == 100):
                self._render(force=True)
        if self._tty:
            self.stream.write("\n")
            self.stream.flush()


def collect(
    files: Iterable[Path],
    dates: set[str] | None = None,
    progress: ProgressBar | None = None,
    max_buffer_rows: int = 0,
    on_flush: Callable[[dict[tuple[str, str], list[dict[str, Any]]]], None] | None = None,
):
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    stats = {"files": 0, "tick_lines": 0, "parsed": 0, "skipped": 0}
    buffered = 0
    for file in files:
        stats["files"] += 1
        with open(file, "rb") as fh:
            for raw in fh:
                if progress is not None:
                    progress.advance(len(raw))
                if TOPIC_MARKER_BYTES not in raw:
                    continue
                stats["tick_lines"] += 1
                line = raw.decode("utf-8", errors="replace")
                parsed = _parse_tick_line_unchecked(line)
                if parsed is None:
                    stats["skipped"] += 1
                    continue
                date, symbol, row = parsed
                if dates and date not in dates:
                    continue
                stats["parsed"] += 1
                groups[(date, symbol)].append(row)
                buffered += 1
                if on_flush is not None and max_buffer_rows > 0 and buffered >= max_buffer_rows:
                    on_flush(groups)
                    groups.clear()
                    buffered = 0
    return groups, stats


def _column_type(name: str, rows: list[dict[str, Any]]) -> pa.DataType:
    if name in INT_FIELDS:
        return pa.int64()
    if name in FLOAT_FIELDS:
        return pa.float64()
    if name in STRING_FIELDS:
        return pa.string()
    has_val = False
    all_bool = True
    all_int = True
    all_num = True
    for row in rows:
        v = row.get(name)
        if v is None:
            continue
        has_val = True
        if isinstance(v, bool):
            all_int = False
            all_num = False
        elif isinstance(v, int):
            all_bool = False
        elif isinstance(v, float):
            all_bool = False
            all_int = False
        else:
            return pa.string()
        if not (all_bool or all_int or all_num):
            return pa.string()
    if not has_val:
        return pa.string()
    if all_bool:
        return pa.bool_()
    if all_int:
        return pa.int64()
    if all_num:
        return pa.float64()
    return pa.string()


def _merge_types(existing_type: pa.DataType, new_type: pa.DataType) -> pa.DataType:
    if existing_type == new_type:
        return existing_type
    if {existing_type, new_type} == {pa.int64(), pa.float64()}:
        return pa.float64()
    return pa.string()


def _coerce(value: Any, dtype: pa.DataType) -> Any:
    value = _clean(value)
    if value is None:
        return None
    if dtype == pa.string():
        return value if isinstance(value, str) else str(value)
    if dtype == pa.float64():
        try:
            return float(value)
        except (TypeError, ValueError):
            return None
    if dtype == pa.int64():
        try:
            return int(value)
        except (TypeError, ValueError):
            return None
    if dtype == pa.bool_():
        return bool(value)
    return value


def _build_schema(
    rows: list[dict[str, Any]],
    existing_schema: pa.Schema | None = None,
) -> pa.Schema:
    existing_names = existing_schema.names if existing_schema is not None else []
    present: set[str] = set(existing_names) | REQUIRED_FIELDS
    for row in rows:
        present.update(row.keys())

    ordered = [n for n in PREFERRED_ORDER if n in present]
    ordered_set = set(ordered)
    for n in existing_names:
        if n not in ordered_set:
            ordered.append(n)
            ordered_set.add(n)
    for row in rows:
        for n in row:
            if n not in ordered_set:
                ordered.append(n)
                ordered_set.add(n)

    fields = []
    for name in ordered:
        new_type = _column_type(name, rows) if rows else None
        if existing_schema is not None and name in existing_schema.names:
            old_type = existing_schema.field(name).type
            dtype = _merge_types(old_type, new_type) if new_type is not None else old_type
        else:
            dtype = new_type if new_type is not None else pa.string()
        fields.append(pa.field(name, dtype))
    return pa.schema(fields)


def _row_digest(values: Iterable[Any]) -> bytes:
    h = hashlib.blake2b(digest_size=16)
    for v in values:
        if v is None:
            h.update(b"N\x00")
        elif isinstance(v, bool):
            h.update(b"B1\x00" if v else b"B0\x00")
        elif isinstance(v, int):
            h.update(b"I")
            h.update(str(v).encode("ascii"))
            h.update(b"\x00")
        elif isinstance(v, float):
            h.update(b"F")
            h.update(struct.pack("<d", 0.0 if v == 0.0 else v))
        else:
            encoded = str(v).encode("utf-8")
            h.update(b"S")
            h.update(struct.pack("<I", len(encoded)))
            h.update(encoded)
    return h.digest()


def _align_batch(batch: pa.RecordBatch, schema: pa.Schema) -> pa.RecordBatch:
    if batch.schema.equals(schema):
        return batch
    existing_names = set(batch.schema.names)
    arrays = []
    for field in schema:
        if field.name in existing_names:
            col = batch.column(field.name)
            if col.type != field.type:
                col = col.cast(field.type)
            arrays.append(col)
        else:
            arrays.append(pa.nulls(batch.num_rows, type=field.type))
    return pa.RecordBatch.from_arrays(arrays, schema=schema)


def _iter_batch_keys(batch: pa.RecordBatch) -> Iterator[tuple[Any, ...]]:
    cols = [col.to_pylist() for col in batch.columns]
    yield from zip(*cols)


def dedupe(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not rows:
        return []
    schema = _build_schema(rows)
    fields = [(f.name, f.type) for f in schema]
    names = [name for name, _ in fields]
    seen: set[bytes] = set()
    out: list[dict[str, Any]] = []
    for row in rows:
        key = tuple(_coerce(row.get(name), dtype) for name, dtype in fields)
        digest = _row_digest(key)
        if digest in seen:
            continue
        seen.add(digest)
        out.append(dict(zip(names, key)))
    return out


def rows_to_table(rows: list[dict[str, Any]], schema: pa.Schema | None = None) -> pa.Table:
    if schema is None:
        schema = _build_schema(rows)
    fields = [(f.name, f.type) for f in schema]
    col_buffers: list[list[Any]] = [[] for _ in fields]
    for row in rows:
        for buf, (name, dtype) in zip(col_buffers, fields):
            buf.append(_coerce(row.get(name), dtype))
    arrays = [pa.array(buf, type=dtype) for buf, (_, dtype) in zip(col_buffers, fields)]
    return pa.Table.from_arrays(arrays, schema=schema)


def _merge_schemas(schemas: Iterable[pa.Schema]) -> pa.Schema | None:
    merged: pa.Schema | None = None
    for s in schemas:
        if merged is None:
            merged = s
            continue
        if merged.equals(s):
            continue
        present = list(merged.names)
        seen_names = set(present)
        for name in s.names:
            if name not in seen_names:
                present.append(name)
                seen_names.add(name)
        ordered = [n for n in PREFERRED_ORDER if n in seen_names]
        ordered_set = set(ordered)
        for n in present:
            if n not in ordered_set:
                ordered.append(n)
                ordered_set.add(n)
        fields = []
        for name in ordered:
            in_m = name in merged.names
            in_s = name in s.names
            if in_m and in_s:
                dtype = _merge_types(merged.field(name).type, s.field(name).type)
            elif in_m:
                dtype = merged.field(name).type
            else:
                dtype = s.field(name).type
            fields.append(pa.field(name, dtype))
        merged = pa.schema(fields)
    return merged


class _GroupState:
    """In-memory per-(date, symbol) tracking across flushes. Holds no open file handles."""

    def __init__(self, out_dir: Path, date: str, symbol: str):
        self.out_dir = out_dir
        self.date = date
        self.symbol = symbol
        self.initialized = False
        self.schema: pa.Schema | None = None
        self.seen: set[bytes] = set()
        # List of (part_number, path, row_count) sorted by part_number.
        self.parts: list[tuple[int, Path, int]] = []

    def _load_seen_from_parts(self, schema: pa.Schema) -> None:
        self.seen.clear()
        for _, path, row_count in self.parts:
            if row_count <= 0:
                continue
            pf = pq.ParquetFile(path)
            for raw_batch in pf.iter_batches(batch_size=READ_BATCH_ROWS):
                batch = _align_batch(raw_batch, schema)
                for key in _iter_batch_keys(batch):
                    self.seen.add(_row_digest(key))
            del pf

    def prepare(self, rows: list[dict[str, Any]]) -> pa.Schema:
        if not self.initialized:
            existing_schemas: list[pa.Schema] = []
            for part_num, path in existing_part_files(self.out_dir, self.date, self.symbol):
                pf = pq.ParquetFile(path)
                self.parts.append((part_num, path, pf.metadata.num_rows))
                existing_schemas.append(pf.schema_arrow)
                del pf
            existing_schema = _merge_schemas(existing_schemas)
            target_schema = _build_schema(rows, existing_schema=existing_schema)
            if self.parts:
                self._load_seen_from_parts(target_schema)
            self.schema = target_schema
            self.initialized = True
            return target_schema

        target_schema = _build_schema(rows, existing_schema=self.schema)
        if self.schema is None or not target_schema.equals(self.schema):
            if self.parts:
                self._load_seen_from_parts(target_schema)
            self.schema = target_schema
        return target_schema


def _write_part_file(
    path: Path,
    schema: pa.Schema,
    fields: list[tuple[str, pa.DataType]],
    new_rows: list[tuple[Any, ...]],
    merge_existing: bool,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_fd, tmp_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.stem}.",
        suffix=".parquet.tmp",
    )
    os.close(tmp_fd)
    tmp_path = Path(tmp_name)
    try:
        with pq.ParquetWriter(tmp_path, schema, compression="snappy") as writer:
            if merge_existing and path.exists():
                pf = pq.ParquetFile(path)
                for raw_batch in pf.iter_batches(batch_size=READ_BATCH_ROWS):
                    batch = _align_batch(raw_batch, schema)
                    if batch.num_rows > 0:
                        writer.write_batch(batch)
                del pf
            if new_rows:
                col_buffers: list[list[Any]] = [[] for _ in fields]
                for key in new_rows:
                    for buf, val in zip(col_buffers, key):
                        buf.append(val)
                new_arrays = []
                for idx, (_, dtype) in enumerate(fields):
                    new_arrays.append(pa.array(col_buffers[idx], type=dtype))
                    col_buffers[idx].clear()
                writer.write_table(pa.Table.from_arrays(new_arrays, schema=schema))
                del new_arrays
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def write_group(
    out_dir: Path,
    date: str,
    symbol: str,
    rows: list[dict[str, Any]],
    max_rows: int = DEFAULT_MAX_ROWS_PER_FILE,
    state: _GroupState | None = None,
) -> list[tuple[Path, int, int]]:
    if max_rows <= 0:
        raise ValueError(f"max_rows must be positive, got {max_rows}")

    if state is None:
        state = _GroupState(out_dir, date, symbol)

    schema = state.prepare(rows)
    fields = [(f.name, f.type) for f in schema]

    new_rows: list[tuple[Any, ...]] = []
    new_digests: list[bytes] = []
    batch_seen: set[bytes] = set()
    for row in rows:
        key = tuple(_coerce(row.get(name), dtype) for name, dtype in fields)
        digest = _row_digest(key)
        if digest in state.seen or digest in batch_seen:
            continue
        batch_seen.add(digest)
        new_rows.append(key)
        new_digests.append(digest)

    if not new_rows:
        return [(path, row_count, 0) for _, path, row_count in state.parts]

    written: list[tuple[Path, int, int]] = []
    offset = 0

    # Top up the last part file only if it has not reached max_rows yet.
    # Full (>= max_rows) sibling files are sealed and never rewritten.
    if state.parts and state.parts[-1][2] < max_rows:
        last_part_num, last_path, last_row_count = state.parts[-1]
        capacity = max_rows - last_row_count
        chunk = new_rows[:capacity]
        chunk_digests = new_digests[:capacity]
        offset = len(chunk)
        _write_part_file(last_path, schema, fields, chunk, merge_existing=True)
        state.seen.update(chunk_digests)
        new_total = last_row_count + len(chunk)
        state.parts[-1] = (last_part_num, last_path, new_total)
        written.append((last_path, new_total, len(chunk)))
        next_part_num = last_part_num + 1
    else:
        next_part_num = (state.parts[-1][0] + 1) if state.parts else 1

    while offset < len(new_rows):
        end = offset + max_rows
        chunk = new_rows[offset:end]
        chunk_digests = new_digests[offset:end]
        offset = end
        target = part_path(out_dir, date, symbol, next_part_num)
        _write_part_file(target, schema, fields, chunk, merge_existing=False)
        state.seen.update(chunk_digests)
        state.parts.append((next_part_num, target, len(chunk)))
        written.append((target, len(chunk), len(chunk)))
        next_part_num += 1

    return written


def export(
    input_path: Path,
    output_dir: Path,
    dates: set[str] | None = None,
    progress: bool = True,
    max_buffer_rows: int = DEFAULT_MAX_BUFFER_ROWS,
    max_rows: int = DEFAULT_MAX_ROWS_PER_FILE,
) -> dict[str, Any]:
    if max_rows <= 0:
        raise ValueError(f"max_rows must be positive, got {max_rows}")

    files = iter_log_files(input_path)
    total_bytes = sum(path.stat().st_size for path in files)
    written_by_path: dict[str, dict[str, Any]] = {}
    group_states: dict[tuple[str, str], _GroupState] = {}

    def _record_write(path: Path, total: int, added: int) -> None:
        key = str(path)
        prev = written_by_path.get(key)
        if prev is None:
            written_by_path[key] = {"path": key, "rows": total, "added": added}
        else:
            prev["rows"] = total
            prev["added"] += added

    def _write_key(date: str, symbol: str, rows: list[dict[str, Any]]) -> None:
        state_key = (date, symbol)
        state = group_states.get(state_key)
        if state is None:
            state = _GroupState(output_dir, date, symbol)
            group_states[state_key] = state
        for path, total, added in write_group(
            output_dir, date, symbol, rows, max_rows=max_rows, state=state
        ):
            _record_write(path, total, added)

    def _flush_buffered(buffered_groups: dict[tuple[str, str], list[dict[str, Any]]]) -> None:
        for (date, symbol) in sorted(buffered_groups):
            rows = buffered_groups.pop((date, symbol))
            _write_key(date, symbol, rows)

    with ProgressBar(total_bytes, "读取日志", enabled=progress) as read_bar:
        groups, stats = collect(
            files,
            dates,
            read_bar if progress else None,
            max_buffer_rows=max_buffer_rows,
            on_flush=_flush_buffered if max_buffer_rows > 0 else None,
        )

    keys = sorted(groups)
    with ProgressBar(len(keys), "写入 parquet", enabled=progress, count_unit="files") as write_bar:
        for date, symbol in keys:
            rows = groups.pop((date, symbol))
            _write_key(date, symbol, rows)
            write_bar.advance(1)

    stats["outputs"] = [written_by_path[k] for k in sorted(written_by_path)]
    pa.default_memory_pool().release_unused()
    return stats


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "-i", "--input",
        default=os.environ.get(ENV_INPUT) or str(PROJECT_ROOT / DEFAULT_INPUT),
        help=f"log file or directory (default: {DEFAULT_INPUT}/, env {ENV_INPUT})",
    )
    parser.add_argument(
        "-o", "--output",
        default=os.environ.get(ENV_OUTPUT) or str(PROJECT_ROOT / DEFAULT_OUTPUT),
        help=f"output directory (default: {DEFAULT_OUTPUT}, env {ENV_OUTPUT})",
    )
    parser.add_argument(
        "--date", action="append", default=None,
        help="only export this log date YYYY-MM-DD (repeatable); default: all dates in the logs",
    )
    parser.add_argument(
        "--no-progress", action="store_true",
        help="do not show the progress bar",
    )
    parser.add_argument(
        "--batch-rows",
        type=int,
        default=DEFAULT_MAX_BUFFER_ROWS,
        help=f"flush buffered rows to parquet after this many rows (default: {DEFAULT_MAX_BUFFER_ROWS}; 0 disables)",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=_env_int(ENV_MAX_ROWS, DEFAULT_MAX_ROWS_PER_FILE),
        help=(
            f"max rows per parquet part file before rolling to next sibling file "
            f"(default: {DEFAULT_MAX_ROWS_PER_FILE}, env {ENV_MAX_ROWS})"
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.max_rows <= 0:
        parser.error("--max-rows must be a positive integer")
    try:
        stats = export(
            Path(args.input).expanduser(),
            Path(args.output).expanduser(),
            set(args.date) if args.date else None,
            progress=not args.no_progress,
            max_buffer_rows=max(args.batch_rows, 0),
            max_rows=args.max_rows,
        )
    except FileNotFoundError as exc:
        print(exc, file=sys.stderr)
        return 1
    print(
        f"files={stats['files']} tick_lines={stats['tick_lines']} "
        f"parsed={stats['parsed']} skipped={stats['skipped']} outputs={len(stats['outputs'])}"
    )
    for item in stats["outputs"]:
        print(f"  {item['path']} rows={item['rows']} added={item['added']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
