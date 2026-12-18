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
<output>/<YYYY-MM-DD>/<request_symbol>.parquet with ':' and other awkward
filename characters replaced by '_'.

time_int follows strategy-engine src/gateways/ib_proxy.py (_process_tick):
payload "time" (ISO 8601, UTC) converted to UTC+8, formatted as HHMMSSmmm,
e.g. 2026-12-17T12:30:17.911832+00:00 -> 203017911. Missing/invalid time -> 0.

Re-running is safe: existing output files are merged and identical rows removed.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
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
DEFAULT_MAX_BUFFER_ROWS = 200_000
ENV_INPUT = "IBKR_TICK_LOG_INPUT"
ENV_OUTPUT = "IBKR_TICK_PARQUET_DIR"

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
INT_FIELDS = {"conId", "time_int"}
FLOAT_FIELDS = {"bid", "bidSize", "ask", "askSize", "last", "lastSize", "volume"}
PREFERRED_ORDER = [
    "symbol", "currency", "secType", "exchange", "conId", "localSymbol",
    "lastTradeDateOrContractMonth", "multiplier", "tradingClass", "symbol_key",
    "topic", "request_symbol", "bid", "bidSize", "ask", "askSize", "last",
    "lastSize", "volume", "time", "time_int",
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


def _parse_tick_line_unchecked(line: str) -> tuple[str, str, dict[str, Any]] | None:
    match = TICK_LINE_RE.match(line.rstrip("\r\n"))
    if not match:
        return None
    payload = parse_payload(match.group("payload"))
    if payload is None:
        return None
    row = {k: _clean(v) for k, v in payload.items()}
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
    present: set[str] = set(existing_names)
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


def _align_table(table: pa.Table, schema: pa.Schema) -> pa.Table:
    if table.schema.equals(schema):
        return table
    existing_names = set(table.schema.names)
    arrays = []
    for field in schema:
        if field.name in existing_names:
            col = table.column(field.name)
            if col.type != field.type:
                col = col.cast(field.type)
            arrays.append(col)
        else:
            arrays.append(pa.nulls(table.num_rows, type=field.type))
    return pa.Table.from_arrays(arrays, schema=schema)


def _iter_table_keys(table: pa.Table) -> Iterator[tuple[Any, ...]]:
    for batch in table.to_batches():
        cols = [col.to_pylist() for col in batch.columns]
        yield from zip(*cols)


def dedupe(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not rows:
        return []
    schema = _build_schema(rows)
    fields = [(f.name, f.type) for f in schema]
    seen: set[tuple[Any, ...]] = set()
    out: list[dict[str, Any]] = []
    for row in rows:
        key = tuple(_coerce(row.get(name), dtype) for name, dtype in fields)
        if key in seen:
            continue
        seen.add(key)
        out.append(dict(zip((name for name, _ in fields), key)))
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


def write_group(out_dir: Path, date: str, symbol: str, rows: list[dict[str, Any]]) -> tuple[Path, int, int]:
    path = out_dir / date / f"{safe_filename(symbol)}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)

    aligned_existing: pa.Table | None = None
    existing_rows = 0
    dup_in_existing = False
    seen: set[tuple[Any, ...]] = set()

    if path.exists():
        existing_table = pq.read_table(path)
        existing_rows = existing_table.num_rows
        schema = _build_schema(rows, existing_schema=existing_table.schema)
        aligned_existing = _align_table(existing_table, schema)
        del existing_table

        keep_mask: list[bool] = []
        for key in _iter_table_keys(aligned_existing):
            if key in seen:
                dup_in_existing = True
                keep_mask.append(False)
            else:
                seen.add(key)
                keep_mask.append(True)
        if dup_in_existing:
            aligned_existing = aligned_existing.filter(pa.array(keep_mask, type=pa.bool_()))
        del keep_mask
    else:
        schema = _build_schema(rows)

    fields = [(f.name, f.type) for f in schema]
    col_buffers: list[list[Any]] = [[] for _ in fields]
    added = 0
    for row in rows:
        key = tuple(_coerce(row.get(name), dtype) for name, dtype in fields)
        if key in seen:
            continue
        seen.add(key)
        added += 1
        for buf, val in zip(col_buffers, key):
            buf.append(val)
    del seen

    if aligned_existing is not None and added == 0 and not dup_in_existing:
        return path, existing_rows, 0

    tmp_fd, tmp_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.stem}.",
        suffix=".parquet.tmp",
    )
    os.close(tmp_fd)
    tmp_path = Path(tmp_name)
    try:
        with pq.ParquetWriter(tmp_path, schema, compression="snappy") as writer:
            if aligned_existing is not None and aligned_existing.num_rows > 0:
                writer.write_table(aligned_existing)
            if added > 0:
                new_arrays = [
                    pa.array(buf, type=dtype)
                    for buf, (_, dtype) in zip(col_buffers, fields)
                ]
                writer.write_table(pa.Table.from_arrays(new_arrays, schema=schema))
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise

    total_rows = (aligned_existing.num_rows if aligned_existing is not None else 0) + added
    return path, total_rows, total_rows - existing_rows


def export(
    input_path: Path,
    output_dir: Path,
    dates: set[str] | None = None,
    progress: bool = True,
    max_buffer_rows: int = DEFAULT_MAX_BUFFER_ROWS,
) -> dict[str, Any]:
    files = iter_log_files(input_path)
    total_bytes = sum(path.stat().st_size for path in files)
    written_by_path: dict[str, dict[str, Any]] = {}

    def _record_write(path: Path, total: int, added: int) -> None:
        key = str(path)
        prev = written_by_path.get(key)
        if prev is None:
            written_by_path[key] = {"path": key, "rows": total, "added": added}
        else:
            prev["rows"] = total
            prev["added"] += added

    def _flush_buffered(buffered_groups: dict[tuple[str, str], list[dict[str, Any]]]) -> None:
        for (date, symbol) in sorted(buffered_groups):
            rows = buffered_groups.pop((date, symbol))
            path, total, added = write_group(output_dir, date, symbol, rows)
            _record_write(path, total, added)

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
            path, total, added = write_group(output_dir, date, symbol, rows)
            _record_write(path, total, added)
            write_bar.advance(1)

    stats["outputs"] = [written_by_path[k] for k in sorted(written_by_path)]
    return stats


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
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        stats = export(
            Path(args.input).expanduser(),
            Path(args.output).expanduser(),
            set(args.date) if args.date else None,
            progress=not args.no_progress,
            max_buffer_rows=max(args.batch_rows, 0),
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
