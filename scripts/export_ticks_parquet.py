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

Rows are grouped by the date at the start of the log line and by request_symbol
(falling back to conId). Output: <output>/<YYYY-MM-DD>/<request_symbol>.parquet
with ':' and other awkward filename characters replaced by '_'.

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
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:  # pragma: no cover
    sys.exit("pyarrow is required: run uv sync (or uv pip install pyarrow)")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_INPUT = "logs"
DEFAULT_OUTPUT = "data/ticks"
ENV_INPUT = "IBKR_TICK_LOG_INPUT"
ENV_OUTPUT = "IBKR_TICK_PARQUET_DIR"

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


def _reject_constant(value: str) -> None:
    # NaN / Infinity / -Infinity are not valid JSON; store them as null.
    return None


def parse_payload(text: str) -> dict[str, Any] | None:
    try:
        data = json.loads(text, parse_constant=_reject_constant)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def compute_time_int(time_str: Any) -> int:
    """Mirror of strategy-engine IB gateway int_time for IB ticks."""
    if not time_str or not isinstance(time_str, str):
        return 0
    try:
        dt = datetime.fromisoformat(time_str)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        dt_local = dt.astimezone(DISPLAY_TIMEZONE)
        ms_part = int(dt_local.microsecond / 1000)
        return int(
            f"{dt_local.hour:02d}{dt_local.minute:02d}{dt_local.second:02d}{ms_part:03d}"
        )
    except Exception:
        return 0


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


def parse_line(line: str) -> tuple[str, str, dict[str, Any]] | None:
    """Return (date, symbol, row) for a tick line, else None."""
    if "Publishing ZMQ topic=marketdata.IB." not in line:
        return None
    match = TICK_LINE_RE.match(line.rstrip("\r\n"))
    if not match:
        return None
    payload = parse_payload(match.group("payload"))
    if payload is None:
        return None
    row = {k: _clean(v) for k, v in payload.items()}
    row["time_int"] = compute_time_int(payload.get("time"))
    return match.group("date"), symbol_for(payload, match.group("topic")), row


def iter_log_files(path: Path) -> list[Path]:
    if path.is_file():
        return [path]
    if path.is_dir():
        return sorted(p for p in path.iterdir() if p.is_file() and not p.name.startswith("."))
    raise FileNotFoundError(f"input not found: {path}")


def collect(files: Iterable[Path], dates: set[str] | None = None):
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    stats = {"files": 0, "tick_lines": 0, "parsed": 0, "skipped": 0}
    for file in files:
        stats["files"] += 1
        with open(file, "r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if "Publishing ZMQ topic=marketdata.IB." not in line:
                    continue
                stats["tick_lines"] += 1
                parsed = parse_line(line)
                if parsed is None:
                    stats["skipped"] += 1
                    continue
                date, symbol, row = parsed
                if dates and date not in dates:
                    continue
                stats["parsed"] += 1
                groups[(date, symbol)].append(row)
    return groups, stats


def _row_key(row: dict[str, Any]) -> str:
    return json.dumps(row, sort_keys=True, default=str, ensure_ascii=False)


def dedupe(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[str] = set()
    out = []
    for row in rows:
        key = _row_key(row)
        if key in seen:
            continue
        seen.add(key)
        out.append(row)
    return out


def _column_type(name: str, values: list[Any]) -> pa.DataType:
    if name in INT_FIELDS:
        return pa.int64()
    if name in FLOAT_FIELDS:
        return pa.float64()
    if name in STRING_FIELDS:
        return pa.string()
    non_null = [v for v in values if v is not None]
    if non_null and all(isinstance(v, bool) for v in non_null):
        return pa.bool_()
    if non_null and all(isinstance(v, int) and not isinstance(v, bool) for v in non_null):
        return pa.int64()
    if non_null and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in non_null):
        return pa.float64()
    return pa.string()


def _coerce(value: Any, dtype: pa.DataType) -> Any:
    value = _clean(value)
    if value is None:
        return None
    if dtype == pa.string() and not isinstance(value, str):
        return str(value)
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
    return value


def rows_to_table(rows: list[dict[str, Any]]) -> pa.Table:
    names = [n for n in PREFERRED_ORDER if any(n in r for r in rows)]
    for row in rows:
        for n in row:
            if n not in names:
                names.append(n)
    arrays = []
    fields = []
    for name in names:
        values = [row.get(name) for row in rows]
        dtype = _column_type(name, values)
        fields.append(pa.field(name, dtype))
        arrays.append(pa.array([_coerce(v, dtype) for v in values], type=dtype))
    return pa.Table.from_arrays(arrays, schema=pa.schema(fields))


def write_group(out_dir: Path, date: str, symbol: str, rows: list[dict[str, Any]]) -> tuple[Path, int, int]:
    path = out_dir / date / f"{safe_filename(symbol)}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    existing: list[dict[str, Any]] = []
    if path.exists():
        existing = pq.read_table(path).to_pylist()
    merged = dedupe(existing + rows)
    table = rows_to_table(merged)
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="snappy")
    os.replace(tmp, path)
    return path, len(merged), len(merged) - len(existing)


def export(input_path: Path, output_dir: Path, dates: set[str] | None = None) -> dict[str, Any]:
    files = iter_log_files(input_path)
    groups, stats = collect(files, dates)
    written = []
    for (date, symbol), rows in sorted(groups.items()):
        path, total, added = write_group(output_dir, date, symbol, dedupe(rows))
        written.append({"path": str(path), "rows": total, "added": added})
    stats["outputs"] = written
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
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        stats = export(Path(args.input).expanduser(), Path(args.output).expanduser(),
                       set(args.date) if args.date else None)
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
