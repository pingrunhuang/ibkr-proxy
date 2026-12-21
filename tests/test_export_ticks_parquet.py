import importlib.util
import io
from pathlib import Path

import pyarrow.parquet as pq
import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "export_ticks_parquet.py"
spec = importlib.util.spec_from_file_location("export_ticks_parquet", SCRIPT)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

SAMPLE = (
    '2026-12-17 20:30:17.912 | DEBUG    | proxy:publish:1061 - Publishing ZMQ topic=marketdata.IB.673361355 '
    'payload={"symbol": "", "currency": "", "secType": "", "exchange": "SGX", "conId": 673361355, '
    '"localSymbol": "", "lastTradeDateOrContractMonth": "", "multiplier": "", "tradingClass": "", '
    '"symbol_key": "SGX", "topic": "marketdata.IB.673361355", "request_symbol": "FUT:SCI:202702:SGX:100:FEF", '
    '"bid": NaN, "bidSize": NaN, "ask": NaN, "askSize": NaN, "last": 85.7, "lastSize": 1.0, "volume": 34176.0, '
    '"time": "2026-12-17T12:30:17.911832+00:00"}'
)
OTHER = '2026-12-17 20:30:18.000 | DEBUG    | proxy:publish:1061 - Publishing ZMQ topic=account.DUQ1 payload={"a": 1}'


def test_parse_sample_line():
    date, symbol, row = mod.parse_line(SAMPLE)
    assert date == "2026-12-17"
    assert symbol == "FUT:SCI:202702:SGX:100:FEF"
    assert row["date"] == "2026-12-17"
    assert row["time_int"] == 203017911
    assert row["bid"] is None and row["askSize"] is None
    assert row["last"] == 85.7
    assert row["exchange"] == "SGX"
    assert "request_symbol" in row
    assert "multiplier" in row
    for excluded in mod.EXCLUDED_FIELDS:
        assert excluded not in row
    assert mod.parse_line(OTHER) is None


def test_fallback_to_conid_and_filename():
    line = SAMPLE.replace('"request_symbol": "FUT:SCI:202702:SGX:100:FEF"', '"request_symbol": ""')
    _, symbol, _ = mod.parse_line(line)
    assert symbol == "673361355"
    assert mod.safe_filename("FUT:SCI:202702:SGX:100:FEF") == "FUT_SCI_202702_SGX_100_FEF"


def test_partition_date_matches_display_timezone_and_falls_back():
    # Log line written on a UTC host after 16:00 UTC: UTC+8 date is 2026-12-18 (02:00:00.000).
    utc_line = (
        '2026-12-17 18:00:00.123 | DEBUG    | proxy:publish:1061 - Publishing ZMQ topic=marketdata.IB.673361355 '
        'payload={"conId": 673361355, "request_symbol": "FUT:SCI:202702:SGX:100:FEF", '
        '"last": 85.0, "time": "2026-12-17T18:00:00.123000+00:00"}'
    )
    date, _, row = mod.parse_line(utc_line)
    assert date == "2026-12-18"
    assert row["time_int"] == 20000123

    # Missing payload time falls back to log prefix date.
    no_time_line = (
        '2026-12-17 18:00:00.123 | DEBUG    | proxy:publish:1061 - Publishing ZMQ topic=marketdata.IB.673361355 '
        'payload={"conId": 673361355, "request_symbol": "FUT:SCI:202702:SGX:100:FEF", "last": 85.0}'
    )
    date, _, row = mod.parse_line(no_time_line)
    assert date == "2026-12-17"
    assert row["time_int"] == 0


def test_export_and_rerun_merges_without_duplicates(tmp_path):
    log = tmp_path / "logs" / "ibkr_proxy.log"
    log.parent.mkdir()
    second = SAMPLE.replace("20:30:17.912", "20:30:18.912").replace("12:30:17.911832", "12:30:18.911832")
    log.write_text("\n".join([SAMPLE, OTHER, second, SAMPLE]) + "\n", encoding="utf-8")
    out = tmp_path / "out"

    assert mod.main(["-i", str(log.parent), "-o", str(out), "--no-progress"]) == 0
    path = out / "2026-12-17" / "FUT_SCI_202702_SGX_100_FEF_2026-12-17_00001.parquet"
    table = pq.read_table(path)
    assert table.num_rows == 2
    assert table.column("time_int").to_pylist() == [203017911, 203018911]
    assert table.column("date").to_pylist() == ["2026-12-17", "2026-12-17"]
    assert table.schema.field("multiplier").type == mod.pa.int64()
    assert table.column("multiplier").to_pylist() == [None, None]
    assert table.column("bid").to_pylist() == [None, None]
    assert "time_int" in table.schema.names
    for excluded in mod.EXCLUDED_FIELDS:
        assert excluded not in table.schema.names
    for level in range(2, 6):
        for field in ("bid", "bidSize", "ask", "askSize"):
            col = f"{field}{level}"
            assert col in table.schema.names
            assert table.column(col).to_pylist() == [None, None]

    mtime_before = path.stat().st_mtime_ns
    assert mod.main(["-i", str(log), "-o", str(out), "--no-progress"]) == 0
    assert pq.read_table(path).num_rows == 2
    assert path.stat().st_mtime_ns == mtime_before


def test_rerun_dedupes_int_vs_float_and_missing_optional_keys(tmp_path):
    log = tmp_path / "ibkr_proxy.log"
    # Integer JSON values in FLOAT_FIELDS and omitted optional columns ("bid", "ask", etc.)
    line_int = (
        '2026-12-17 20:30:17.912 | DEBUG    | proxy:publish:1061 - Publishing ZMQ topic=marketdata.IB.673361355 '
        'payload={"conId": 673361355, "request_symbol": "FUT:SCI:202702:SGX:100:FEF", '
        '"last": 85, "volume": 100, "time": "2026-12-17T12:30:17.911832+00:00"}'
    )
    # Same tick with explicit null optional column and float literal
    line_float = (
        '2026-12-17 20:30:17.912 | DEBUG    | proxy:publish:1061 - Publishing ZMQ topic=marketdata.IB.673361355 '
        'payload={"conId": 673361355, "request_symbol": "FUT:SCI:202702:SGX:100:FEF", '
        '"bid": NaN, "last": 85.0, "volume": 100.0, "time": "2026-12-17T12:30:17.911832+00:00"}'
    )
    log.write_text(line_int + "\n", encoding="utf-8")
    out = tmp_path / "out"

    stats1 = mod.export(log, out, progress=False)
    assert stats1["outputs"][0]["rows"] == 1
    assert stats1["outputs"][0]["added"] == 1

    # Re-run with both forms: neither should produce a duplicate row.
    log.write_text(line_int + "\n" + line_float + "\n", encoding="utf-8")
    stats2 = mod.export(log, out, progress=False)
    path = out / "2026-12-17" / "FUT_SCI_202702_SGX_100_FEF_2026-12-17_00001.parquet"
    assert pq.read_table(path).num_rows == 1
    assert stats2["outputs"][0]["added"] == 0


def test_bounded_batch_flushing_merges_and_dedupes(tmp_path):
    log = tmp_path / "ibkr_proxy.log"
    lines = [
        SAMPLE.replace("12:30:17.911832", f"12:30:{17 + i:02d}.911832")
        for i in range(5)
    ]
    # Add duplicates across batch boundaries
    lines.extend([lines[0], lines[2], lines[4]])
    log.write_text("\n".join(lines) + "\n", encoding="utf-8")
    out = tmp_path / "out"

    stats = mod.export(log, out, progress=False, max_buffer_rows=2)
    path = out / "2026-12-17" / "FUT_SCI_202702_SGX_100_FEF_2026-12-17_00001.parquet"
    assert pq.read_table(path).num_rows == 5
    assert len(stats["outputs"]) == 1
    assert stats["outputs"][0]["rows"] == 5
    assert stats["outputs"][0]["added"] == 5


def test_write_group_cleans_up_temp_file_on_error(tmp_path, monkeypatch):
    _, _, row = mod.parse_line(SAMPLE)

    def _boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(mod.os, "replace", _boom)
    with pytest.raises(OSError, match="disk full"):
        mod.write_group(tmp_path, "2026-12-17", "FUT:SCI:202702:SGX:100:FEF", [row])

    target_dir = tmp_path / "2026-12-17"
    assert list(target_dir.glob("*.tmp")) == []


def test_date_filter_and_missing_input(tmp_path):
    log = tmp_path / "ibkr_proxy.log"
    day2 = SAMPLE.replace("2026-12-17", "2026-12-18")
    log.write_text(SAMPLE + "\n" + day2 + "\n", encoding="utf-8")
    out = tmp_path / "out"

    assert mod.main(["-i", str(log), "-o", str(out), "--date", "2026-12-18", "--no-progress"]) == 0
    assert not (out / "2026-12-17").exists()
    assert (out / "2026-12-18" / "FUT_SCI_202702_SGX_100_FEF_2026-12-18_00001.parquet").exists()

    assert mod.main(["-i", str(tmp_path / "does_not_exist"), "-o", str(out), "--no-progress"]) == 1


def test_rolls_sibling_files_at_max_rows_and_seals_full_parts(tmp_path):
    log = tmp_path / "ibkr_proxy.log"
    sym2_sample = SAMPLE.replace("673361355", "772041613").replace(
        "FUT:SCI:202702:SGX:100:FEF", "FX:USDCNH"
    )
    first_batch = [
        SAMPLE.replace("12:30:17.911832", f"12:30:{10 + i:02d}.911832")
        for i in range(3)
    ] + [
        sym2_sample.replace("12:30:17.911832", f"12:30:{10 + i:02d}.911832")
        for i in range(3)
    ]
    log.write_text("\n".join(first_batch) + "\n", encoding="utf-8")
    out = tmp_path / "out"

    stats1 = mod.export(log, out, progress=False, max_rows=2, max_buffer_rows=2)
    day_dir = out / "2026-12-17"
    p1 = day_dir / "FUT_SCI_202702_SGX_100_FEF_2026-12-17_00001.parquet"
    p2 = day_dir / "FUT_SCI_202702_SGX_100_FEF_2026-12-17_00002.parquet"
    q1 = day_dir / "FX_USDCNH_2026-12-17_00001.parquet"
    q2 = day_dir / "FX_USDCNH_2026-12-17_00002.parquet"

    assert pq.read_table(p1).num_rows == 2
    assert pq.read_table(p2).num_rows == 1
    assert pq.read_table(q1).num_rows == 2
    assert pq.read_table(q2).num_rows == 1
    assert len(stats1["outputs"]) == 4

    p1_mtime = p1.stat().st_mtime_ns
    q1_mtime = q1.stat().st_mtime_ns

    # Append 2 new ticks for symbol 1 plus duplicates from p1 and p2.
    second_batch = first_batch + [
        SAMPLE.replace("12:30:17.911832", "12:30:20.911832"),
        SAMPLE.replace("12:30:17.911832", "12:30:21.911832"),
    ]
    log.write_text("\n".join(second_batch) + "\n", encoding="utf-8")
    mod.export(log, out, progress=False, max_rows=2, max_buffer_rows=2)

    p3 = day_dir / "FUT_SCI_202702_SGX_100_FEF_2026-12-17_00003.parquet"
    # Sealed full parts must never be rewritten.
    assert p1.stat().st_mtime_ns == p1_mtime
    assert q1.stat().st_mtime_ns == q1_mtime
    assert pq.read_table(p1).num_rows == 2
    assert pq.read_table(p2).num_rows == 2
    assert pq.read_table(p3).num_rows == 1
    assert pq.read_table(q2).num_rows == 1


def test_max_rows_cli_and_env(tmp_path, monkeypatch):
    log = tmp_path / "ibkr_proxy.log"
    lines = [
        SAMPLE.replace("12:30:17.911832", f"12:30:{10 + i:02d}.911832")
        for i in range(5)
    ]
    log.write_text("\n".join(lines) + "\n", encoding="utf-8")
    out = tmp_path / "out"

    monkeypatch.setenv(mod.ENV_MAX_ROWS, "2")
    assert mod.main(["-i", str(log), "-o", str(out), "--no-progress"]) == 0
    day_dir = out / "2026-12-17"
    parts = sorted(day_dir.glob("FUT_SCI_202702_SGX_100_FEF_2026-12-17_*.parquet"))
    assert [p.name for p in parts] == [
        "FUT_SCI_202702_SGX_100_FEF_2026-12-17_00001.parquet",
        "FUT_SCI_202702_SGX_100_FEF_2026-12-17_00002.parquet",
        "FUT_SCI_202702_SGX_100_FEF_2026-12-17_00003.parquet",
    ]
    assert [pq.read_table(p).num_rows for p in parts] == [2, 2, 1]

    with pytest.raises(SystemExit) as exc:
        mod.main(["-i", str(log), "-o", str(out), "--max-rows", "0", "--no-progress"])
    assert exc.value.code == 2


def test_preserves_multilevel_depth_and_nulls_missing_levels(tmp_path):
    log = tmp_path / "ibkr_proxy.log"
    deep_line = SAMPLE.replace(
        '"multiplier": "",',
        '"multiplier": "100",',
    ).replace(
        '"askSize": NaN,',
        '"askSize": 2.0, "bid2": 85.5, "bidSize2": 4.0, "ask2": 85.9, "askSize2": 6.0,',
    )
    log.write_text(deep_line + "\n", encoding="utf-8")
    out = tmp_path / "out"

    mod.export(log, out, progress=False)
    path = out / "2026-12-17" / "FUT_SCI_202702_SGX_100_FEF_2026-12-17_00001.parquet"
    table = pq.read_table(path)
    assert table.column("multiplier").to_pylist() == [100]
    assert table.column("bid2").to_pylist() == [85.5]
    assert table.column("bidSize2").to_pylist() == [4.0]
    assert table.column("ask2").to_pylist() == [85.9]
    assert table.column("askSize2").to_pylist() == [6.0]
    assert table.column("bid3").to_pylist() == [None]
    assert table.column("askSize5").to_pylist() == [None]


def test_progress_bar_tty_clears_eol_and_non_tty_milestones():
    class FakeTTY(io.StringIO):
        def isatty(self) -> bool:
            return True

    tty = FakeTTY()
    with mod.ProgressBar(100, "test", enabled=True, stream=tty) as bar:
        bar.advance(50)
    output = tty.getvalue()
    assert "\x1b[K" in output
    assert output.endswith("\n")

    non_tty = io.StringIO()
    with mod.ProgressBar(100, "test", enabled=True, stream=non_tty, count_unit="files") as bar:
        for _ in range(100):
            bar.advance(1)
    lines = non_tty.getvalue().strip().splitlines()
    assert len(lines) == 5  # 0%, 25%, 50%, 75%, 100%
    assert "0/100" in lines[0]
    assert "100/100" in lines[-1]
