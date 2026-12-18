import importlib.util
from pathlib import Path

import pyarrow.parquet as pq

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
    assert row["time_int"] == 203017911
    assert row["bid"] is None and row["askSize"] is None
    assert row["last"] == 85.7
    assert row["conId"] == 673361355
    assert mod.parse_line(OTHER) is None


def test_fallback_to_conid_and_filename():
    line = SAMPLE.replace('"request_symbol": "FUT:SCI:202702:SGX:100:FEF"', '"request_symbol": ""')
    _, symbol, _ = mod.parse_line(line)
    assert symbol == "673361355"
    assert mod.safe_filename("FUT:SCI:202702:SGX:100:FEF") == "FUT_SCI_202702_SGX_100_FEF"


def test_export_and_rerun_merges_without_duplicates(tmp_path):
    log = tmp_path / "logs" / "ibkr_proxy.log"
    log.parent.mkdir()
    second = SAMPLE.replace("20:30:17.912", "20:30:18.912").replace("12:30:17.911832", "12:30:18.911832")
    log.write_text("\n".join([SAMPLE, OTHER, second, SAMPLE]) + "\n", encoding="utf-8")
    out = tmp_path / "out"

    assert mod.main(["-i", str(log.parent), "-o", str(out)]) == 0
    path = out / "2026-12-17" / "FUT_SCI_202702_SGX_100_FEF.parquet"
    table = pq.read_table(path)
    assert table.num_rows == 2
    assert table.column("time_int").to_pylist() == [203017911, 203018911]
    assert table.column("bid").to_pylist() == [None, None]
    assert "time_int" in table.schema.names

    assert mod.main(["-i", str(log), "-o", str(out)]) == 0
    assert pq.read_table(path).num_rows == 2
