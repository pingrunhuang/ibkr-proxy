import importlib.util
from pathlib import Path
import subprocess
import threading
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def diagnostic(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    spec = importlib.util.spec_from_file_location("login_diagnostic_entry", ROOT / "scripts/test_login.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    import _login_check
    return module, _login_check


@pytest.mark.parametrize("md,td,enabled,expected", [
    (True, True, True, 0), (False, True, True, 1),
    (True, False, True, 1), (False, False, True, 1),
    (False, True, False, 0),
])
def test_reports_individual_login_results(diagnostic, capsys, md, td, enabled, expected):
    _, runner = diagnostic
    session = SimpleNamespace(md_ready=threading.Event(), td_ready=threading.Event())
    def connect(timeout):
        if md:
            session.md_ready.set()
        if td:
            session.td_ready.set()
        return td and (md or not enabled)
    session.connect = connect
    assert runner.check_session(session, 0.2, enabled) == expected
    output = capsys.readouterr().out
    assert f"TD: {'PASS' if td else 'FAIL'}" in output
    assert f"MD: {'SKIP' if not enabled else ('PASS' if md else 'FAIL')}" in output


def test_native_connect_hang_has_bounded_wait(diagnostic, capsys):
    _, runner = diagnostic
    release = threading.Event()
    session = SimpleNamespace(md_ready=threading.Event(), td_ready=threading.Event(),
                              connect=lambda timeout: release.wait(1))
    try:
        assert runner.check_session(session, 0.01, True) == 1
        assert "FAIL / timeout" in capsys.readouterr().out
    finally:
        release.set()


def test_native_connect_exception_is_reported(diagnostic):
    _, runner = diagnostic
    def connect(timeout):
        raise RuntimeError("SDK unavailable")
    session = SimpleNamespace(md_ready=threading.Event(), td_ready=threading.Event(), connect=connect)
    with pytest.raises(RuntimeError, match="SDK unavailable"):
        runner.check_session(session, 0.2, True)


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf"])
def test_rejects_unbounded_timeout(diagnostic, value):
    module, _ = diagnostic
    with pytest.raises(SystemExit) as exc:
        module.main(["--timeout", value])
    assert exc.value.code == 2


def test_parent_kills_stuck_worker(diagnostic, monkeypatch):
    _, runner = diagnostic
    class Child:
        killed = False
        def wait(self, timeout=None):
            if timeout is not None:
                raise subprocess.TimeoutExpired("worker", timeout)
            return -9
        def poll(self):
            return None if not self.killed else -9
        def kill(self):
            self.killed = True
    child = Child()
    monkeypatch.setattr(runner.subprocess, "Popen", lambda *a, **kw: child)
    assert runner.run_cli(ROOT / "scripts/test_login.py", runner.parser_for("test"), None, []) == 1
    assert child.killed


def test_worker_loads_env_without_overriding_process(diagnostic, monkeypatch, tmp_path):
    _, runner = diagnostic
    env = tmp_path / "check.env"
    env.write_text("LOGIN_DIAGNOSTIC_VALUE=file\nLOGIN_DIAGNOSTIC_SECOND=loaded\n")
    monkeypatch.setenv("LOGIN_DIAGNOSTIC_VALUE", "process")
    monkeypatch.delenv("LOGIN_DIAGNOSTIC_SECOND", raising=False)
    import os
    def worker(args):
        assert os.environ["LOGIN_DIAGNOSTIC_VALUE"] == "process"
        assert os.environ["LOGIN_DIAGNOSTIC_SECOND"] == "loaded"
        return 0
    try:
        assert runner.run_cli(__file__, runner.parser_for("test"), worker,
                              ["--worker", "--env-file", str(env)]) == 0
    finally:
        os.environ.pop("LOGIN_DIAGNOSTIC_SECOND", None)


class FakeIB:
    def __init__(self, *, accounts=True, quote=True):
        self.accounts = accounts
        self.quote = quote
        self.disconnected = False
        self.cancelled = False
        self.subscribed = False

    async def connectAsync(self, host, port, **kwargs):
        assert kwargs["readonly"] is True
        assert kwargs["clientId"] > 0

    async def reqCurrentTimeAsync(self):
        return "now"

    def managedAccounts(self):
        return ["test"] if self.accounts else []

    async def qualifyContractsAsync(self, contract):
        return [contract]

    def reqMarketDataType(self, value):
        pass

    def reqMktData(self, contract):
        self.subscribed = True
        return SimpleNamespace(bid=1.2 if self.quote else float("nan"), marketDataType=1)

    def isConnected(self):
        return not self.disconnected

    def cancelMktData(self, contract):
        self.cancelled = True

    def disconnect(self):
        self.disconnected = True


@pytest.mark.parametrize("md", [True, False])
def test_ib_readonly_login_and_quote_cleanup(diagnostic, md):
    import asyncio
    module, _ = diagnostic
    ib = FakeIB()
    args = SimpleNamespace(host="test", port=4002, client_id=10001, timeout=1,
                           md=md, market_data_type=1)
    assert asyncio.run(module.check_ib(args, ib, SimpleNamespace(conId=1))) == 0
    assert ib.disconnected
    assert ib.subscribed is md
    assert ib.cancelled is md


def test_ib_missing_account_is_failure(diagnostic):
    import asyncio
    module, _ = diagnostic
    ib = FakeIB(accounts=False)
    args = SimpleNamespace(host="test", port=4002, client_id=10001, timeout=1, md=True)
    with pytest.raises(RuntimeError, match="no managed account"):
        asyncio.run(module.check_ib(args, ib, SimpleNamespace(conId=1)))
    assert ib.disconnected
    assert not ib.subscribed


def test_ib_missing_quote_times_out_and_unsubscribes(diagnostic):
    import asyncio
    module, _ = diagnostic
    ib = FakeIB(quote=False)
    args = SimpleNamespace(host="test", port=4002, client_id=10001, timeout=1,
                           md=True, market_data_type=1)
    async def run():
        await asyncio.wait_for(module.check_ib(args, ib, SimpleNamespace(conId=1)), 0.01)
    with pytest.raises(asyncio.TimeoutError):
        asyncio.run(run())
    assert ib.disconnected and ib.cancelled
