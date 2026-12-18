"""Check IB Gateway API/account connectivity and a market-data response.

IBKR shares one session for TD and MD; this does not log into TWS itself.
uv run python scripts/test_login.py --timeout 30
"""
import asyncio
import json
import math
import os

from _login_check import parser_for, run_cli


async def check_ib(args, ib, contract):
    subscribed = False
    try:
        await ib.connectAsync(
            args.host, args.port, clientId=args.client_id,
            timeout=args.timeout, readonly=True,
        )
        await ib.reqCurrentTimeAsync()
        if not ib.managedAccounts():
            raise RuntimeError("TD: API connected but no managed account is visible")
        print("TD: PASS (API response and managed account visible; order permission not tested)", flush=True)
        if not args.md:
            print("MD: SKIP (--no-md)", flush=True)
            return 0
        qualified = await ib.qualifyContractsAsync(contract)
        if len(qualified) != 1 or not qualified[0]:
            raise RuntimeError("MD: test contract could not be uniquely resolved")
        contract = qualified[0]
        ib.reqMarketDataType(args.market_data_type)
        ticker = ib.reqMktData(contract)
        subscribed = True
        print(f"MD: waiting for quote, conId={contract.conId}", flush=True)
        while ib.isConnected():
            prices = {
                name: getattr(ticker, name, None)
                for name in ("bid", "ask", "last", "close")
            }
            if any(isinstance(value, (int, float)) and math.isfinite(value)
                   and value != -1 for value in prices.values()):
                print(f"MD: PASS (quote received; marketDataType={ticker.marketDataType})", flush=True)
                return 0
            await asyncio.sleep(0.05)
        raise RuntimeError("IB Gateway disconnected while waiting for market data")
    finally:
        try:
            if subscribed and ib.isConnected():
                ib.cancelMktData(contract)
        finally:
            ib.disconnect()


async def run_async(args):
    from ib_async import IB, Contract

    ib = IB()
    ib.errorEvent += lambda req_id, code, message, contract=None: print(
        f"[IB] request={req_id} code={code}: {message}", flush=True,
    )
    contract = Contract(**json.loads(args.contract))
    try:
        return await asyncio.wait_for(check_ib(args, ib, contract), args.timeout)
    except asyncio.TimeoutError:
        print("Login: FAIL / timeout (see TD/MD results above; MD may lack entitlement or quotes)", flush=True)
        return 1


def run_check(args):
    args.host = args.host or os.getenv("IB_HOST", "127.0.0.1")
    args.port = args.port if args.port is not None else int(os.getenv("IB_API_PORT", "4002"))
    if args.client_id is None:
        args.client_id = int(os.getenv(
            "IB_LOGIN_TEST_CLIENT_ID", str(int(os.getenv("IB_CLIENT_ID", "1")) + 10000),
        ))
    if args.client_id <= 0:
        raise ValueError("Use a positive unused client ID; client ID 0 can auto-bind orders")
    if not 1 <= args.port <= 65535:
        raise ValueError("IB API port must be between 1 and 65535")
    print(f"IB Gateway: {args.host}:{args.port}; clientId={args.client_id}; readonly=True", flush=True)
    return asyncio.run(run_async(args))


def main(argv=None):
    parser = parser_for("IBKR")
    parser.add_argument("--host", help="IB_HOST override")
    parser.add_argument("--port", type=int, help="IB_API_PORT override")
    parser.add_argument("--client-id", type=int, help="Unused API client ID (default: IB_LOGIN_TEST_CLIENT_ID or IB_CLIENT_ID + 10000)")
    parser.add_argument("--market-data-type", type=int, choices=(1, 2, 3, 4), default=1,
                        help="1=live, 2=frozen, 3=delayed, 4=delayed-frozen")
    parser.add_argument("--contract", default='{"secType":"CASH","symbol":"EUR","currency":"USD","exchange":"IDEALPRO"}',
                        help="IB Contract fields as JSON; default EUR/USD on IDEALPRO")
    return run_cli(__file__, parser, run_check, argv)


if __name__ == "__main__":
    raise SystemExit(main())
