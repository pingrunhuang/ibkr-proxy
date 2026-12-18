# IBKR ZeroMQ Proxy

A high-performance, asynchronous proxy that bridges the Interactive Brokers (IBKR) API to ZeroMQ. It allows multiple downstream services to consume real-time market data, account updates, and trade executions without maintaining individual connections to the IB API.

## Features
- **Headless IB Gateway**: Runs in Docker with automated login (IBC).
- **ZeroMQ PUB/SUB**: Broadcasts data to any number of consumers.
- **ZeroMQ REQ/REP commands**: Account, position, order, and runtime market-data subscription commands.
- **Asynchronous**: Built with `ib_async` and `asyncio` for high throughput.
- **Auto-reconnect**: Automatically reconnects to IB Gateway if the connection is lost.

## Architecture
```
IBKR Server <-> IB Gateway (Docker) <-> Python Proxy <-> ZeroMQ PUB/SUB + REQ/REP
```

## Setup

### 1. Prerequisites
- Docker and Docker Compose
- Python 3.10+

### 2. Configure IBKR Credentials
Copy the `.env.example` file to `.env` and fill in your IBKR paper trading credentials:
```bash
cp .env.example .env
```
Edit `.env`:
- `TWS_USERID`: Your IBKR username
- `TWS_PASSWORD`: Your IBKR password
- `TRADING_MODE`: `paper` (highly recommended for testing)
- `IB_SYMBOLS`: optional comma-separated startup subscriptions.
- `IB_ENABLE_MD`: set to `false` to disable startup and runtime market-data subscriptions. IB market data and trading still share one Gateway connection.
- `ZMQ_PUB_PORT`: market-data/event publish port, default `5555`.
- `ZMQ_REP_PORT`: command port, default `5556`.

Complete `.env` template:

```env
# IB Gateway / IBC login
TWS_USERID=your_ibkr_username
TWS_PASSWORD=your_ibkr_password
TRADING_MODE=paper
TWS_ACCEPT_EULA=yes
READ_ONLY_API=no

# IB Gateway VNC password used by docker-compose.yml.
# docker-compose maps this into the container as VNC_SERVER_PASSWORD.
VNC_PASSWORD=ibgateway

# Logging
LOG_LEVEL=INFO
LOG_BACKUP_COUNT=30

# Proxy connection to IB Gateway.
# docker-compose overrides these to IB_HOST=ib-gateway and IB_API_PORT=4004.
IB_HOST=127.0.0.1
IB_API_PORT=4002
IB_CLIENT_ID=99

# Initial market data subscriptions for proxy startup.
# Runtime subscriptions can also be requested via the subscribe_market_data command.
IB_ENABLE_MD=true
# Ambiguous futures such as COMEX silver need a multiplier or trading class.
# Example standard silver: FUT:SI:202608:COMEX:5000:SI
# Example mini silver: FUT:SI:202608:COMEX:1000:SIL
IB_SYMBOLS=FX:USDCNH,FUT:SI:202608:COMEX:5000:SI

# ZeroMQ ports exposed by the proxy.
ZMQ_PUB_PORT=5555
ZMQ_REP_PORT=5556
```

### 3. Start IB Gateway and Proxy
```bash
docker compose up --build -d
```
Check logs to ensure it logs in successfully:
```bash
docker compose logs -f
```

The compose stack starts:
- `ib-gateway`: IB Gateway/IBC.
- `ib-proxy`: Python proxy connected to `ib-gateway:4004`.

From the trading engine host, use:
```env
ZMQ_HOST=127.0.0.1
ZMQ_PORT=5555
ZMQ_REP_PORT=5556
```

The systemd installer supports these one-off override variables when running
`scripts/install_systemd.sh`; they are shell environment overrides, not values
that the service reads from `.env` at runtime:

```env
SYSTEMD_UNIT_DIR=/etc/systemd/system
SKIP_SYSTEMD_RELOAD=false
```

The installer only installs `ibkr-proxy.service`. Scheduling is handled by
Prefect, not by systemd timers.

### 4. Install Proxy Dependencies for Local Development
```bash
# Install uv if you haven't: https://astral.sh/uv/install.sh
uv sync
```

### 5. Run the Proxy Locally
```bash
# Example: Subscribe to forex and futures
uv run src/main.py --symbols "FX:USDCNH,FUT:SI:202608:COMEX:5000:SI"
```

### 6. Test with a Consumer
In another terminal:
```bash
uv run src/consumer_example.py
```

## ZeroMQ Topics
- `status.IB`: Trader-session notices. The JSON object always includes `gateway_name`, `ib_connected`, `md_enabled`, `td_enabled`, and `reason`. Optional `error_code` / `error_message` are added for IB API errors. Optional `status` is a CTP-family session name. It is omitted for a normal connect, reconnect, or connectivity-restored notice. The trading engine reads this field as `data.status`.
- `marketdata.IB.<conId>`: Streaming tick data keyed by IBKR's unique contract ID.
  - Example: `marketdata.IB.760200615`
  - The payload includes `request_symbol`, `symbol_key`, `conId`, `localSymbol`, `lastTradeDateOrContractMonth`, `multiplier`, and `tradingClass`.
- `account.<account_id>`: Account balance and margin.
- `portfolio.<account_id>`: Position updates.
- `executions.<account_id>`: Order fills and trade details.
- `pnl.<account_id>.account`: Daily PnL for the account.
- `pnl.<account_id>.<conId>`: Daily PnL for a specific contract.

### `status.IB`

Example when the API socket to TWS/Gateway drops:

```json
{
  "gateway_name": "IB",
  "ib_connected": false,
  "md_enabled": true,
  "td_enabled": true,
  "reason": "Trading connection to TWS/IB Gateway lost",
  "status": "TD_DISCONNECTED"
}
```

`status` uses the same hard-stop names as CTP-family proxies. Market-data farm notices never use a `TD_*` name. The proxy keeps its own reconnect loop; publishing a status does not stop it.

| Condition | `status` |
| --- | --- |
| API socket to TWS/Gateway lost after a ready session (`disconnectedEvent`), or IB errors 504 / 1300 | `TD_DISCONNECTED` |
| IB server connectivity lost while the API socket stays up: 1100 and 2110 | `TD_DISCONNECTED` |
| `connectAsync` failure, reconnect failure, client id already in use (326), couldn't connect (502), or handshake rejected (503) | `TD_LOGIN_FAILED` |
| Market-data / HMDS / sec-def farm broken (2103 / 2105 / 2157) | `MD_DISCONNECTED` |
| Farm OK or inactive (2104 / 2106 / 2107 / 2108 / 2119 / 2158) | field omitted |
| Connectivity restored (1101 / 1102), successful connect, or successful reconnect | field omitted |
| Planned proxy shutdown (`stop()`, including the disconnect it triggers) | not published |

1100 means "Connectivity between IB and TWS has been lost" and 2110 means "Connectivity between TWS and server is broken." TWS may keep the API socket open and ib_async treats the whole 2100-2199 band as warnings, but 2110 is not a market-data farm. Both are published as `TD_DISCONNECTED` so a loss of IB server connectivity hard-stops trading the same way a CTP front disconnect does. The proxy does not tear down a still-open socket on those codes; its reconnect loop runs only when `isConnected()` is false. 1101/1102 report that connectivity was restored and are not hard-stop names. An engine that already halted on 1100/2110 will not resume because of them.

This API client does not see TWS/IBC username or password failures, and IB has no settlement-confirm step, so the proxy does not emit `TD_AUTH_FAILED` or `SETTLEMENT_CONFIRM_FAILED`.

## ZeroMQ Commands
Send JSON requests to `tcp://<host>:5556`:

- `{"action": "get_account"}`
- `{"action": "ping"}`
- `{"action": "get_positions"}`
- `{"action": "get_orders"}`
- `{"action": "get_trades", "client_id": "multi-market-engine", "strategy_id": "GcStrategy", "after_id": 0, "limit": 500}`
- `{"action": "qualify_contracts", "symbols": ["FUT:SI:202608:COMEX:5000:SI"]}`
- `{"action": "subscribe_market_data", "symbols": ["CASH.USD.CNH.IDEALPRO"]}`
- `{"action": "subscribe_market_data", "symbols": ["FUT:SI:202608:COMEX:5000:SI"]}`
- `{"action": "place_order", "con_id": 760200615, "qty": 1, "action_type": "BUY", "order_type": "LMT", "lmt_price": 38.0}`
- `{"action": "cancel_order", "order_id": 123}`

Execution payloads are written to the ownership SQLite database before PUB delivery.
`get_trades` is owner-scoped and cursor-paginated so the Engine can replay fills after
startup or reconnect; Engine-side `event_id` processing remains idempotent.

`qualify_contracts` resolves readable symbols without subscribing. `subscribe_market_data` resolves and subscribes. Both return contract metadata with the ZMQ topic:
```json
{
  "request_symbol": "FUT:SI:202608:COMEX:5000:SI",
  "symbol_key": "FUT.SI.USD.COMEX.20260827.5000.SI",
  "topic": "marketdata.IB.760200615",
  "conId": 760200615,
  "secType": "FUT",
  "symbol": "SI",
  "currency": "USD",
  "exchange": "COMEX",
  "localSymbol": "SIQ6",
  "lastTradeDateOrContractMonth": "20260827",
  "multiplier": "5000",
  "tradingClass": "SI"
}
```

If `place_order` includes `con_id`, the proxy looks up the qualified contract in its local registry and sends IB a conId-only contract (`conId` plus `exchange`). `subscribe_market_data` does the same after qualification. That keeps ICE Brent last-trade timestamps out of `reqMktData` / `placeOrder` while `.env` symbols stay human-readable.

Supported symbol formats for `subscribe_market_data` include:
- `CASH.USD.CNH.IDEALPRO`
- `FX:USDCNH`
- `FUT.ES.USD.CME.202609`
- `FUT:ES:202609:CME`
- `ES:202609:CME`
- `FUT:SI:202608:COMEX:5000:SI`
- `FUT.SI.USD.COMEX.202608.multiplier=1000.tradingClass=SIL`

Some futures share the same symbol, month, and exchange. COMEX silver is one example: `SI` can resolve to standard silver (`multiplier=5000`, `tradingClass=SI`) or mini silver (`multiplier=1000`, `tradingClass=SIL`). Use an explicit multiplier or trading class when IBKR reports an ambiguous contract.

## Tests
Proxy-side unit tests mock IBKR objects and do not require a live IB Gateway:
```bash
uv run --with pytest pytest tests -q
```

These tests validate contract parsing, order payload normalization, subscription calls, and `status.IB` session names (trading disconnect, market-data farm warnings, connect/login failure, planned shutdown, and successful connect). Live IBKR integration checks should be run from the trading engine test suite with the explicit integration flags documented there.


## TD / MD 登录诊断

在本项目目录运行：

```bash
uv run python scripts/test_login.py --timeout 20
uv run python scripts/test_login.py --env-file /path/to/.env --timeout 30
uv run python scripts/test_login.py --no-md
```

默认读取项目根目录 `.env`，已有进程环境变量优先；默认测试 TD 和 MD，
即使服务配置关闭 MD 也会测试它，使用 `--no-md` 可仅检查 TD。
脚本使用独立子进程和临时工作目录，输出各通道状态、失败原因及超时信息，
成功返回 `0`，失败返回 `1`，参数错误返回 `2`。正常登录等待上限由
`--timeout` 控制，原生初始化或退出卡住时，最多额外等待 5 秒后结束子进程。
不启动 ZeroMQ 服务，不下单或撤单，不访问生产订单数据库。

IBKR 的 TD/MD 共用已登录的 IB Gateway/TWS API 会话。本脚本不会自动登录
IB Gateway/TWS；TD PASS 表示 API 有回复且能看到管理账户，不代表已测试下单权限。
使用 `readonly=True`，默认测试 client ID 为 `IB_CLIENT_ID + 10000`，可通过
`IB_LOGIN_TEST_CLIENT_ID` 或 `--client-id` 指定未占用的正整数。
MD 默认订阅 EUR/USD（IDEALPRO），收到有效报价后退订；可用 `--contract`
传入 IB Contract 字段 JSON，用 `--market-data-type 3` 请求延迟行情。
没有行情权限或休市无报价也可能导致 MD 超时，并不一定是网络问题。

镜像已包含脚本；重新构建后，可在已注入柜台环境变量的容器中运行：

```bash
uv run --no-sync python scripts/test_login.py --timeout 20
```

诊断会建立独立登录会话；柜台若限制同账号多点登录，请在维护窗口使用。
