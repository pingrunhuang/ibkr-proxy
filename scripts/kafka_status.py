#!/usr/bin/env python3
"""Show the Kafka tick queue status of a running ibkr-proxy.

    uv run python scripts/kafka_status.py
    uv run python scripts/kafka_status.py --watch
    uv run python scripts/kafka_status.py --watch 5
    uv run python scripts/kafka_status.py --host 127.0.0.1 --port 5556 --json

The port comes from --port, then the ZMQ_REP_PORT environment variable, then
ZMQ_REP_PORT in the project's .env, and defaults to 5556.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import zmq
from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 5556
DEFAULT_TIMEOUT = 3.0
DEFAULT_WATCH_INTERVAL = 2.0
DISPLAY_TIMEZONE = timezone(timedelta(hours=8))

FIELDS = (
    "enabled",
    "queue_size",
    "queue_max_size",
    "in_flight",
    "delivered",
    "failed",
    "dropped",
    "last_error",
    "topic",
    "bootstrap_servers",
)


class StatusError(Exception):
    pass


def parse_port(value: str) -> int:
    try:
        port = int(value)
    except ValueError:
        raise ValueError(f"invalid port: {value!r}") from None
    if not 1 <= port <= 65535:
        raise ValueError(f"port must be between 1 and 65535: {value!r}")
    return port


def positive_seconds(value: str) -> float:
    try:
        seconds = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid number of seconds: {value!r}") from None
    if not math.isfinite(seconds) or seconds <= 0 or seconds > 86400:
        raise argparse.ArgumentTypeError("seconds must be greater than 0 and at most 86400")
    return seconds


def port_arg(value: str) -> int:
    try:
        return parse_port(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Show the Kafka tick queue status of a running ibkr-proxy."
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help="ibkr-proxy host (default: 127.0.0.1)")
    parser.add_argument(
        "--port",
        type=port_arg,
        help="ZeroMQ REP port (default: ZMQ_REP_PORT from environment or .env, otherwise 5556)",
    )
    parser.add_argument(
        "--timeout",
        type=positive_seconds,
        default=DEFAULT_TIMEOUT,
        help="seconds to wait for a response (default: 3)",
    )
    parser.add_argument(
        "--watch",
        nargs="?",
        const=DEFAULT_WATCH_INTERVAL,
        type=positive_seconds,
        metavar="SECONDS",
        help="refresh repeatedly every SECONDS (default: 2); stop with Ctrl+C",
    )
    parser.add_argument("--json", action="store_true", help="print the status as JSON")
    args = parser.parse_args(argv)

    args.host = args.host.strip()
    if not args.host:
        parser.error("--host must not be empty")

    if args.port is None:
        port = os.getenv("ZMQ_REP_PORT")
        if port is None:
            env_path = PROJECT_ROOT / ".env"
            if env_path.is_file():
                try:
                    port = dotenv_values(env_path).get("ZMQ_REP_PORT")
                except (OSError, UnicodeError) as exc:
                    parser.error(f"could not read {env_path}: {exc}")
        if port is None:
            args.port = DEFAULT_PORT
        else:
            try:
                args.port = parse_port(port.strip())
            except ValueError as exc:
                parser.error(f"ZMQ_REP_PORT: {exc}")
    return args


def make_endpoint(host: str, port: int) -> str:
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    return f"tcp://{host}:{port}"


def validate_response(response: object) -> dict:
    if not isinstance(response, dict):
        raise StatusError("ibkr-proxy returned an unexpected response: expected a JSON object")
    if response.get("status") == "error":
        message = response.get("message") or "unknown error"
        raise StatusError(f"ibkr-proxy returned an error: {message}")
    missing = [field for field in FIELDS if field not in response]
    if missing:
        raise StatusError(f"ibkr-proxy response is missing fields: {', '.join(missing)}")
    return response


def query_status(endpoint: str, timeout: float) -> dict:
    context = zmq.Context()
    socket = context.socket(zmq.REQ)
    try:
        timeout_ms = max(1, math.ceil(timeout * 1000))
        socket.setsockopt(zmq.LINGER, 0)
        socket.setsockopt(zmq.SNDTIMEO, timeout_ms)
        socket.setsockopt(zmq.RCVTIMEO, timeout_ms)
        socket.connect(endpoint)
        deadline = time.monotonic() + timeout
        socket.send_json({"action": "kafka_status"})
        remaining_ms = max(1, math.ceil((deadline - time.monotonic()) * 1000))
        if not socket.poll(remaining_ms):
            raise zmq.Again()
        data = socket.recv()
    except zmq.Again:
        raise StatusError(
            f"No response from ibkr-proxy at {endpoint} within {timeout:g} seconds. "
            "Check that ibkr-proxy is running and that the host and REP port are correct."
        ) from None
    except zmq.ZMQError as exc:
        raise StatusError(f"Could not query ibkr-proxy at {endpoint}: {exc}") from None
    finally:
        socket.close(linger=0)
        context.term()

    try:
        response = json.loads(data)
    except (ValueError, UnicodeError):
        raise StatusError(f"ibkr-proxy at {endpoint} returned invalid JSON") from None
    return validate_response(response)


def format_status(status: dict, as_json: bool = False) -> str:
    values = {field: status[field] for field in FIELDS}
    if as_json:
        return json.dumps(values, ensure_ascii=False)
    lines = []
    width = max(len(field) for field in FIELDS)
    for field, value in values.items():
        if value is None:
            text = "-"
        elif isinstance(value, bool):
            text = "true" if value else "false"
        else:
            text = str(value)
        lines.append(f"{field:<{width}}  {text}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    endpoint = make_endpoint(args.host, args.port)
    try:
        while True:
            status = query_status(endpoint, args.timeout)
            if args.watch is not None and not args.json:
                now = datetime.now(DISPLAY_TIMEZONE).strftime("%Y-%m-%d %H:%M:%S")
                print(f"--- {now} (UTC+8) {endpoint} ---")
            print(format_status(status, as_json=args.json), flush=True)
            if args.watch is None:
                return 0
            time.sleep(args.watch)
    except KeyboardInterrupt:
        return 0 if args.watch is not None else 130
    except StatusError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

