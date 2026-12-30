"""把 IB 行情 tick 以 Protobuf（trading.v1.Tick）异步发送到 Kafka。

设计要点：
- IB 回调线程只做转换 + 入队（O(1)、非阻塞、线程安全），不做任何网络 I/O。
- 独立的后台守护线程负责惰性初始化 Schema Registry / Producer 并发送。
- Kafka 或 Schema Registry 不可用时，tick 留在有上限的内存队列里重试；
  队列满时丢弃最旧的 tick。
- 任何 Kafka 故障都不影响 ZeroMQ 发布。
"""

from __future__ import annotations

import math
import os
import threading
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from loguru import logger

from pb import tick_pb2

DISPLAY_TIMEZONE = timezone(timedelta(hours=8))

TRUE_VALUES = frozenset({"1", "true", "yes", "on", "y"})
FALSE_VALUES = frozenset({"0", "false", "no", "off", "n", ""})


# ---------------------------------------------------------------- settings

def _env_str(name: str, default: str) -> str:
    value = os.getenv(name)
    if value is None:
        return default
    value = value.strip()
    return value if value else default


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None or not value.strip():
        return default
    text = value.strip().lower()
    if text in TRUE_VALUES:
        return True
    if text in FALSE_VALUES:
        return False
    raise ValueError(f"{name} 必须是布尔值（true/false），当前为: {value}")


def _env_number(name: str, default, cast, minimum=None):
    value = os.getenv(name)
    if value is None or not value.strip():
        result = default
    else:
        try:
            result = cast(value.strip())
        except ValueError:
            raise ValueError(f"{name} 必须是数字，当前为: {value}") from None
    if minimum is not None and result < minimum:
        raise ValueError(f"{name} 不能小于 {minimum}，当前为: {result}")
    return result


@dataclass(frozen=True)
class KafkaSettings:
    enabled: bool = False
    bootstrap_servers: str = "127.0.0.1:29093"
    schema_registry_url: str = "http://127.0.0.1:8081"
    tick_topic: str = "ticks"
    security_protocol: str = "PLAINTEXT"
    client_id: str = "ib-proxy"
    sasl_mechanism: str = "PLAIN"
    sasl_username: str = ""
    sasl_password: str = ""
    ssl_ca_location: str = ""
    linger_ms: int = 20
    batch_size: int = 65536
    compression_type: str = "lz4"
    acks: str = "1"
    delivery_timeout_ms: int = 120000
    enable_idempotence: bool = False
    queue_max_size: int = 10000
    retry_interval_seconds: float = 1.0
    retry_max_interval_seconds: float = 5.0
    flush_timeout_seconds: float = 10.0
    queue_log_interval_seconds: float = 10.0

    @classmethod
    def from_env(cls) -> "KafkaSettings":
        protocol = _env_str("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").upper()
        if protocol not in ("PLAINTEXT", "SASL_SSL"):
            raise ValueError(
                f"不支持的 KAFKA_SECURITY_PROTOCOL: {protocol}（支持 PLAINTEXT、SASL_SSL）"
            )
        acks = _env_str("KAFKA_ACKS", "1").lower()
        if acks not in ("0", "1", "all", "-1"):
            raise ValueError(f"KAFKA_ACKS 必须是 0、1 或 all，当前为: {acks}")
        idempotence = _env_bool("KAFKA_ENABLE_IDEMPOTENCE", False)
        if idempotence and acks not in ("all", "-1"):
            if os.getenv("KAFKA_ACKS", "").strip():
                raise ValueError("KAFKA_ENABLE_IDEMPOTENCE=true 时 KAFKA_ACKS 必须为 all")
            # 未显式设置 acks 时，幂等发送要求 acks=all，自动提升
            acks = "all"
        retry_interval = _env_number("KAFKA_RETRY_INTERVAL_SECONDS", 1.0, float, 0.0)
        retry_max = _env_number("KAFKA_RETRY_MAX_INTERVAL_SECONDS", 5.0, float, 0.0)
        if retry_max < retry_interval:
            retry_max = retry_interval
        settings = cls(
            enabled=_env_bool("KAFKA_ENABLED", False),
            bootstrap_servers=_env_str("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:29093"),
            schema_registry_url=_env_str("SCHEMA_REGISTRY_URL", "http://127.0.0.1:8081"),
            tick_topic=_env_str("TICK_TOPIC", "ticks"),
            security_protocol=protocol,
            client_id=_env_str("KAFKA_CLIENT_ID", "ib-proxy"),
            sasl_mechanism=_env_str("KAFKA_SASL_MECHANISM", "PLAIN"),
            sasl_username=os.getenv("KAFKA_SASL_USERNAME", "").strip(),
            sasl_password=os.getenv("KAFKA_SASL_PASSWORD", ""),
            ssl_ca_location=os.getenv("KAFKA_SSL_CA_LOCATION", "").strip(),
            linger_ms=_env_number("KAFKA_LINGER_MS", 20, int, 0),
            batch_size=_env_number("KAFKA_BATCH_SIZE", 65536, int, 1),
            compression_type=_env_str("KAFKA_COMPRESSION_TYPE", "lz4").lower(),
            acks=acks,
            delivery_timeout_ms=_env_number("KAFKA_DELIVERY_TIMEOUT_MS", 120000, int, 1),
            enable_idempotence=idempotence,
            queue_max_size=_env_number("KAFKA_QUEUE_MAX_SIZE", 10000, int, 1),
            retry_interval_seconds=retry_interval,
            retry_max_interval_seconds=retry_max,
            flush_timeout_seconds=_env_number("KAFKA_FLUSH_TIMEOUT_SECONDS", 10.0, float, 0.0),
            queue_log_interval_seconds=_env_number("KAFKA_QUEUE_LOG_INTERVAL_SECONDS", 10.0, float, 0.1),
        )
        if settings.enabled and protocol == "SASL_SSL":
            settings.kafka_security_config()
        return settings

    def kafka_security_config(self) -> dict[str, str]:
        """返回 librdkafka 的安全配置。PLAINTEXT 时返回空 dict。"""
        protocol = self.security_protocol.upper()
        if protocol in ("", "PLAINTEXT"):
            return {}
        if protocol != "SASL_SSL":
            raise ValueError(
                f"不支持的 KAFKA_SECURITY_PROTOCOL: {self.security_protocol}（支持 PLAINTEXT、SASL_SSL）"
            )
        missing = [
            name
            for name, value in (
                ("KAFKA_SASL_USERNAME", self.sasl_username),
                ("KAFKA_SASL_PASSWORD", self.sasl_password),
                ("KAFKA_SSL_CA_LOCATION", self.ssl_ca_location),
            )
            if not value
        ]
        if missing:
            raise ValueError("KAFKA_SECURITY_PROTOCOL=SASL_SSL 时必须设置: " + ", ".join(missing))
        if not Path(self.ssl_ca_location).is_file():
            raise FileNotFoundError(f"找不到 CA 证书: {self.ssl_ca_location}")
        return {
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": self.sasl_mechanism or "PLAIN",
            "sasl.username": self.sasl_username,
            "sasl.password": self.sasl_password,
            "ssl.ca.location": self.ssl_ca_location,
        }

    def producer_config(self) -> dict[str, Any]:
        conf: dict[str, Any] = {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.client_id,
            "linger.ms": self.linger_ms,
            "batch.size": self.batch_size,
            "compression.type": self.compression_type,
            "acks": self.acks,
            "retries": 2_147_483_647,
            "delivery.timeout.ms": self.delivery_timeout_ms,
            "max.in.flight.requests.per.connection": 5,
            "socket.keepalive.enable": True,
            "enable.idempotence": self.enable_idempotence,
        }
        conf.update(self.kafka_security_config())
        return conf


# ---------------------------------------------------------------- conversion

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


def _finite_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(result):
        return None
    return result


def _multiplier_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return int(number)


def _present(value: Any) -> bool:
    return value is not None and str(value).strip() != ""


def kafka_key_for(data: dict[str, Any]) -> str:
    """Kafka key：request_symbol -> symbol_key -> conId -> ""。"""
    for name in ("request_symbol", "symbol_key", "conId"):
        value = data.get(name)
        if _present(value):
            return str(value)
    return ""


def ib_tick_to_proto(data: dict[str, Any], now: datetime | None = None) -> tick_pb2.Tick:
    """把 ib-proxy 发布到 marketdata.IB.* 的 payload 转成 trading.v1.Tick。

    字段语义与 scripts/export_ticks_parquet.py 一致。
    """
    tick = tick_pb2.Tick()
    exchange = data.get("exchange")
    if _present(exchange):
        tick.exchange = str(exchange)
    volume = _finite_float(data.get("volume"))
    if volume is not None:
        tick.volume = volume
    multiplier = _multiplier_int(data.get("multiplier"))
    if multiplier is not None:
        tick.multiplier = multiplier
    request_symbol = data.get("request_symbol")
    if _present(request_symbol):
        tick.request_symbol = str(request_symbol)
    for name in ("bid", "bidSize", "ask", "askSize", "last", "lastSize"):
        value = _finite_float(data.get(name))
        if value is not None:
            setattr(tick, name, value)

    raw_time = data.get("time")
    if isinstance(raw_time, datetime):
        raw_time = raw_time.isoformat()
    if _present(raw_time):
        tick.time = str(raw_time)
    dt_local = _parse_display_dt(raw_time)
    if dt_local is not None:
        tick.date = dt_local.strftime("%Y-%m-%d")
        tick.time_int = _time_int_from_dt(dt_local)
    else:
        current = (now or datetime.now(timezone.utc)).astimezone(DISPLAY_TIMEZONE)
        tick.date = current.strftime("%Y-%m-%d")
        tick.time_int = 0
    return tick


# ---------------------------------------------------------------- publisher

@dataclass
class _Item:
    tick: tick_pb2.Tick
    key: str
    value: bytes | None = None


class KafkaTickPublisher:
    """有上限内存队列 + 后台发送线程的 Kafka tick 发送器。"""

    def __init__(
        self,
        settings: KafkaSettings,
        client_factory: Callable[[KafkaSettings], tuple[Any, Callable[[tick_pb2.Tick], bytes]]] | None = None,
        start: bool = True,
    ) -> None:
        self.settings = settings
        self._client_factory = client_factory or self._default_client_factory
        self._lock = threading.Lock()
        self._queue: deque[_Item] = deque()
        self._wake = threading.Event()
        self._accepting = True
        self._stopping = False
        self._closed = False
        self._producer = None
        self._serialize: Callable[[tick_pb2.Tick], bytes] | None = None
        self._inflight = 0
        self.delivered = 0
        self.failed = 0
        self.dropped = 0
        self.last_error: str | None = None
        self._backoff = settings.retry_interval_seconds
        self._retry_after = 0.0
        self._backlogged = False
        self._last_backlog_log = 0.0
        self._last_drop_log = 0.0
        self._dropped_since_log = 0
        self._thread: threading.Thread | None = None
        if settings.enabled and start:
            self.start()

    # ------------------------------------------------ public API
    def start(self) -> None:
        if self._thread is not None or not self.settings.enabled:
            return
        self._thread = threading.Thread(
            target=self._run, name="kafka-tick-publisher", daemon=True
        )
        self._thread.start()
        logger.info(
            "Kafka tick publisher enabled: topic={} bootstrap={} queue_max_size={}",
            self.settings.tick_topic,
            self.settings.bootstrap_servers,
            self.settings.queue_max_size,
        )

    def enqueue(self, data: dict[str, Any]) -> bool:
        """把一条 IB tick 放入内存队列。O(1)、非阻塞、线程安全。"""
        if not self.settings.enabled:
            return False
        with self._lock:
            if not self._accepting:
                return False
        try:
            item = _Item(ib_tick_to_proto(data), kafka_key_for(data))
        except Exception as exc:  # 转换失败不影响 ZeroMQ
            logger.warning("Kafka tick conversion failed, tick skipped: {}", exc)
            return False
        now = time.monotonic()
        log_drop = False
        dropped_now = 0
        with self._lock:
            if not self._accepting:
                return False
            if len(self._queue) >= self.settings.queue_max_size:
                self._queue.popleft()
                self.dropped += 1
                self._dropped_since_log += 1
                if now - self._last_drop_log >= self.settings.queue_log_interval_seconds:
                    log_drop = True
                    dropped_now = self._dropped_since_log
                    self._dropped_since_log = 0
                    self._last_drop_log = now
            self._queue.append(item)
        if log_drop:
            logger.warning(
                "Kafka queue full (max={}), dropped oldest ticks: {} since last report, dropped_total={}",
                self.settings.queue_max_size,
                dropped_now,
                self.dropped,
            )
        self._wake.set()
        return True

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "status": "ok",
                "enabled": bool(self.settings.enabled),
                "queue_size": len(self._queue),
                "queue_max_size": self.settings.queue_max_size,
                "in_flight": self._inflight,
                "delivered": self.delivered,
                "failed": self.failed,
                "dropped": self.dropped,
                "last_error": self.last_error,
                "topic": self.settings.tick_topic,
                "bootstrap_servers": self.settings.bootstrap_servers,
            }

    def stop(self, timeout: float | None = None) -> None:
        """停止接收新 tick，在超时内尽量发完积压，绝不抛异常。"""
        if self._closed:
            return
        self._closed = True
        timeout = self.settings.flush_timeout_seconds if timeout is None else timeout
        deadline = time.monotonic() + max(timeout, 0.0)
        with self._lock:
            self._accepting = False
            self._stopping = True
        self._wake.set()
        thread = self._thread
        try:
            if thread is not None:
                thread.join(max(deadline - time.monotonic(), 0.0) + 1.0)
            producer = self._producer
            if producer is not None:
                try:
                    producer.flush(max(deadline - time.monotonic(), 0.0))
                except Exception as exc:
                    logger.warning("Kafka flush on shutdown failed: {}", exc)
            with self._lock:
                queued = len(self._queue)
                inflight = self._inflight
                remaining = queued + inflight
            if self.settings.enabled:
                if remaining:
                    logger.warning(
                        "Kafka publisher stopped with {} unsent ticks (queued={}, in_flight={})",
                        remaining, queued, inflight,
                    )
                else:
                    logger.info(
                        "Kafka publisher stopped, all ticks sent: delivered={} failed={} dropped={}",
                        self.delivered, self.failed, self.dropped,
                    )
        except Exception:
            logger.exception("Kafka publisher shutdown error")

    close = stop

    # ------------------------------------------------ internals
    @staticmethod
    def _default_client_factory(settings: KafkaSettings):
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.protobuf import ProtobufSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        sr_client = SchemaRegistryClient({"url": settings.schema_registry_url})
        serializer = ProtobufSerializer(
            tick_pb2.Tick, sr_client, {"use.deprecated.format": False}
        )
        ctx = SerializationContext(settings.tick_topic, MessageField.VALUE)
        producer = Producer(settings.producer_config())
        return producer, (lambda tick: serializer(tick, ctx))

    def _ensure_client(self) -> None:
        if self._producer is not None and self._serialize is not None:
            return
        producer, serialize = self._client_factory(self.settings)
        self._producer = producer
        self._serialize = serialize

    def _requeue_front(self, items: list[_Item]) -> None:
        """把失败的 tick 放回队首，超出上限时丢弃最旧的。"""
        dropped = 0
        with self._lock:
            for item in reversed(items):
                self._queue.appendleft(item)
            while len(self._queue) > self.settings.queue_max_size:
                self._queue.popleft()
                self.dropped += 1
                dropped += 1
        if dropped:
            logger.warning(
                "Kafka queue full while re-queueing, dropped {} oldest ticks, dropped_total={}",
                dropped, self.dropped,
            )

    def _on_delivery(self, err: Any, msg: Any, item: _Item) -> None:
        requeue = False
        with self._lock:
            self._inflight = max(self._inflight - 1, 0)
            if err is None:
                self.delivered += 1
            else:
                self.failed += 1
                self.last_error = str(err)
                requeue = not self._stopping
        if err is not None:
            if requeue:
                self._requeue_front([item])
                self._wake.set()
            else:
                logger.warning("Kafka delivery failed during shutdown: {}", err)

    def _note_error(self, exc: BaseException) -> None:
        now = time.monotonic()
        with self._lock:
            self.last_error = f"{type(exc).__name__}: {exc}"
            backlog = len(self._queue) + self._inflight
            first = not self._backlogged
            should_log = first or (
                now - self._last_backlog_log >= self.settings.queue_log_interval_seconds
            )
            if should_log:
                self._last_backlog_log = now
            self._backlogged = True
            error = self.last_error
        if should_log:
            logger.warning(
                "Kafka {} backlog: queue+in_flight={} last_error={}",
                "send failing, starting" if first else "still failing,",
                backlog,
                error,
            )

    def _check_recovered(self) -> None:
        with self._lock:
            recovered = self._backlogged and not self._queue and self._inflight == 0
            if recovered:
                self._backlogged = False
            delivered = self.delivered
        if recovered:
            logger.info("Kafka backlog drained, delivery recovered: delivered={}", delivered)

    def _log_backlog_periodic(self) -> None:
        now = time.monotonic()
        with self._lock:
            backlog = len(self._queue) + self._inflight
            if not (
                self._backlogged
                and backlog
                and now - self._last_backlog_log >= self.settings.queue_log_interval_seconds
            ):
                return
            self._last_backlog_log = now
            queued, inflight, dropped = len(self._queue), self._inflight, self.dropped
            error = self.last_error
        logger.warning(
            "Kafka backlog: queued={} in_flight={} dropped={} last_error={}",
            queued, inflight, dropped, error,
        )

    def _next_backoff(self) -> float:
        current = self._backoff
        self._backoff = min(
            max(current * 2, self.settings.retry_interval_seconds),
            self.settings.retry_max_interval_seconds,
        )
        return current

    def _run(self) -> None:
        poll_interval = 0.05
        while True:
            try:
                if self._producer is not None:
                    try:
                        self._producer.poll(0)
                    except Exception as exc:
                        self._note_error(exc)
                with self._lock:
                    stopping = self._stopping
                    empty = not self._queue
                if stopping and empty:
                    break
                now = time.monotonic()
                if empty or (now < self._retry_after and not stopping):
                    self._log_backlog_periodic()
                    wait = poll_interval
                    if now < self._retry_after:
                        wait = min(max(self._retry_after - now, 0.001), 0.2)
                    self._wake.wait(wait)
                    self._wake.clear()
                    if self._producer is not None and not stopping:
                        self._check_recovered()
                    continue

                with self._lock:
                    item = self._queue.popleft() if self._queue else None
                if item is None:
                    continue

                try:
                    self._ensure_client()
                    if item.value is None:
                        item.value = self._serialize(item.tick)
                    with self._lock:
                        self._inflight += 1
                    try:
                        self._producer.produce(
                            self.settings.tick_topic,
                            key=item.key.encode("utf-8"),
                            value=item.value,
                            on_delivery=lambda err, msg, item=item: self._on_delivery(err, msg, item),
                        )
                    except BaseException:
                        with self._lock:
                            self._inflight = max(self._inflight - 1, 0)
                        raise
                    self._producer.poll(0)
                    self._backoff = self.settings.retry_interval_seconds
                except Exception as exc:
                    self._requeue_front([item])
                    self._note_error(exc)
                    self._retry_after = time.monotonic() + self._next_backoff()
                    if stopping:
                        # 关闭期间发送仍失败：不再无限重试，留给 stop() 统计未发送数量
                        break
            except Exception:
                logger.exception("Kafka publisher worker error")
                time.sleep(0.1)

        producer = self._producer
        if producer is not None:
            try:
                producer.flush(self.settings.flush_timeout_seconds)
            except Exception as exc:
                logger.warning("Kafka flush failed: {}", exc)


def disabled_status(settings: KafkaSettings | None = None) -> dict[str, Any]:
    settings = settings or KafkaSettings()
    return {
        "status": "ok",
        "enabled": False,
        "queue_size": 0,
        "queue_max_size": settings.queue_max_size,
        "in_flight": 0,
        "delivered": 0,
        "failed": 0,
        "dropped": 0,
        "last_error": None,
        "topic": settings.tick_topic,
        "bootstrap_servers": settings.bootstrap_servers,
    }
