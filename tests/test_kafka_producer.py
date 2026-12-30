import asyncio
import importlib
import math
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import kafka_tick_publisher as ktp  # noqa: E402
from pb import tick_pb2  # noqa: E402

KAFKA_ENV = [
    "KAFKA_ENABLED", "KAFKA_BOOTSTRAP_SERVERS", "SCHEMA_REGISTRY_URL", "TICK_TOPIC",
    "KAFKA_SECURITY_PROTOCOL", "KAFKA_CLIENT_ID", "KAFKA_SASL_MECHANISM",
    "KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD", "KAFKA_SSL_CA_LOCATION",
    "KAFKA_LINGER_MS", "KAFKA_BATCH_SIZE", "KAFKA_COMPRESSION_TYPE", "KAFKA_ACKS",
    "KAFKA_DELIVERY_TIMEOUT_MS", "KAFKA_ENABLE_IDEMPOTENCE", "KAFKA_QUEUE_MAX_SIZE",
    "KAFKA_RETRY_INTERVAL_SECONDS", "KAFKA_RETRY_MAX_INTERVAL_SECONDS",
    "KAFKA_FLUSH_TIMEOUT_SECONDS", "KAFKA_QUEUE_LOG_INTERVAL_SECONDS",
]


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in KAFKA_ENV:
        monkeypatch.delenv(name, raising=False)


def sample_payload(**overrides):
    data = {
        "symbol": "SI",
        "exchange": "COMEX",
        "conId": 12345,
        "multiplier": "5000",
        "symbol_key": "FUT.SI.USD.COMEX.202608.5000.SI",
        "topic": "marketdata.IB.12345",
        "request_symbol": "FUT:SI:202608:COMEX:5000:SI",
        "bid": 30.1,
        "bidSize": 3.0,
        "ask": 30.2,
        "askSize": 4.0,
        "last": 30.15,
        "lastSize": 1.0,
        "volume": 1200.0,
        "time": "2026-12-29T08:30:15.123000+00:00",
    }
    data.update(overrides)
    return data


def wait_until(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


# ------------------------------------------------------------ conversion

def test_conversion_maps_ib_fields_and_utc8_time():
    tick = ktp.ib_tick_to_proto(sample_payload())
    assert tick.exchange == "COMEX"
    assert tick.multiplier == 5000
    assert tick.request_symbol == "FUT:SI:202608:COMEX:5000:SI"
    assert tick.bid == pytest.approx(30.1)
    assert tick.bidSize == 3.0
    assert tick.ask == pytest.approx(30.2)
    assert tick.askSize == 4.0
    assert tick.last == pytest.approx(30.15)
    assert tick.lastSize == 1.0
    assert tick.volume == 1200.0
    assert tick.time == "2026-12-29T08:30:15.123000+00:00"
    # 08:30 UTC -> 16:30 UTC+8
    assert tick.date == "2026-12-29"
    assert tick.time_int == 163015123
    for level in range(2, 6):
        for field in ("bid", "bidSize", "ask", "askSize"):
            assert not tick.HasField(f"{field}{level}")
    assert not tick.HasField("symbol")


def test_conversion_date_rolls_over_in_utc8():
    tick = ktp.ib_tick_to_proto(sample_payload(time="2026-12-29T17:00:00.5+00:00"))
    assert tick.date == "2026-12-30"
    assert tick.time_int == 10000500


def test_conversion_matches_parquet_time_int():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
    export = importlib.import_module("export_ticks_parquet")
    for value in (
        "2026-12-29T08:30:15.123000+00:00",
        "2026-12-29T23:59:59.999000+00:00",
        "2026-12-29T01:02:03",
    ):
        tick = ktp.ib_tick_to_proto(sample_payload(time=value))
        assert tick.time_int == export.compute_time_int(value)


class _ExportUnavailable(Exception):
    pass


def test_conversion_filters_nan_inf_and_missing():
    tick = ktp.ib_tick_to_proto(sample_payload(
        bid=float("nan"),
        ask=float("inf"),
        last=None,
        volume=float("-inf"),
        bidSize="nan",
        multiplier="",
    ))
    for field in ("bid", "ask", "last", "volume", "bidSize", "multiplier"):
        assert not tick.HasField(field), field
    assert tick.HasField("askSize")


def test_conversion_multiplier_variants():
    assert ktp.ib_tick_to_proto(sample_payload(multiplier="100")).multiplier == 100
    assert ktp.ib_tick_to_proto(sample_payload(multiplier=1000)).multiplier == 1000
    assert ktp.ib_tick_to_proto(sample_payload(multiplier="1000.0")).multiplier == 1000
    assert not ktp.ib_tick_to_proto(sample_payload(multiplier="abc")).HasField("multiplier")
    assert not ktp.ib_tick_to_proto(sample_payload(multiplier=None)).HasField("multiplier")


def test_conversion_missing_or_bad_time_falls_back_to_current_utc8_date():
    now = datetime(2026, 12, 29, 18, 0, tzinfo=timezone.utc)  # 2026-12-30 02:00 UTC+8
    for value in (None, "", "not-a-time"):
        tick = ktp.ib_tick_to_proto(sample_payload(time=value), now=now)
        assert tick.date == "2026-12-30"
        assert tick.time_int == 0
    assert not ktp.ib_tick_to_proto(sample_payload(time=None), now=now).HasField("time")


def test_key_fallback_order():
    assert ktp.kafka_key_for(sample_payload()) == "FUT:SI:202608:COMEX:5000:SI"
    assert ktp.kafka_key_for(sample_payload(request_symbol="")) == "FUT.SI.USD.COMEX.202608.5000.SI"
    data = sample_payload(request_symbol=None)
    data.pop("symbol_key")
    assert ktp.kafka_key_for(data) == "12345"
    data.pop("conId")
    assert ktp.kafka_key_for(data) == ""


# ------------------------------------------------------------ settings

def test_settings_defaults():
    s = ktp.KafkaSettings.from_env()
    assert s.enabled is False
    assert s.bootstrap_servers == "127.0.0.1:29093"
    assert s.schema_registry_url == "http://127.0.0.1:8081"
    assert s.tick_topic == "ticks"
    assert s.security_protocol == "PLAINTEXT"
    assert s.client_id == "ib-proxy"
    assert s.sasl_mechanism == "PLAIN"
    assert s.sasl_username == "" and s.sasl_password == "" and s.ssl_ca_location == ""
    assert s.linger_ms == 20
    assert s.batch_size == 65536
    assert s.compression_type == "lz4"
    assert s.acks == "1"
    assert s.delivery_timeout_ms == 120000
    assert s.enable_idempotence is False
    assert s.queue_max_size == 10000
    assert s.retry_interval_seconds == 1.0
    assert s.retry_max_interval_seconds == 5.0
    assert s.flush_timeout_seconds == 10.0
    assert s.queue_log_interval_seconds == 10.0
    conf = s.producer_config()
    assert conf["linger.ms"] == 20
    assert conf["compression.type"] == "lz4"
    assert "security.protocol" not in conf


def test_settings_overrides(monkeypatch):
    values = {
        "KAFKA_ENABLED": "true",
        "KAFKA_BOOTSTRAP_SERVERS": "127.0.0.1:39093",
        "SCHEMA_REGISTRY_URL": "http://127.0.0.1:48081",
        "TICK_TOPIC": "ib-ticks",
        "KAFKA_CLIENT_ID": "ib-proxy-test",
        "KAFKA_LINGER_MS": "5",
        "KAFKA_BATCH_SIZE": "32768",
        "KAFKA_COMPRESSION_TYPE": "zstd",
        "KAFKA_ACKS": "all",
        "KAFKA_DELIVERY_TIMEOUT_MS": "30000",
        "KAFKA_ENABLE_IDEMPOTENCE": "true",
        "KAFKA_QUEUE_MAX_SIZE": "50",
        "KAFKA_RETRY_INTERVAL_SECONDS": "0.2",
        "KAFKA_RETRY_MAX_INTERVAL_SECONDS": "2",
        "KAFKA_FLUSH_TIMEOUT_SECONDS": "3",
        "KAFKA_QUEUE_LOG_INTERVAL_SECONDS": "1",
    }
    for k, v in values.items():
        monkeypatch.setenv(k, v)
    s = ktp.KafkaSettings.from_env()
    assert s.enabled is True
    assert s.bootstrap_servers == "127.0.0.1:39093"
    assert s.schema_registry_url == "http://127.0.0.1:48081"
    assert s.tick_topic == "ib-ticks"
    assert s.client_id == "ib-proxy-test"
    assert s.linger_ms == 5
    assert s.batch_size == 32768
    assert s.compression_type == "zstd"
    assert s.acks == "all"
    assert s.delivery_timeout_ms == 30000
    assert s.enable_idempotence is True
    assert s.queue_max_size == 50
    assert s.retry_interval_seconds == 0.2
    assert s.retry_max_interval_seconds == 2.0
    assert s.flush_timeout_seconds == 3.0
    assert s.queue_log_interval_seconds == 1.0
    conf = s.producer_config()
    assert conf["batch.size"] == 32768
    assert conf["delivery.timeout.ms"] == 30000
    assert conf["enable.idempotence"] is True
    assert conf["client.id"] == "ib-proxy-test"


def test_idempotence_promotes_default_acks_and_rejects_conflict(monkeypatch):
    monkeypatch.setenv("KAFKA_ENABLE_IDEMPOTENCE", "true")
    assert ktp.KafkaSettings.from_env().acks == "all"
    monkeypatch.setenv("KAFKA_ACKS", "1")
    with pytest.raises(ValueError, match="KAFKA_ACKS"):
        ktp.KafkaSettings.from_env()


def test_sasl_ssl_validation(monkeypatch, tmp_path):
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    # Disabled: missing SASL settings do not matter.
    assert ktp.KafkaSettings.from_env().security_protocol == "SASL_SSL"
    monkeypatch.setenv("KAFKA_ENABLED", "true")
    with pytest.raises(ValueError, match="KAFKA_SASL_USERNAME"):
        ktp.KafkaSettings.from_env()
    ca = tmp_path / "ca.crt"
    ca.write_text("cert")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "user")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "pw")
    monkeypatch.setenv("KAFKA_SSL_CA_LOCATION", str(tmp_path / "missing.crt"))
    with pytest.raises(FileNotFoundError):
        ktp.KafkaSettings.from_env()
    monkeypatch.setenv("KAFKA_SSL_CA_LOCATION", str(ca))
    conf = ktp.KafkaSettings.from_env().producer_config()
    assert conf["security.protocol"] == "SASL_SSL"
    assert conf["sasl.mechanisms"] == "PLAIN"
    assert conf["ssl.ca.location"] == str(ca)


def test_invalid_security_protocol(monkeypatch):
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SSL")
    with pytest.raises(ValueError):
        ktp.KafkaSettings.from_env()


# ------------------------------------------------------------ fake producer

class FakeProducer:
    def __init__(self, delivery_errors=None, produce_errors=None, auto_deliver=True):
        self.sent = []
        self.pending = []
        self.delivery_errors = list(delivery_errors or [])
        self.produce_errors = list(produce_errors or [])
        self.auto_deliver = auto_deliver
        self.lock = threading.Lock()

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if self.produce_errors:
            raise self.produce_errors.pop(0)
        with self.lock:
            self.pending.append((topic, key, value, on_delivery))

    def poll(self, timeout=0):
        if not self.auto_deliver:
            return 0
        with self.lock:
            pending, self.pending = self.pending, []
        for topic, key, value, cb in pending:
            err = self.delivery_errors.pop(0) if self.delivery_errors else None
            if err is None:
                self.sent.append((topic, key, value))
            cb(err, None)
        return len(pending)

    def flush(self, timeout=None):
        self.poll(0)
        return len(self.pending)


def make_factory(producer, serialize_errors=None, factory_errors=None):
    serialize_errors = list(serialize_errors or [])
    factory_errors = list(factory_errors or [])

    def serialize(tick):
        if serialize_errors:
            raise serialize_errors.pop(0)
        return tick.SerializeToString()

    def factory(settings):
        if factory_errors:
            raise factory_errors.pop(0)
        return producer, serialize

    return factory


def settings(**kw):
    base = dict(
        enabled=True,
        retry_interval_seconds=0.02,
        retry_max_interval_seconds=0.05,
        flush_timeout_seconds=2.0,
        queue_log_interval_seconds=0.5,
    )
    base.update(kw)
    return ktp.KafkaSettings(**base)


def decode(value):
    tick = tick_pb2.Tick()
    tick.ParseFromString(value)
    return tick


# ------------------------------------------------------------ queue behaviour

def test_queue_overflow_drops_oldest():
    pub = ktp.KafkaTickPublisher(settings(queue_max_size=3), client_factory=make_factory(FakeProducer()), start=False)
    for i in range(5):
        assert pub.enqueue(sample_payload(last=float(i)))
    st = pub.status()
    assert st["queue_size"] == 3
    assert st["dropped"] == 2
    kept = [item.tick.last for item in pub._queue]
    assert kept == [2.0, 3.0, 4.0]


def test_enqueue_is_non_blocking_when_client_init_hangs():
    release = threading.Event()

    def factory(settings):
        release.wait(5)
        raise ConnectionError("schema registry down")

    pub = ktp.KafkaTickPublisher(settings(), client_factory=factory)
    try:
        started = time.monotonic()
        for i in range(100):
            pub.enqueue(sample_payload())
        assert time.monotonic() - started < 1.0
    finally:
        release.set()
        pub.stop(timeout=0.5)


def test_retry_after_schema_registry_failure_then_recovers():
    producer = FakeProducer()
    factory = make_factory(
        producer,
        serialize_errors=[ConnectionError("schema registry unreachable")],
    )
    pub = ktp.KafkaTickPublisher(settings(), client_factory=factory)
    try:
        pub.enqueue(sample_payload(last=1.0))
        pub.enqueue(sample_payload(last=2.0))
        assert wait_until(lambda: pub.status()["delivered"] == 2)
        st = pub.status()
        assert st["queue_size"] == 0
        assert st["dropped"] == 0
        assert [decode(v).last for _, _, v in producer.sent] == [1.0, 2.0]
        assert producer.sent[0][1] == b"FUT:SI:202608:COMEX:5000:SI"
    finally:
        pub.stop()


def test_retry_when_client_factory_fails_initially():
    producer = FakeProducer()
    factory = make_factory(producer, factory_errors=[RuntimeError("kafka down")])
    pub = ktp.KafkaTickPublisher(settings(), client_factory=factory)
    try:
        pub.enqueue(sample_payload())
        assert wait_until(lambda: pub.status()["last_error"] is not None)
        assert wait_until(lambda: pub.status()["delivered"] == 1)
    finally:
        pub.stop()


def test_buffer_error_requeues_and_retries():
    producer = FakeProducer(produce_errors=[BufferError("queue full")])
    pub = ktp.KafkaTickPublisher(settings(), client_factory=make_factory(producer))
    try:
        pub.enqueue(sample_payload(last=7.0))
        assert wait_until(lambda: pub.status()["delivered"] == 1)
        assert decode(producer.sent[0][2]).last == 7.0
    finally:
        pub.stop()


def test_delivery_failure_requeues_until_success():
    producer = FakeProducer(delivery_errors=["broker down", "broker down"])
    pub = ktp.KafkaTickPublisher(settings(), client_factory=make_factory(producer))
    try:
        pub.enqueue(sample_payload(last=9.0))
        assert wait_until(lambda: pub.status()["delivered"] == 1)
        st = pub.status()
        assert st["failed"] == 2
        assert st["in_flight"] == 0
        assert st["queue_size"] == 0
        assert decode(producer.sent[0][2]).last == 9.0
    finally:
        pub.stop()


def test_backlog_visible_while_delivery_pending_then_stop_reports_unsent():
    producer = FakeProducer(auto_deliver=False)
    pub = ktp.KafkaTickPublisher(settings(flush_timeout_seconds=0.2), client_factory=make_factory(producer))
    for i in range(3):
        pub.enqueue(sample_payload())
    assert wait_until(lambda: pub.status()["in_flight"] == 3)
    assert pub.status()["queue_size"] == 0
    started = time.monotonic()
    pub.stop()
    assert time.monotonic() - started < 3
    assert not pub.enqueue(sample_payload())


def test_disabled_publisher_does_not_queue():
    pub = ktp.KafkaTickPublisher(ktp.KafkaSettings(enabled=False))
    assert pub.enqueue(sample_payload()) is False
    assert pub.status()["queue_size"] == 0
    pub.stop()


# ------------------------------------------------------------ proxy integration

def load_proxy_module():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
    return importlib.import_module("test_proxy").proxy_module


def make_proxy():
    proxy_module = load_proxy_module()
    instance = proxy_module.IBProxy()
    return instance


def close_proxy(instance):
    if instance.kafka_publisher is not None:
        instance.kafka_publisher.stop()
    instance.order_ownership.close()
    instance.pub_socket.close(0)
    instance.rep_socket.close(0)
    instance.context.term()


class FakeTicker:
    def __init__(self, contract):
        self.contract = contract
        self.bid = 7.1
        self.bidSize = 1.0
        self.ask = 7.2
        self.askSize = 2.0
        self.last = 7.15
        self.lastSize = 1.0
        self.volume = 10.0
        self.time = datetime(2026, 12, 29, 8, 0, tzinfo=timezone.utc)


def test_proxy_kafka_disabled_by_default():
    instance = make_proxy()
    try:
        assert instance.kafka_publisher is None
        status = instance.kafka_status()
        assert status["status"] == "ok"
        assert status["enabled"] is False
        assert status["queue_size"] == 0
        assert status["bootstrap_servers"] == "127.0.0.1:29093"
    finally:
        close_proxy(instance)


def test_proxy_forwards_only_market_data(monkeypatch):
    monkeypatch.setenv("KAFKA_ENABLED", "true")
    instance = make_proxy()
    publisher = instance.kafka_publisher
    assert publisher is not None
    received = []
    monkeypatch.setattr(publisher, "enqueue", lambda data: received.append(data))

    async def run():
        proxy_module = load_proxy_module()
        contract = proxy_module.Contract(conId=555, symbol="CNH", secType="CASH", exchange="IDEALPRO", currency="CNH")
        instance.on_pending_tickers([FakeTicker(contract)])
        instance.on_account_value(type("V", (), {"account": "DU1", "tag": "Cash", "value": "1", "currency": "USD"})())
        instance.on_position_end()
        await asyncio.sleep(0)

    try:
        asyncio.run(run())
        assert len(received) == 1
        assert received[0]["conId"] == 555
        assert received[0]["topic"] == "marketdata.IB.555"
    finally:
        close_proxy(instance)


def test_kafka_status_rep_command(monkeypatch):
    monkeypatch.setenv("KAFKA_ENABLED", "true")
    monkeypatch.setenv("KAFKA_QUEUE_MAX_SIZE", "7")
    instance = make_proxy()
    publisher = instance.kafka_publisher
    monkeypatch.setattr(publisher, "_ensure_client", lambda: None)
    sent = []

    class FakeRep:
        def __init__(self):
            self.calls = 0

        async def poll(self, timeout):
            self.calls += 1
            if self.calls == 1:
                return True
            instance._is_running = False
            return False

        async def recv_json(self):
            return {"action": "kafka_status"}

        async def send_json(self, response):
            sent.append(response)

    original_rep = instance.rep_socket
    instance.rep_socket = FakeRep()
    instance._is_running = True
    try:
        publisher.stop()
        # publisher stopped; status still readable
        asyncio.run(instance._command_loop())
        assert sent and sent[0]["status"] == "ok"
        assert sent[0]["enabled"] is True
        assert sent[0]["queue_max_size"] == 7
        for key in ("queue_size", "in_flight", "delivered", "failed", "dropped", "last_error", "topic", "bootstrap_servers"):
            assert key in sent[0]
    finally:
        instance.rep_socket = original_rep
        close_proxy(instance)


def test_invalid_kafka_settings_keep_proxy_zmq_only(monkeypatch):
    monkeypatch.setenv("KAFKA_ENABLED", "true")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    instance = make_proxy()
    try:
        assert instance.kafka_publisher is None
        assert instance.kafka_status()["enabled"] is False
    finally:
        close_proxy(instance)
