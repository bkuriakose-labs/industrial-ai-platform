"""Forward telemetry from MQTT to Kafka, checking every reading against the data contract.

Delivery is at least once: a reading is acknowledged to the MQTT broker only after Kafka has
stored it, so a crash or a Kafka outage leads to redelivery, never to a lost reading. The price is
the occasional duplicate, which the storage layer removes by (asset_id, source_row).

Readings that break the contract go to a separate topic with the reason attached, so one bad
message never stops the line and never disappears unseen.

    python -m ingestion.bridge                     # Mosquitto and Kafka from docker compose
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path

from jsonschema import Draft202012Validator

log = logging.getLogger("bridge")

SCHEMA_PATH = Path(__file__).resolve().parent / "schemas" / "telemetry.v1.schema.json"
READINGS_TOPIC = "telemetry.readings.v1"
REJECTED_TOPIC = "telemetry.rejected.v1"
MQTT_TOPIC = "metropt3/+/telemetry"
CLIENT_ID = "telemetry-kafka-bridge"
MAX_ERROR = 500  # characters of a rejection reason kept in the Kafka header


@dataclass(frozen=True)
class Contract:
    """The telemetry schema, checked two ways. ``fast`` is compiled to Python code (about 5 µs a
    reading); ``full`` is the reference validator (about 230 µs), run only on readings ``fast``
    rejects, to word the reason and to overrule ``fast`` if they ever disagree."""

    fast: Callable[[object], object]
    full: Draft202012Validator


def load_validator() -> Contract:
    import fastjsonschema

    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    return Contract(fastjsonschema.compile(schema), Draft202012Validator(schema))


def check(payload: bytes, contract: Contract) -> tuple[dict | None, str | None]:
    """Return the reading, or None and the first reason it breaks the contract."""
    try:
        record = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        return None, f"not JSON: {e}"[:MAX_ERROR]
    try:
        contract.fast(record)
        return record, None
    except Exception:  # fastjsonschema's error; the reference validator words the reason
        pass
    errors = sorted(
        contract.full.iter_errors(record), key=lambda e: list(map(str, e.absolute_path))
    )
    if errors:
        first = errors[0]
        where = "/".join(map(str, first.absolute_path)) or "(root)"
        return None, f"{where}: {first.message}"[:MAX_ERROR]
    return record, None


class AckWindow:
    """MQTT expects acknowledgements in the order messages arrived; Kafka confirms writes in its
    own order (readings and rejects go to different topics). Hold each acknowledgement until
    every earlier message is confirmed too."""

    def __init__(self, send_ack: Callable[[int, int], object]) -> None:
        self._send = send_ack
        self._queue: deque[list] = deque()

    def received(self, mid: int, qos: int) -> list:
        entry = [mid, qos, False]
        self._queue.append(entry)
        return entry

    def confirmed(self, entry: list) -> None:
        entry[2] = True
        while self._queue and self._queue[0][2]:
            mid, qos, _ = self._queue.popleft()
            if qos > 0:
                self._send(mid, qos)

    def __len__(self) -> int:
        return len(self._queue)


@dataclass
class Stats:
    received: int = 0
    published: int = 0
    rejected: int = 0
    started: float = field(default_factory=time.monotonic)

    def line(self, waiting: int) -> str:
        seconds = time.monotonic() - self.started
        rate = self.published / seconds if seconds else 0.0
        return (
            f"received {self.received}, published {self.published}, rejected {self.rejected}, "
            f"awaiting Kafka {waiting}; {seconds:.0f} s, {rate:.3g}/s"
        )


class Bridge:
    """The forwarding logic, without network code, so it can be tested with fakes."""

    def __init__(
        self,
        producer,
        send_ack: Callable[[int, int], object],
        validator: Contract,
        readings_topic: str = READINGS_TOPIC,
        rejected_topic: str = REJECTED_TOPIC,
    ) -> None:
        self._producer = producer
        self._acks = AckWindow(send_ack)
        self._validator = validator
        self._readings, self._rejected = readings_topic, rejected_topic
        self.stats = Stats()
        self.failure: str | None = None
        self.closing = False

    @property
    def waiting(self) -> int:
        return len(self._acks)

    def on_message(self, mqtt_topic: str, payload: bytes, mid: int, qos: int) -> None:
        if self.closing or self.failure:
            return  # left unacknowledged: the broker delivers it again after restart
        self.stats.received += 1
        record, error = check(payload, self._validator)
        entry = self._acks.received(mid, qos)
        headers = [("mqtt_topic", mqtt_topic.encode())]
        if error is None:
            topic, key = self._readings, record["asset_id"].encode()
        else:
            topic, key = self._rejected, None
            headers.append(("error", error.encode()))
            log.warning("rejected a message on %s: %s", mqtt_topic, error)
        callback = partial(self._delivered, entry, error is None)
        while True:
            try:
                self._producer.produce(
                    topic, value=payload, key=key, headers=headers, on_delivery=callback
                )
                return
            except BufferError:  # Kafka is behind: wait for room instead of dropping
                self._producer.poll(0.1)

    def _delivered(self, entry: list, valid: bool, err, _msg) -> None:
        if err is not None:
            # Never acknowledge it: stop, and let the broker redeliver after a restart.
            self.failure = self.failure or f"Kafka did not store a reading: {err}"
            return
        if valid:
            self.stats.published += 1
        else:
            self.stats.rejected += 1
        self._acks.confirmed(entry)


@dataclass
class Options:
    mqtt: str = "127.0.0.1:1883"
    mqtt_topic: str = MQTT_TOPIC
    client_id: str = CLIENT_ID
    kafka: str = "127.0.0.1:9092"
    topic: str = READINGS_TOPIC
    rejected_topic: str = REJECTED_TOPIC
    report_every: float = 10.0


def producer_config(bootstrap: str) -> dict:
    return {
        "bootstrap.servers": bootstrap,
        "client.id": CLIENT_ID,
        "enable.idempotence": True,  # retries never write a reading twice or out of order
        "acks": "all",
        "compression.type": "zstd",
        "linger.ms": 20,
        "delivery.timeout.ms": 60_000,  # then give up, stop, and rely on redelivery
    }


def run(o: Options, stop: threading.Event, ready: threading.Event | None = None) -> int:
    """Forward until ``stop`` is set (0) or a link breaks (1). Restart to resume: the MQTT
    session is persistent, so the broker keeps readings for the bridge while it is away."""
    import paho.mqtt.client as mqtt
    from confluent_kafka import Producer

    producer = Producer(producer_config(o.kafka))
    deadline = time.monotonic() + 30  # compose may still be creating them
    while True:
        existing = producer.list_topics(timeout=15).topics
        missing = [t for t in (o.topic, o.rejected_topic) if t not in existing]
        if not missing or time.monotonic() > deadline or stop.is_set():
            break
        time.sleep(1)
    if missing:
        log.error("Kafka topics missing: %s (docker compose up creates them)", ", ".join(missing))
        return 2

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=o.client_id,
        clean_session=False,  # keep the subscription and queued readings across restarts
        manual_ack=True,
    )
    bridge = Bridge(producer, client.ack, load_validator(), o.topic, o.rejected_topic)
    subscribed = ready or threading.Event()

    def on_connect(c, _userdata, _flags, reason, _props):
        if reason.is_failure:
            bridge.failure = f"MQTT connection refused: {reason}"
        else:
            c.subscribe(o.mqtt_topic, qos=1)

    client.on_connect = on_connect
    client.on_subscribe = lambda *_: subscribed.set()
    client.on_message = lambda _c, _u, m: bridge.on_message(m.topic, m.payload, m.mid, m.qos)
    host, _, port = o.mqtt.rpartition(":")
    client.connect(host, int(port))
    log.info("forwarding mqtt:%s to kafka:%s (%s)", o.mqtt_topic, o.topic, o.kafka)

    next_report = time.monotonic() + o.report_every
    try:
        while not stop.is_set() and bridge.failure is None:
            # One thread does everything: MQTT callbacks and Kafka confirmations never race.
            rc = client.loop(timeout=0.05)
            if rc != mqtt.MQTT_ERR_SUCCESS:
                bridge.failure = f"MQTT connection lost ({mqtt.error_string(rc)})"
            producer.poll(0)
            if subscribed.is_set() and time.monotonic() >= next_report:
                log.info(bridge.stats.line(bridge.waiting))
                next_report += o.report_every
    finally:
        bridge.closing = True
        producer.flush(30)
        for _ in range(20):  # write the remaining acknowledgements out
            if client.loop(timeout=0.05) != mqtt.MQTT_ERR_SUCCESS:
                break
        client.disconnect()
        log.info(bridge.stats.line(bridge.waiting))

    if bridge.failure:
        log.error("%s; stopping so the broker redelivers what Kafka has not stored", bridge.failure)
        return 1
    return 0


def parse(argv: list[str] | None) -> Options:
    d = Options()
    p = argparse.ArgumentParser(
        prog="python -m ingestion.bridge", description=__doc__.split("\n")[0]
    )
    p.add_argument("--mqtt", default=d.mqtt, help="broker host:port")
    p.add_argument("--mqtt-topic", default=d.mqtt_topic, help="topic filter to subscribe to")
    p.add_argument("--client-id", default=d.client_id, help="MQTT session to resume")
    p.add_argument("--kafka", default=d.kafka, help="bootstrap servers")
    p.add_argument("--topic", default=d.topic, help="Kafka topic for valid readings")
    p.add_argument("--rejected-topic", default=d.rejected_topic, help="Kafka topic for rejects")
    p.add_argument("--report-every", type=float, default=d.report_every, help="seconds")
    return Options(**vars(p.parse_args(argv)))


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = threading.Event()
    for name in ("SIGINT", "SIGTERM"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), lambda *_: stop.set())
    return run(parse(argv), stop)


if __name__ == "__main__":
    sys.exit(main())
