"""Replay -> Mosquitto -> bridge -> Kafka, on the real brokers. Needs ``docker compose up``."""

import os
import threading
import uuid
from pathlib import Path

import pytest

from ingestion.bridge import Options, run
from ingestion.replay import main as replay

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("IAP_STACK") != "1", reason="set IAP_STACK=1"),
]

MQTT = os.environ.get("MQTT_BROKER", "127.0.0.1:1883")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
SAMPLE = (
    Path(__file__).resolve().parents[2] / "sample-data" / "metropt3-2020-04-17T22-to-04-18T02.csv"
)
ROWS = 1270


@pytest.fixture
def names():
    """Private MQTT topics, Kafka topics and session, so runs never see each other's data."""
    from confluent_kafka.admin import AdminClient, NewTopic

    run_id = uuid.uuid4().hex[:8]
    n = {
        "publish": f"it/{run_id}/apu/telemetry",
        "filter": f"it/{run_id}/+/telemetry",
        "readings": f"it.{run_id}.readings",
        "rejected": f"it.{run_id}.rejected",
        "client_id": f"it-bridge-{run_id}",
    }
    admin = AdminClient({"bootstrap.servers": KAFKA})
    topics = [NewTopic(n["readings"], 3, 1), NewTopic(n["rejected"], 1, 1)]
    for f in admin.create_topics(topics).values():
        f.result(timeout=30)
    yield n
    for f in admin.delete_topics([n["readings"], n["rejected"]]).values():
        f.result(timeout=30)


class BridgeThread:
    def __init__(self, n: dict) -> None:
        self.stop, self.ready = threading.Event(), threading.Event()
        opts = Options(
            mqtt=MQTT,
            mqtt_topic=n["filter"],
            client_id=n["client_id"],
            kafka=KAFKA,
            topic=n["readings"],
            rejected_topic=n["rejected"],
            report_every=60,
        )
        self.code = None
        self._t = threading.Thread(target=self._run, args=(opts,), daemon=True)
        self._t.start()
        assert self.ready.wait(30), f"bridge never subscribed (exit code {self.code})"

    def _run(self, opts) -> None:
        self.code = run(opts, self.stop, self.ready)

    def close(self) -> int:
        self.stop.set()
        self._t.join(60)
        return self.code


def consume(topic: str, want: int, distinct_rows: bool = True, timeout: float = 60) -> list:
    """Read until ``want`` messages (or distinct source rows) have arrived."""
    import json
    import time

    from confluent_kafka import Consumer

    c = Consumer(
        {
            "bootstrap.servers": KAFKA,
            "group.id": f"it-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    c.subscribe([topic])
    out, seen, deadline = [], set(), time.monotonic() + timeout
    try:
        while time.monotonic() < deadline and len(seen if distinct_rows else out) < want:
            m = c.poll(0.5)
            if m is not None and m.error() is None:
                out.append(m)
                if distinct_rows:
                    seen.add(json.loads(m.value())["source_row"])
    finally:
        c.close()
    return out


def source_rows(messages) -> list[int]:
    import json

    return [json.loads(m.value())["source_row"] for m in messages]


def replay_sample(topic: str) -> None:
    assert replay(["--csv", str(SAMPLE), "--broker", MQTT, "--topic", topic, "--speed", "0"]) == 0


def test_every_reading_reaches_kafka_in_order_and_rejects_are_kept(names):
    import paho.mqtt.publish as publish

    bridge = BridgeThread(names)
    try:
        replay_sample(names["publish"])
        host, _, port = MQTT.rpartition(":")
        publish.single(names["publish"], b"{broken", qos=1, hostname=host, port=int(port))
        got = consume(names["readings"], ROWS)
        rejected = consume(names["rejected"], 1, distinct_rows=False)
    finally:
        assert bridge.close() == 0

    rows = source_rows(got)
    first_arrivals = list(dict.fromkeys(rows))
    assert len(first_arrivals) == ROWS
    assert first_arrivals == sorted(first_arrivals)  # one asset, one partition, one order
    assert {m.key() for m in got} == {b"metropt3-apu"}
    assert len({m.partition() for m in got}) == 1
    [bad] = rejected
    assert bad.value() == b"{broken"
    assert dict(bad.headers())["error"].startswith(b"not JSON")


def test_readings_sent_while_the_bridge_is_down_arrive_after_restart(names):
    BridgeThread(names).close()  # leaves a persistent session that Mosquitto keeps filling
    replay_sample(names["publish"])

    bridge = BridgeThread(names)
    try:
        got = consume(names["readings"], ROWS)
    finally:
        assert bridge.close() == 0
    assert len(set(source_rows(got))) == ROWS
