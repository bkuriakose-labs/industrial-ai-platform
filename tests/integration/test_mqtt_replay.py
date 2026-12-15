"""Replay real sample data through a real Mosquitto broker. Needs ``docker compose up``."""

import json
import os
import threading
import uuid
from pathlib import Path

import pytest

from ingestion.replay import MqttSink, main

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("IAP_STACK") != "1", reason="set IAP_STACK=1"),
]

BROKER = os.environ.get("MQTT_BROKER", "127.0.0.1:1883")
SAMPLE = (
    Path(__file__).resolve().parents[2] / "sample-data" / "metropt3-2020-04-17T22-to-04-18T02.csv"
)


def test_every_reading_reaches_a_subscriber_in_order():
    import paho.mqtt.client as mqtt

    host, _, port = BROKER.rpartition(":")
    # A private topic, so other publishers on the broker can't interfere.
    topic = f"it/{uuid.uuid4().hex[:8]}/telemetry"
    received: list[dict] = []
    subscribed, done = threading.Event(), threading.Event()

    sub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"it-sub-{uuid.uuid4().hex[:6]}")
    sub.on_connect = lambda c, *_: c.subscribe(topic, qos=1)
    sub.on_subscribe = lambda *_: subscribed.set()

    seen: set[int] = set()

    def on_message(_c, _u, msg):
        record = json.loads(msg.payload)
        received.append(record)
        seen.add(record["source_row"])
        if len(seen) == 1270:
            done.set()

    sub.on_message = on_message
    sub.connect(host, int(port))
    sub.loop_start()
    try:
        assert subscribed.wait(10), "subscriber never subscribed"
        code = main(["--csv", str(SAMPLE), "--broker", BROKER, "--topic", topic, "--speed", "0"])
        assert code == 0
        assert done.wait(30), f"only {len(seen)} of 1270 distinct readings arrived"
    finally:
        sub.loop_stop()
        sub.disconnect()

    # QoS 1 may deliver a reading twice; first arrivals must still be complete and in order.
    first_arrivals = list(dict.fromkeys(r["source_row"] for r in received))
    assert len(first_arrivals) == 1270
    assert first_arrivals == sorted(first_arrivals)


def test_publishing_past_the_16_bit_message_id_wraps():
    # Regression: with no backpressure a fast replay queued >65,535 messages, ids collided
    # and paho refused to publish (MQTT_ERR_QUEUE_SIZE) about 70k readings in.
    host, _, port = BROKER.rpartition(":")
    sink = MqttSink(host, int(port), f"it/{uuid.uuid4().hex[:8]}/wrap", client_id="it-wrap")
    for i in range(70_000):
        sink.publish({"source_row": i})
    sink.close()
