import json
from pathlib import Path

import pytest

from ingestion.bridge import AckWindow, Bridge, check, load_validator, parse
from ingestion.replay import read_csv

SAMPLE = (
    Path(__file__).resolve().parents[2] / "sample-data" / "metropt3-2020-04-17T22-to-04-18T02.csv"
)
VALIDATOR = load_validator()


def readings(n: int) -> list[bytes]:
    out = []
    for i, r in enumerate(read_csv(SAMPLE, "metropt3-apu")):
        if i == n:
            break
        out.append(json.dumps(r.record).encode())
    return out


class FakeProducer:
    """Holds produced messages until the test confirms them, in any order it likes."""

    def __init__(self, room: int = 10**9) -> None:
        self.messages: list[dict] = []
        self.room = room
        self.polls = 0

    def produce(self, topic, value, key, headers, on_delivery):
        if self.room == 0:
            raise BufferError("queue full")
        self.room -= 1
        self.messages.append(
            {
                "topic": topic,
                "value": value,
                "key": key,
                "headers": dict(headers),
                "cb": on_delivery,
            }
        )

    def poll(self, _timeout):
        self.polls += 1
        self.room += 1  # pretend Kafka caught up a little

    def deliver(self, i: int, err=None) -> None:
        self.messages[i]["cb"](err, None)


@pytest.fixture
def setup():
    producer, acks = FakeProducer(), []
    bridge = Bridge(producer, lambda mid, qos: acks.append(mid), VALIDATOR, "readings", "rejected")
    return bridge, producer, acks


def test_valid_reading_is_forwarded_unchanged_and_keyed_by_asset(setup):
    bridge, producer, acks = setup
    payload = readings(1)[0]
    bridge.on_message("metropt3/apu/telemetry", payload, mid=1, qos=1)
    [m] = producer.messages
    assert m["topic"] == "readings"
    assert m["value"] is payload  # the bytes as published, not a re-encoding
    assert m["key"] == b"metropt3-apu"
    assert m["headers"] == {"mqtt_topic": b"metropt3/apu/telemetry"}
    assert acks == []  # nothing is acknowledged before Kafka stores it
    producer.deliver(0)
    assert acks == [1]
    assert (bridge.stats.published, bridge.stats.rejected) == (1, 0)


@pytest.mark.parametrize(
    "payload, reason",
    [
        (b"{not json", "not JSON"),
        (b"\xff\xfe", "not JSON"),
        (b"[]", "(root): [] is not of type 'object'"),
    ],
)
def test_unreadable_messages_go_to_the_rejected_topic_with_a_reason(setup, payload, reason):
    bridge, producer, acks = setup
    bridge.on_message("metropt3/apu/telemetry", payload, mid=7, qos=1)
    [m] = producer.messages
    assert m["topic"] == "rejected"
    assert m["key"] is None
    assert m["value"] == payload
    assert m["headers"]["error"].decode().startswith(reason)
    producer.deliver(0)
    assert acks == [7]  # a reject is stored too, so it is acknowledged
    assert bridge.stats.rejected == 1


def test_contract_violations_name_the_field():
    record = json.loads(readings(1)[0])
    record["comp"] = 0.5
    _, error = check(json.dumps(record).encode(), VALIDATOR)
    assert error.startswith("comp: 0.5 is not one of [0, 1]")
    del record["comp"]
    record["extra"] = 1
    _, error = check(json.dumps(record).encode(), VALIDATOR)
    assert error.startswith("(root):")


def mutations(record: dict):
    """A valid reading broken in every way we can think of, one change at a time."""
    odd_values = [None, "", "1", 2, -1, 0.5, 1.0, True, False, [], {}, 10**20, float("nan")]
    for field_name in record:
        yield {k: v for k, v in record.items() if k != field_name}
        for value in odd_values:
            yield {**record, field_name: value}
    yield {**record, "extra": 1}
    for t in ("2020-04-17 22:00:00", "2020-04-17T22:00:00", "2020-04-17T22:00:00.5Z", "x"):
        yield {**record, "event_time": t}


def test_the_fast_validator_never_accepts_what_the_reference_rejects():
    contract = load_validator()
    record = json.loads(readings(1)[0])
    cases = [record, *mutations(record)]
    disagreements = []
    for case in cases:
        try:
            contract.fast(case)
            fast_ok = True
        except Exception:
            fast_ok = False
        if fast_ok != contract.full.is_valid(case):
            disagreements.append(
                (fast_ok, {k: case.get(k) for k in case if case.get(k) != record.get(k)})
            )
    assert len(cases) > 200
    assert disagreements == []


def test_acks_follow_arrival_order_even_when_kafka_confirms_out_of_order(setup):
    bridge, producer, acks = setup
    good = readings(2)
    bridge.on_message("t", good[0], mid=1, qos=1)  # -> readings
    bridge.on_message("t", b"bad", mid=2, qos=1)  # -> rejected
    bridge.on_message("t", good[1], mid=3, qos=1)  # -> readings
    producer.deliver(1)
    assert acks == []  # mid 2 is stored, but mid 1 is not yet
    producer.deliver(2)
    assert acks == []
    producer.deliver(0)
    assert acks == [1, 2, 3]
    assert bridge.waiting == 0


def test_a_failed_write_is_never_acknowledged_and_stops_the_bridge(setup):
    bridge, producer, acks = setup
    first, second = readings(2)
    bridge.on_message("t", first, mid=1, qos=1)
    bridge.on_message("t", second, mid=2, qos=1)
    producer.deliver(0, err="broker down")
    producer.deliver(1)
    assert acks == []  # mid 2 waits behind mid 1, which will be redelivered
    assert "broker down" in bridge.failure
    bridge.on_message("t", first, mid=3, qos=1)
    assert len(producer.messages) == 2  # nothing more is taken on after a failure


def test_messages_arriving_during_shutdown_are_left_for_redelivery(setup):
    bridge, producer, _ = setup
    bridge.closing = True
    bridge.on_message("t", readings(1)[0], mid=1, qos=1)
    assert producer.messages == [] and bridge.stats.received == 0


def test_a_full_kafka_queue_waits_instead_of_dropping():
    producer, acks = FakeProducer(room=0), []
    bridge = Bridge(producer, lambda mid, qos: acks.append(mid), VALIDATOR)
    bridge.on_message("t", readings(1)[0], mid=1, qos=1)
    assert producer.polls == 1 and len(producer.messages) == 1


def test_qos0_messages_need_no_acknowledgement():
    sent = []
    window = AckWindow(lambda mid, qos: sent.append(mid))
    window.confirmed(window.received(0, 0))
    window.confirmed(window.received(5, 1))
    assert sent == [5]


def test_cli_defaults_match_the_replay_tool():
    o = parse([])
    assert o.mqtt_topic == "metropt3/+/telemetry"
    assert (o.topic, o.rejected_topic) == ("telemetry.readings.v1", "telemetry.rejected.v1")
