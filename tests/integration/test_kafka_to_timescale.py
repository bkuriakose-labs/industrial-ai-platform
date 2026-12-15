"""Kafka -> TimescaleDB on the real services. Needs ``docker compose up``."""

import json
import os
import threading
import time
import uuid
from pathlib import Path

import pytest

from ingestion.replay import read_csv
from storage.timescale.migrate import dsn
from storage.timescale.sink import Options, Sink

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("IAP_STACK") != "1", reason="set IAP_STACK=1"),
]

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
SAMPLE = (
    Path(__file__).resolve().parents[2] / "sample-data" / "metropt3-2020-04-17T22-to-04-18T02.csv"
)
ROWS = 1270


@pytest.fixture
def run():
    """A private Kafka topic, consumer group and asset id; rows removed afterwards."""
    import psycopg
    from confluent_kafka.admin import AdminClient, NewTopic

    run_id = uuid.uuid4().hex[:8]
    r = {"topic": f"it.{run_id}.readings", "group": f"it-sink-{run_id}", "asset": f"it-{run_id}"}
    admin = AdminClient({"bootstrap.servers": KAFKA})
    for f in admin.create_topics([NewTopic(r["topic"], 3, 1)]).values():
        f.result(timeout=30)
    yield r
    for f in admin.delete_topics([r["topic"]]).values():
        f.result(timeout=30)
    with psycopg.connect(dsn()) as conn:
        conn.execute("DELETE FROM telemetry.readings WHERE asset_id = %s", (r["asset"],))
        conn.execute(
            "DELETE FROM telemetry.rejected_messages WHERE kafka_topic = %s", (r["topic"],)
        )


def produce(topic: str, payloads: list[bytes], key: bytes) -> None:
    from confluent_kafka import Producer

    p = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True})
    for v in payloads:
        p.produce(topic, value=v, key=key)
    assert p.flush(30) == 0


def sample(asset: str) -> list[dict]:
    return [r.record for r in read_csv(SAMPLE, asset)]


def query(sql: str, *params):
    import psycopg

    with psycopg.connect(dsn()) as conn:
        return conn.execute(sql, params).fetchall()


def count(asset: str) -> int:
    return query("SELECT count(*) FROM telemetry.readings WHERE asset_id = %s", asset)[0][0]


def sink_until(r: dict, done, timeout: float = 60) -> Sink:
    """Run the sink until ``done()`` holds, then stop it cleanly."""
    sink = Sink(Options(kafka=KAFKA, topic=r["topic"], group_id=r["group"], report_every=60))
    stop, ready, code = threading.Event(), threading.Event(), []
    t = threading.Thread(target=lambda: code.append(sink.run(stop, ready)), daemon=True)
    t.start()
    try:
        assert ready.wait(30), f"sink never got its partitions (exit {code})"
        deadline = time.monotonic() + timeout
        while not done(sink) and time.monotonic() < deadline:
            time.sleep(0.2)
        assert done(sink), sink.stats.line()
    finally:
        stop.set()
        t.join(30)
    assert code == [0]
    return sink


def test_every_reading_is_stored_with_its_exact_values(run):
    records = sample(run["asset"])
    produce(run["topic"], [json.dumps(x).encode() for x in records], run["asset"].encode())
    sink_until(run, lambda s: s.stats.stored >= ROWS)

    assert count(run["asset"]) == ROWS
    first = records[0]
    cols = [c for c in first if c != "event_time"]
    [row] = query(
        f"SELECT to_char(event_time AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), "
        f"{', '.join(cols)} FROM telemetry.readings WHERE asset_id = %s AND source_row = %s",
        run["asset"],
        first["source_row"],
    )
    assert dict(zip(["event_time", *cols], row, strict=True)) == first  # floats round-trip exactly
    chunks = query(
        "SELECT count(*) FROM timescaledb_information.chunks "
        "WHERE hypertable_schema = 'telemetry' AND hypertable_name = 'readings'"
    )[0][0]
    assert chunks >= 1


def test_duplicates_are_stored_once_and_committed_positions_are_not_reread(run):
    payloads = [json.dumps(x).encode() for x in sample(run["asset"])]
    key = run["asset"].encode()
    produce(run["topic"], payloads + payloads[:100], key)  # a redelivery inside the stream
    first = sink_until(run, lambda s: s.stats.stored + s.stats.duplicates >= ROWS + 100)
    assert (first.stats.stored, first.stats.duplicates) == (ROWS, 100)

    produce(run["topic"], payloads, key)  # the whole sample again, after a restart
    second = sink_until(run, lambda s: s.stats.duplicates >= ROWS)
    assert (second.stats.stored, second.stats.duplicates) == (0, ROWS)  # nothing old reread
    assert count(run["asset"]) == ROWS


def test_off_contract_messages_are_kept_aside(run):
    good = json.dumps(sample(run["asset"])[0]).encode()
    produce(run["topic"], [b"{broken", good], run["asset"].encode())
    sink_until(run, lambda s: s.stats.stored + s.stats.rejected >= 2)
    [(payload, error)] = query(
        "SELECT payload, error FROM telemetry.rejected_messages WHERE kafka_topic = %s",
        run["topic"],
    )
    assert bytes(payload) == b"{broken" and error.startswith("not JSON")
    assert count(run["asset"]) == 1
