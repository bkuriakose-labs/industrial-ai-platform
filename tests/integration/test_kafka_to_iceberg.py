"""Kafka -> Iceberg (SQL catalog in Postgres, files in RustFS). Needs ``docker compose up``."""

import json
import os
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest

from ingestion.replay import read_csv
from storage.iceberg.sink import Options, Sink
from storage.iceberg.table import catalog

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("IAP_STACK") != "1", reason="set IAP_STACK=1"),
]

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
SAMPLE = (
    Path(__file__).resolve().parents[2] / "sample-data" / "metropt3-2020-04-17T22-to-04-18T02.csv"
)
ROWS = 1270
NAMESPACE = "it"


@pytest.fixture
def run():
    """A private Kafka topic, consumer group, asset id and Iceberg table; all removed after."""
    from confluent_kafka.admin import AdminClient, NewTopic

    run_id = uuid.uuid4().hex[:8]
    r = {
        "topic": f"it.{run_id}.readings",
        "group": f"it-iceberg-{run_id}",
        "asset": f"it-{run_id}",
        "table": f"readings_{run_id}",
    }
    admin = AdminClient({"bootstrap.servers": KAFKA})
    for f in admin.create_topics([NewTopic(r["topic"], 3, 1)]).values():
        f.result(timeout=30)
    yield r
    for f in admin.delete_topics([r["topic"]]).values():
        f.result(timeout=30)
    cat = catalog()
    if cat.table_exists((NAMESPACE, r["table"])):
        cat.purge_table((NAMESPACE, r["table"]))


def produce(topic: str, payloads: list[bytes], key: bytes) -> None:
    from confluent_kafka import Producer

    p = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True})
    for v in payloads:
        p.produce(topic, value=v, key=key)
    assert p.flush(30) == 0


def sample(asset: str) -> list[dict]:
    return [r.record for r in read_csv(SAMPLE, asset)]


def sink_until(r: dict, done, max_rows: int = 500, max_wait: float = 2.0, timeout=90) -> Sink:
    o = Options(
        kafka=KAFKA,
        topic=r["topic"],
        group_id=r["group"],
        namespace=NAMESPACE,
        table=r["table"],
        max_rows=max_rows,
        max_wait=max_wait,
        report_every=60,
    )
    sink = Sink(o)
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
        t.join(60)
    assert code == [0]
    return sink


def stored(r: dict):
    return catalog().load_table((NAMESPACE, r["table"])).scan().to_arrow()


def test_every_reading_is_stored_with_its_exact_values_in_month_partitions(run):
    records = sample(run["asset"])
    produce(run["topic"], [json.dumps(x).encode() for x in records], run["asset"].encode())
    sink = sink_until(run, lambda s: s.stats.stored >= ROWS)

    t = stored(run)
    assert t.num_rows == ROWS
    assert sink.stats.commits >= 3  # batches of 500
    rows = {row["source_row"]: row for row in t.to_pylist()}
    got = rows[records[0]["source_row"]]
    expected = {**records[0], "event_time": datetime(2020, 4, 17, 22, tzinfo=UTC)}
    assert {k: got[k] for k in expected} == expected
    files = [
        f.file.file_path
        for f in catalog().load_table((NAMESPACE, run["table"])).scan().plan_files()
    ]
    assert all(f"asset_id={run['asset']}/month=2020-04/" in p for p in files)


def test_duplicates_are_stored_once_across_batches_and_restarts(run):
    payloads = [json.dumps(x).encode() for x in sample(run["asset"])]
    key = run["asset"].encode()
    produce(run["topic"], payloads + payloads[:700], key)  # repeats land in later batches
    first = sink_until(run, lambda s: s.stats.stored + s.stats.duplicates >= ROWS + 700)
    assert (first.stats.stored, first.stats.duplicates) == (ROWS, 700)

    produce(run["topic"], payloads, key)  # everything again, after a restart
    second = sink_until(run, lambda s: s.stats.duplicates >= ROWS)
    assert (second.stats.stored, second.stats.duplicates) == (0, ROWS)  # nothing old reread
    assert stored(run).num_rows == ROWS


def test_a_clean_stop_commits_what_is_still_waiting(run):
    payloads = [json.dumps(x).encode() for x in sample(run["asset"])[:50]]
    produce(run["topic"], payloads, run["asset"].encode())
    # Neither limit is reached in 5 s, so only the stop can commit these.
    until = time.monotonic() + 5
    sink = sink_until(run, lambda s: time.monotonic() > until, max_rows=10_000, max_wait=600)
    assert sink.stats.commits == 1
    assert stored(run).num_rows == 50
