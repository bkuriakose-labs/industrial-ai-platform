"""Store telemetry readings from Kafka in the Iceberg history table.

Iceberg wants large files, so readings are gathered and committed together: every 100,000
readings or every 5 minutes, whichever comes first. TimescaleDB is the fresh copy; this one is
the complete, cheap one.

Exactly once, like the TimescaleDB sink: Iceberg has no unique keys, so before each commit the
sink looks up which readings of the batch the table already holds and drops them. Iceberg's
per-file statistics on source_row mean only the files covering the batch's rows are read.
Only after the commit does the Kafka position move; a crash in between replays the batch and the
lookup discards it.

    python -m storage.iceberg.sink                 # Kafka, Postgres and RustFS from docker compose
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.compute as pc

from ingestion.bridge import READINGS_TOPIC, check, load_validator
from storage.iceberg.table import NAMESPACE, TABLE, arrow_schema, catalog, load_or_create
from storage.timescale.sink import FROM_MESSAGE

log = logging.getLogger("iceberg-sink")

GROUP_ID = "iceberg-sink"


@dataclass
class Batch:
    table: pa.Table
    rejects: list[tuple[int, int, str]]  # partition, offset, reason


def to_arrow(messages, contract, ingested_at: datetime) -> Batch:
    """Kafka messages to an Arrow table in the Iceberg schema; off-contract ones are set aside
    (the TimescaleDB sink keeps them, so here they are only counted)."""
    columns: dict[str, list] = {name: [] for name in arrow_schema().names}
    rejects = []
    for m in messages:
        record, error = check(m.value(), contract)
        if error is not None:
            rejects.append((m.partition(), m.offset(), error))
            continue
        for name in FROM_MESSAGE:
            columns[name].append(record[name])
        columns["kafka_partition"].append(m.partition())
        columns["kafka_offset"].append(m.offset())
    columns["event_time"] = [
        datetime.strptime(t, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
        for t in columns["event_time"]
    ]
    columns["ingested_at"] = [ingested_at] * len(columns["asset_id"])
    return Batch(pa.Table.from_pydict(columns, schema=arrow_schema()), rejects)


def first_occurrences(t: pa.Table) -> pa.Table:
    """Keep the first copy of each (asset_id, source_row) within the batch."""
    seen, keep = set(), []
    for key in zip(t["asset_id"].to_pylist(), t["source_row"].to_pylist(), strict=True):
        keep.append(key not in seen)
        seen.add(key)
    return t.filter(pa.array(keep))


def not_yet_stored(table, t: pa.Table) -> pa.Table:
    """Drop readings the Iceberg table already holds."""
    from pyiceberg.expressions import And, EqualTo, GreaterThanOrEqual, LessThanOrEqual

    if table.current_snapshot() is None or t.num_rows == 0:
        return t
    keep = pa.array([True] * t.num_rows)
    for asset in pc.unique(t["asset_id"]).to_pylist():
        mine = pc.equal(t["asset_id"], asset)
        rows = pc.filter(t["source_row"], mine)
        lo, hi = pc.min(rows).as_py(), pc.max(rows).as_py()
        stored = table.scan(
            row_filter=And(
                EqualTo("asset_id", asset),
                GreaterThanOrEqual("source_row", lo),
                LessThanOrEqual("source_row", hi),
            ),
            selected_fields=("source_row",),
        ).to_arrow()["source_row"]
        if len(stored):
            already = pc.and_(mine, pc.is_in(t["source_row"], value_set=stored))
            keep = pc.and_(keep, pc.invert(already))
    return t.filter(keep)


@dataclass
class Stats:
    stored: int = 0
    duplicates: int = 0
    rejected: int = 0
    commits: int = 0
    started: float = field(default_factory=time.monotonic)

    def line(self) -> str:
        seconds = time.monotonic() - self.started
        rate = (self.stored + self.duplicates) / seconds if seconds else 0.0
        return (
            f"stored {self.stored}, duplicates skipped {self.duplicates}, "
            f"rejected {self.rejected}, commits {self.commits}; {seconds:.0f} s, {rate:.3g}/s"
        )


@dataclass
class Options:
    kafka: str = "127.0.0.1:9092"
    topic: str = READINGS_TOPIC
    group_id: str = GROUP_ID
    namespace: str = NAMESPACE
    table: str = TABLE
    max_rows: int = 100_000
    max_wait: float = 300.0  # seconds a reading may wait for its commit
    report_every: float = 30.0


class Sink:
    def __init__(self, o: Options) -> None:
        self.o = o
        self.stats = Stats()

    def write(self, table, messages) -> None:
        batch = to_arrow(messages, self.contract, datetime.now(UTC))
        unique = first_occurrences(batch.table)
        new = not_yet_stored(table, unique)
        if new.num_rows:
            new = new.sort_by([("asset_id", "ascending"), ("event_time", "ascending")])
            table.append(new)
            self.stats.commits += 1
        self.stats.stored += new.num_rows
        self.stats.duplicates += batch.table.num_rows - new.num_rows
        self.stats.rejected += len(batch.rejects)
        for p, off, reason in batch.rejects:
            log.warning("skipped off-contract message %s/%s: %s", p, off, reason)

    def run(self, stop: threading.Event, ready: threading.Event | None = None) -> int:
        """Store readings until ``stop`` is set (0) or Kafka or Iceberg fails (1)."""
        from confluent_kafka import Consumer, KafkaException

        o = self.o
        self.contract = load_validator()
        table = load_or_create(catalog(), o.namespace, o.table)
        consumer = Consumer(
            {
                "bootstrap.servers": o.kafka,
                "group.id": o.group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,  # the position moves only after the Iceberg commit
                "session.timeout.ms": 10_000,
                "heartbeat.interval.ms": 3_000,
                "max.poll.interval.ms": int(max(o.max_wait * 2, 300) * 1000),
            }
        )

        def assigned(_consumer, partitions) -> None:
            log.info("reading partitions %s", sorted(p.partition for p in partitions))
            if ready is not None:
                ready.set()

        consumer.subscribe([o.topic], on_assign=assigned)
        log.info("storing kafka:%s in iceberg %s.%s", o.topic, o.namespace, o.table)
        pending: list = []
        oldest = 0.0
        next_report = time.monotonic() + o.report_every

        def flush() -> None:
            nonlocal pending
            if pending:
                self.write(table, pending)
                consumer.commit(asynchronous=False)
                pending = []

        try:
            while not stop.is_set():
                room = min(5000, o.max_rows - len(pending))  # a commit never exceeds max_rows
                messages = consumer.consume(num_messages=room, timeout=0.5)
                for m in messages:
                    if m.error():
                        raise KafkaException(m.error())
                if messages and not pending:
                    oldest = time.monotonic()
                pending.extend(messages)
                if len(pending) >= o.max_rows or (
                    pending and time.monotonic() - oldest >= o.max_wait
                ):
                    flush()
                if time.monotonic() >= next_report:
                    log.info(self.stats.line())
                    next_report += o.report_every
            flush()  # a clean stop leaves nothing behind
        except Exception as e:  # Kafka, S3 or catalog: stop without moving the position
            log.error("stopping, uncommitted readings will be read again: %r", e)
            return 1
        finally:
            consumer.close()
            log.info(self.stats.line())
        return 0


def parse(argv: list[str] | None) -> Options:
    d = Options()
    p = argparse.ArgumentParser(prog="python -m storage.iceberg.sink")
    p.add_argument("--kafka", default=d.kafka, help="bootstrap servers")
    p.add_argument("--topic", default=d.topic)
    p.add_argument("--group-id", default=d.group_id, help="consumer group (its position)")
    p.add_argument("--namespace", default=d.namespace)
    p.add_argument("--table", default=d.table)
    p.add_argument("--max-rows", type=int, default=d.max_rows, help="readings per commit")
    p.add_argument("--max-wait", type=float, default=d.max_wait, help="seconds per commit")
    p.add_argument("--report-every", type=float, default=d.report_every, help="seconds")
    return Options(**vars(p.parse_args(argv)))


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = threading.Event()
    for name in ("SIGINT", "SIGTERM"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), lambda *_: stop.set())
    return Sink(parse(argv)).run(stop)


if __name__ == "__main__":
    sys.exit(main())
