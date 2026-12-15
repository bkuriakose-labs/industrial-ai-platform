"""Store telemetry readings from Kafka in TimescaleDB.

Each batch is written in one database transaction, and only then is the Kafka position committed.
A crash in between means the batch is read again; the table's key turns those repeats, and any
duplicate the bridge let through, into no-ops. Every reading is stored exactly once.

    python -m storage.timescale.sink               # Kafka and TimescaleDB from docker compose
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
import time
from dataclasses import dataclass, field

from ingestion.bridge import READINGS_TOPIC, check, load_validator
from storage.timescale.migrate import dsn, migrate

log = logging.getLogger("sink")

SIGNALS = (
    "tp2", "tp3", "h1", "dv_pressure", "reservoirs", "oil_temperature", "motor_current",
    "comp", "dv_electric", "towers", "mpg", "lps", "pressure_switch", "oil_level",
    "caudal_impulses",
)  # fmt: skip
FROM_MESSAGE = ("asset_id", "event_time", "source_row", "schema_version", *SIGNALS)
COLUMNS = (*FROM_MESSAGE, "kafka_partition", "kafka_offset")
GROUP_ID = "timescale-sink"


@dataclass
class Batch:
    rows: list[tuple] = field(default_factory=list)
    rejects: list[tuple] = field(default_factory=list)


def to_batch(messages, validator) -> Batch:
    """Turn Kafka messages into table rows; anything off-contract becomes a reject."""
    batch = Batch()
    for m in messages:
        record, error = check(m.value(), validator)
        if error is None:
            batch.rows.append(tuple(record[c] for c in FROM_MESSAGE) + (m.partition(), m.offset()))
        else:
            batch.rejects.append((m.topic(), m.partition(), m.offset(), m.value(), error))
    return batch


@dataclass
class Stats:
    stored: int = 0
    duplicates: int = 0
    rejected: int = 0
    batches: int = 0
    started: float = field(default_factory=time.monotonic)

    def line(self) -> str:
        seconds = time.monotonic() - self.started
        rate = (self.stored + self.duplicates) / seconds if seconds else 0.0
        return (
            f"stored {self.stored}, duplicates skipped {self.duplicates}, "
            f"rejected {self.rejected}, batches {self.batches}; {seconds:.0f} s, {rate:.3g}/s"
        )


class Writer:
    """Writes a batch in one transaction: COPY into a temporary table, then insert what is new."""

    def __init__(self, conn) -> None:
        self._conn = conn
        conn.execute(
            "CREATE TEMPORARY TABLE staging (LIKE telemetry.readings INCLUDING DEFAULTS) "
            "ON COMMIT DELETE ROWS"
        )
        conn.commit()
        cols = ", ".join(COLUMNS)
        self._copy = f"COPY staging ({cols}) FROM STDIN"
        self._insert = (
            f"INSERT INTO telemetry.readings ({cols}) SELECT {cols} FROM staging "
            "ON CONFLICT DO NOTHING"
        )

    def write(self, batch: Batch) -> int:
        """Return how many rows were new."""
        with self._conn.transaction():
            cur = self._conn.cursor()
            inserted = 0
            if batch.rows:
                with cur.copy(self._copy) as copy:
                    for row in batch.rows:
                        copy.write_row(row)
                cur.execute(self._insert)
                inserted = cur.rowcount
            if batch.rejects:
                cur.executemany(
                    "INSERT INTO telemetry.rejected_messages "
                    "(kafka_topic, kafka_partition, kafka_offset, payload, error) "
                    "VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                    batch.rejects,
                )
        return inserted


@dataclass
class Options:
    kafka: str = "127.0.0.1:9092"
    topic: str = READINGS_TOPIC
    group_id: str = GROUP_ID
    dsn: str = field(default_factory=dsn)
    batch_size: int = 5000
    report_every: float = 10.0


class Sink:
    def __init__(self, o: Options) -> None:
        self.o = o
        self.stats = Stats()

    def run(self, stop: threading.Event, ready: threading.Event | None = None) -> int:
        """Store readings until ``stop`` is set (0) or Kafka or the database fails (1)."""
        import psycopg
        from confluent_kafka import Consumer, KafkaException

        o = self.o
        migrate(o.dsn)
        validator = load_validator()
        consumer = Consumer(
            {
                "bootstrap.servers": o.kafka,
                "group.id": o.group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,  # the position moves only after the database commit
                "enable.auto.offset.store": True,
                # After a crash, Kafka hands the partitions on once this passes (default 45 s).
                "session.timeout.ms": 10_000,
                "heartbeat.interval.ms": 3_000,
            }
        )

        def assigned(_consumer, partitions) -> None:
            log.info("reading partitions %s", sorted(p.partition for p in partitions))
            if ready is not None:
                ready.set()

        consumer.subscribe([o.topic], on_assign=assigned)
        log.info("storing kafka:%s in TimescaleDB as group %s", o.topic, o.group_id)
        next_report = time.monotonic() + o.report_every
        try:
            with psycopg.connect(o.dsn) as conn:
                writer = Writer(conn)
                while not stop.is_set():
                    messages = consumer.consume(num_messages=o.batch_size, timeout=0.5)
                    for m in messages:
                        if m.error():
                            raise KafkaException(m.error())
                    if messages:
                        batch = to_batch(messages, validator)
                        inserted = writer.write(batch)
                        consumer.commit(asynchronous=False)
                        self.stats.stored += inserted
                        self.stats.duplicates += len(batch.rows) - inserted
                        self.stats.rejected += len(batch.rejects)
                        self.stats.batches += 1
                        for r in batch.rejects:
                            log.warning("rejected offset %s/%s: %s", r[1], r[2], r[4])
                    if time.monotonic() >= next_report:
                        log.info(self.stats.line())
                        next_report += o.report_every
        except (KafkaException, psycopg.Error) as e:
            log.error("stopping, uncommitted readings will be read again: %s", e)
            return 1
        finally:
            consumer.close()
            log.info(self.stats.line())
        return 0


def parse(argv: list[str] | None) -> Options:
    d = Options()
    p = argparse.ArgumentParser(prog="python -m storage.timescale.sink")
    p.add_argument("--kafka", default=d.kafka, help="bootstrap servers")
    p.add_argument("--topic", default=d.topic)
    p.add_argument("--group-id", default=d.group_id, help="consumer group (its position)")
    p.add_argument("--dsn", default=d.dsn, help="PostgreSQL URL (or set TIMESCALE_DSN)")
    p.add_argument("--batch-size", type=int, default=d.batch_size)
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
