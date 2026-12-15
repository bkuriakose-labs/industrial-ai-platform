"""Replay MetroPT-3 readings onto MQTT, as the compressor's onboard device would send them.

python -m ingestion.replay --speed 360          # one hour of data every 10 seconds
python -m ingestion.replay --speed 0 --limit 1000 --sink stdout

Each CSV row becomes one message that follows ``schemas/telemetry.v1.schema.json``. Readings are
sent in time order, paced by ``--speed`` (1 = real time, 0 = as fast as possible). The source
has gaps of up to 48 hours; by default they are replayed as silence, like a device that was
switched off, and ``--max-gap`` shortens them.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

SCHEMA_VERSION = 1
DEFAULT_CSV = Path("data/raw/MetroPT3(AirCompressor).csv")
DEFAULT_ASSET = "metropt3-apu"
DEFAULT_TOPIC = "metropt3/apu/telemetry"

# source column -> field name in the message
ANALOG = {
    "TP2": "tp2",
    "TP3": "tp3",
    "H1": "h1",
    "DV_pressure": "dv_pressure",
    "Reservoirs": "reservoirs",
    "Oil_temperature": "oil_temperature",
    "Motor_current": "motor_current",
}
DIGITAL = {
    "COMP": "comp",
    "DV_eletric": "dv_electric",  # misspelt in the source
    "Towers": "towers",
    "MPG": "mpg",
    "LPS": "lps",
    "Pressure_switch": "pressure_switch",
    "Oil_level": "oil_level",
    "Caudal_impulses": "caudal_impulses",
}


class SourceError(ValueError):
    """The source file breaks an assumption the replay relies on."""


@dataclass(frozen=True, slots=True)
class Reading:
    event_time: datetime
    record: dict


def _digital(value: str, column: str, row: str) -> int:
    number = float(value)
    if number not in (0.0, 1.0):
        raise SourceError(f"row {row}: {column} is {value}, expected 0 or 1")
    return int(number)


def read_csv(path: Path, asset_id: str = DEFAULT_ASSET) -> Iterator[Reading]:
    """Readings in file order, which must also be time order."""
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        missing = {"", "timestamp", *ANALOG, *DIGITAL} - set(reader.fieldnames or ())
        if missing:
            raise SourceError(f"{path} is missing columns: {sorted(missing)}")
        previous: datetime | None = None
        for row in reader:
            index = row[""]
            event_time = datetime.fromisoformat(row["timestamp"]).replace(tzinfo=UTC)
            if previous is not None and event_time < previous:
                raise SourceError(f"row {index}: time goes backwards ({event_time} < {previous})")
            previous = event_time
            record = {
                "schema_version": SCHEMA_VERSION,
                "asset_id": asset_id,
                "event_time": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "source_row": int(index),
            }
            record.update({name: float(row[col]) for col, name in ANALOG.items()})
            record.update({name: _digital(row[col], col, index) for col, name in DIGITAL.items()})
            yield Reading(event_time, record)


def between(
    readings: Iterable[Reading], start: datetime | None = None, end: datetime | None = None
) -> Iterator[Reading]:
    """Readings with start <= event_time < end. Stops at end, since the source is ordered."""
    for r in readings:
        if start is not None and r.event_time < start:
            continue
        if end is not None and r.event_time >= end:
            return
        yield r


class Sink(Protocol):
    def publish(self, record: dict) -> None: ...
    def close(self) -> None: ...


@dataclass
class Stats:
    published: int = 0
    shortened_gaps: int = 0
    first_event: datetime | None = None
    last_event: datetime | None = None
    wall_seconds: float = 0.0

    def summary(self) -> str:
        span = f"{self.first_event:%Y-%m-%d %H:%M:%S} to {self.last_event:%Y-%m-%d %H:%M:%S}"
        rate = self.published / self.wall_seconds if self.wall_seconds else 0.0
        return (
            f"published {self.published} readings ({span if self.published else 'none'}); "
            f"shortened {self.shortened_gaps} gaps; {self.wall_seconds:.1f} s, {rate:.3g}/s"
        )


def replay(
    readings: Iterable[Reading],
    sink: Sink,
    speed: float = 1.0,
    max_gap: float | None = None,
    limit: int | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> Stats:
    """Publish readings so data time passes ``speed`` times faster than wall time.

    ``max_gap`` (seconds of data time) caps how long any silence between two readings lasts.
    """
    if speed < 0:
        raise ValueError("speed must be 0 (no pacing) or positive")
    stats = Stats()
    started = clock()
    data_elapsed = 0.0
    for r in readings:
        if limit is not None and stats.published >= limit:
            break
        if stats.last_event is not None:
            step = (r.event_time - stats.last_event).total_seconds()
            if max_gap is not None and step > max_gap:
                step = max_gap
                stats.shortened_gaps += 1
            data_elapsed += step
        if speed > 0:
            wait = started + data_elapsed / speed - clock()
            if wait > 0:
                sleep(wait)
        sink.publish(r.record)
        stats.published += 1
        stats.first_event = stats.first_event or r.event_time
        stats.last_event = r.event_time
    stats.wall_seconds = clock() - started
    return stats


class StdoutSink:
    def __init__(self, out=None) -> None:
        self._out = out or sys.stdout  # looked up now, so redirection and capture work

    def publish(self, record: dict) -> None:
        self._out.write(json.dumps(record, separators=(",", ":")) + "\n")

    def close(self) -> None:
        self._out.flush()


class MqttSink:
    """Publishes with QoS 1 (at least once), as plants usually do: a reading may arrive twice,
    never silently not at all. ``close`` waits until the broker has acknowledged everything.

    At most ``max_pending`` readings wait for an acknowledgement; past that, ``publish`` blocks.
    Without that limit a fast replay queues more than 65,535 messages, MQTT's 16-bit message
    ids wrap around and paho refuses the colliding id (MQTT_ERR_QUEUE_SIZE)."""

    def __init__(
        self,
        host: str,
        port: int,
        topic: str,
        client_id: str = "metropt3-replay",
        qos: int = 1,
        max_pending: int = 1000,
    ) -> None:
        import paho.mqtt.client as mqtt

        self._topic, self._qos, self._ok = topic, qos, mqtt.MQTT_ERR_SUCCESS
        self._max_pending = max_pending
        self._client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
        self._client.max_inflight_messages_set(200)
        self._client.connect(host, port)
        self._client.loop_start()
        self._pending: deque = deque()

    def publish(self, record: dict) -> None:
        info = self._client.publish(
            self._topic, json.dumps(record, separators=(",", ":")), qos=self._qos
        )
        if info.rc != self._ok:
            raise ConnectionError(f"MQTT publish failed with code {info.rc}")
        self._pending.append(info)
        while self._pending and self._pending[0].is_published():
            self._pending.popleft()
        while len(self._pending) > self._max_pending:
            self._acknowledged(self._pending.popleft())

    @staticmethod
    def _acknowledged(info) -> None:
        info.wait_for_publish(timeout=30)
        if not info.is_published():
            raise TimeoutError("broker did not acknowledge a reading within 30 s")

    def close(self) -> None:
        try:
            for info in self._pending:
                self._acknowledged(info)
        finally:
            self._client.loop_stop()
            self._client.disconnect()


@dataclass
class Options:
    csv: Path = DEFAULT_CSV
    sink: str = "mqtt"
    broker: str = "127.0.0.1:1883"
    topic: str = DEFAULT_TOPIC
    asset_id: str = DEFAULT_ASSET
    speed: float = 1.0
    max_gap: float | None = None
    start: datetime | None = None
    end: datetime | None = None
    limit: int | None = None


def _utc(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def parse_args(argv: list[str] | None) -> Options:
    p = argparse.ArgumentParser(description="Replay MetroPT-3 readings onto MQTT.")
    p.add_argument("--csv", type=Path, default=DEFAULT_CSV)
    p.add_argument("--sink", choices=("mqtt", "stdout"), default="mqtt")
    p.add_argument("--broker", default="127.0.0.1:1883", help="host:port")
    p.add_argument("--topic", default=DEFAULT_TOPIC)
    p.add_argument("--asset-id", default=DEFAULT_ASSET)
    p.add_argument("--speed", type=float, default=1.0, help="1 = real time, 0 = no pacing")
    p.add_argument("--max-gap", type=float, help="longest silence to replay, data seconds")
    p.add_argument("--start", type=_utc, help="first data time, e.g. 2020-04-17T22:00")
    p.add_argument("--end", type=_utc, help="stop before this data time")
    p.add_argument("--limit", type=int, help="stop after this many readings")
    a = p.parse_args(argv)
    return Options(
        a.csv, a.sink, a.broker, a.topic, a.asset_id, a.speed, a.max_gap, a.start, a.end, a.limit
    )


def main(argv: list[str] | None = None) -> int:
    o = parse_args(argv)
    if o.sink == "mqtt":
        host, _, port = o.broker.rpartition(":")
        sink: Sink = MqttSink(host, int(port), o.topic)
    else:
        sink = StdoutSink()
    print(
        f"replaying {o.csv} as {o.asset_id} to {o.sink}:{o.topic} at speed {o.speed}",
        file=sys.stderr,
    )
    try:
        readings = between(read_csv(o.csv, o.asset_id), o.start, o.end)
        stats = replay(readings, sink, o.speed, o.max_gap, o.limit)
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        return 130
    finally:
        sink.close()
    print(stats.summary(), file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
