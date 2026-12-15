# 0005: Readings stored in TimescaleDB, exactly once, by a batch sink

Date: 2026-12-16. Status: accepted.

## Context

Anomaly detection and the investigation agent need fast queries over time windows of recent
readings ("the last six hours of motor current"). Kafka delivers each reading at least once
([ADR 0004](0004-mqtt-to-kafka-bridge.md)), so storage must turn repeats into no-ops.

## Decision

- **One hypertable, `telemetry.readings`,** with one column per signal (not one row per signal),
  partitioned into 7-day chunks by `event_time`. All 15 signals are read together, and wide rows
  keep every reading in one place. Digital signals are `smallint` with a check for 0 or 1.
- **Key `(asset_id, event_time, source_row)`.** The source row identifies a reading; Timescale
  requires the time column in every unique key.
- **Exactly once by idempotent writes.** The sink (`storage/timescale/sink.py`) takes up to
  5,000 messages, copies them into a temporary table and inserts them with
  `ON CONFLICT DO NOTHING`, in one transaction. Only after the commit does it move its Kafka
  position. A crash in between replays the batch, and the key discards it.
- **Lineage.** Each row records the Kafka partition and offset it came from, and when it was
  stored.
- **Off-contract messages** on the readings topic, which only a producer other than the bridge
  could write, go to `telemetry.rejected_messages` in the same transaction, with the reason.
- **Fail fast,** as the bridge does: a database or Kafka error stops the sink without moving its
  position. After a crash, Kafka hands its partitions on after 10 s, not the default 45 s.
- **Migrations** are numbered SQL files applied in order by `storage/timescale/migrate.py`,
  recorded with a checksum so an edited file is refused. The sink applies them at start.

## Consequences

- Measured on a laptop: the full dataset, 1,516,948 readings, fills 31 chunks and 374 MB
  uncompressed. The sink kept pace with the bridge (about 1,850 a second) in batches that were
  mostly far below 5,000, so it has headroom. Killed mid-run and restarted, it stored the
  remaining readings and none twice.

- No compression yet: with event times from 2020, every chunk would count as old at once.
  Compression and retention will be set when there are query benchmarks to judge them by.
- One sink process per consumer group for now; a second would share the partitions, but has
  not been tested.
