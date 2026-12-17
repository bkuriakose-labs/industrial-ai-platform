# 0007: Full history in Iceberg, written by PyIceberg, exactly once

Date: 2026-12-17. Status: accepted.

## Context

TimescaleDB holds recent readings for fast queries ([ADR 0005](0005-timescaledb-sink.md)).
Model training, backfills and evaluation need the full history in an open format that any
engine can read, at storage prices. The stack must fit an 8 GB laptop and use no Spark
([ADR 0003](0003-local-first-stack.md)).

## Decision

- **Apache Iceberg table `telemetry.readings`** with the same columns as TimescaleDB, as Parquet
  files compressed with zstd. Partitioned by asset and month of `event_time`, so a query for one
  machine over a time window reads only its months. Files are sorted by `event_time`.
- **Written by a Python sink with PyIceberg** (`storage/iceberg/sink.py`), not Spark or a
  Kafka Connect worker: the same Kafka consumer pattern as the TimescaleDB sink, and no JVM.
- **Catalog: PyIceberg's SQL catalog in the existing Postgres.** No extra catalog service to run.
  The cost: engines that only speak the Iceberg REST catalog cannot find the table by name; they
  can still read it from its metadata file. A REST catalog can replace this one later without
  rewriting data.
- **Storage: S3-compatible object storage** (RustFS locally, since MinIO images are no longer
  published). The same code writes to AWS S3 by changing environment variables.
- **Large, infrequent commits:** every 100,000 readings or 5 minutes, whichever comes first, and
  never more than 100,000. Every commit is a snapshot and a new file per partition it touches, so
  committing per message would bury the table in tiny files. TimescaleDB stays the fresh copy.
- **Exactly once without unique keys.** Iceberg cannot reject a duplicate row, so before each
  commit the sink drops repeats within the batch, then scans the table for the batch's
  `source_row` range per asset and drops what is already stored. Per-file `source_row`
  statistics limit that scan to the few files that could hold those rows. Only after the commit
  does the Kafka position move; a crash in between replays the batch, and the scan discards it.
- **Off-contract messages** are counted and skipped here; the TimescaleDB sink keeps them.

## Consequences

- Measured on a laptop: everything in Kafka, 1,723,204 readings, stored in 141 s (about 12,200
  a second) in 18 commits. The 1,516,948 readings of the full dataset match TimescaleDB exactly,
  in 23 files and 32 MB: around a tenth of their size in TimescaleDB. Reading two columns of
  every row takes 0.7 s; one day of one machine, all columns, 0.22 s.
- At the live rate (one reading every 10 s per machine) the 5-minute limit writes small files,
  about 30 readings each. They will need compaction, which PyIceberg cannot do yet; until then,
  history should be loaded in bulk, as here.
- A batch waits in memory until its commit: at most 100,000 readings, about 100 MB.
- The duplicate scan reads more as tables grow only if a batch's rows spread over many files;
  readings arrive in order, so in practice it touches the newest file or two.
