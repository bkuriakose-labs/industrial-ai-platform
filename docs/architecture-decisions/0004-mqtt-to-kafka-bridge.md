# 0004: A small MQTT to Kafka bridge with at-least-once delivery

Date: 2026-12-16. Status: accepted.

## Context

Sensors publish over MQTT; storage and models read from Kafka. Something must move every reading
across without losing any, keep each machine's readings in order, and deal with messages that
break the data contract. The stack must fit an 8 GB laptop ([ADR 0003](0003-local-first-stack.md)).

## Decision

A Python bridge (`ingestion/bridge.py`, about 270 lines), not Kafka Connect. A Connect worker is a
JVM that wants around 1 GB of memory for one connector, and the forwarding rules below are easier
to read and test as plain code.

- **At least once.** The bridge subscribes with QoS 1 and acknowledges a reading to Mosquitto only
  after Kafka has stored it (`acks=all`). A crash, a restart or a Kafka outage leads to
  redelivery, never to loss. Acknowledgements go out in arrival order, as MQTT expects, even when
  Kafka confirms writes out of order.
- **Duplicates are expected and removed downstream** by `(asset_id, source_row)`. The idempotent
  producer stops Kafka retries from adding more, but a redelivered MQTT message is a true
  duplicate.
- **Fail fast.** If Kafka cannot store a reading within 60 s, or the MQTT connection drops, the
  bridge stops with exit code 1 instead of retrying in place. Its MQTT session is persistent
  (`clean_session=False`), so Mosquitto keeps readings for it until it is back: up to 100,000
  readings or 64 MB, then the oldest are dropped. Restarting is the supervisor's job.
- **Order.** Kafka messages are keyed by `asset_id`, so one machine's readings stay on one
  partition in the order they arrived.
- **Contract checks at the door.** Each message is validated against
  `telemetry.v1.schema.json`. Valid readings go to `telemetry.readings.v1` byte for byte as
  published; anything else goes to `telemetry.rejected.v1` with the reason in an `error` header.
  One bad message never stops the line or disappears unseen.
- **Kafka time is arrival time.** The record timestamp is when the bridge forwarded it; the
  reading's own time stays in `event_time`. With event times from 2020, Kafka's 7-day retention
  would delete replayed readings as soon as they were written.

## Consequences

- The bridge must connect once before the first replay: MQTT keeps readings only for a session
  it already knows. In a first test, a replay started 1.2 s before the bridge had subscribed,
  and its first 2,097 readings never reached Kafka.
- Measured on a laptop: 100,000 readings forwarded at about 1,600 a second with at most 56
  waiting on Kafka at any time; the replay, not the bridge, set the pace.
- Kafka keeps readings 7 days and rejects 30 days. Full history will live in Iceberg.
