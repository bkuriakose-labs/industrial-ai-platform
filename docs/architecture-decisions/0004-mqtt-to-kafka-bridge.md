# 0004: A small MQTT to Kafka bridge with at-least-once delivery

Date: 2026-12-16. Status: accepted.

## Context

Sensors publish over MQTT; storage and models read from Kafka. Something must move every reading
across without losing any, keep each machine's readings in order, and deal with messages that
break the data contract. The stack must fit an 8 GB laptop ([ADR 0003](0003-local-first-stack.md)).

## Decision

A Python bridge (`ingestion/bridge.py`, about 290 lines), not Kafka Connect. A Connect worker is a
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
  readings or 64 MB; after that, new readings are dropped until the bridge catches up. Restarting is the supervisor's job.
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
- **A bridge slower than its publisher loses data at the broker, silently.** In the first full
  run (1,516,948 readings at full replay speed, with the TimescaleDB sink on the same laptop),
  the bridge forwarded 1,390 readings a second against the replay's 1,580. Its backlog in
  Mosquitto passed 100,000 after about nine minutes, and from then on the broker dropped new
  readings: 92,310 (6%) never reached Kafka, in 3,780 short gaps. Mosquitto logged nothing, and
  the bridge cannot see what it never received.
- The cause was the contract check: about 230 µs a reading with `jsonschema`, in both the bridge
  and the sink. Both now check with the same schema compiled by `fastjsonschema` (about 5 µs)
  and call `jsonschema` only to word the reason for a reject. A unit test breaks a valid
  reading in over 200 ways and requires both validators to agree on every one.
- After the fix the same run stored all 1,516,948 readings: the bridge kept pace at about
  1,870 a second, and the last reading was in TimescaleDB 23 s after the replay ended.
- At the real rate of one reading every 10 s per asset, this margin is enormous. But a faster
  publisher or a slower machine could cross the limit again, so loss has to be detected
  downstream: the gap check counts holes in `source_row` per asset ([ADR 0006](0006-gap-check.md)).
- Kafka keeps readings 7 days and rejects 30 days. Full history will live in Iceberg.
