# Industrial AI Data Platform

Find developing machine failures in sensor data before they happen, and explain each warning
with evidence an engineer can check.

> **Status: week 2 of 8.** The dataset is downloaded, verified and described. A replay tool
> streams it over MQTT under a versioned data contract, and a bridge forwards it to Kafka without
> losing readings. Everything after Kafka in the diagram below is still to build. This README
> only claims what the repo demonstrates.

## The problem

Machines produce a constant stream of sensor readings, but failures are still often found when
something breaks. Spotting the early signs is only half the job: a maintenance engineer also
needs to know why a warning fired, what happened last time, and what to check first.

## The data

Real readings from the air compressor of a metro train in service in Porto: pressures, motor
current, oil temperature and valve signals, February to September 2020, with four air-leak
failures taken from the operator's maintenance reports. Details, including where the file
differs from its published description: [docs/data-model.md](docs/data-model.md).

```
python -m ingestion.metropt.download   # about 220 MB, checked against a known SHA-256
```

Maintenance logs, a technician manual and parts history will be synthetic, marked as such, and
no measured result will depend on them ([ADR 0001](docs/architecture-decisions/0001-real-compressor-data.md)).

## Replaying the compressor

The replay tool plays the file back as live telemetry: one MQTT message per reading, QoS 1,
paced by the original timestamps at any speed. Every message matches
[telemetry.v1.schema.json](ingestion/schemas/telemetry.v1.schema.json): the asset, the reading
time in UTC, the row it came from, and the 15 signals with their original values.

```
docker compose up -d --wait                          # Mosquitto on 127.0.0.1:1883, Kafka on :9092
pip install -r requirements-ingestion.txt
python -m ingestion.replay --speed 360               # an hour of readings every 10 seconds
python -m ingestion.replay --speed 60 --max-gap 60 --start 2020-04-17T22:00 --end 2020-04-18T02:00
python -m ingestion.replay --sink stdout --limit 3   # no broker needed
```

`--max-gap` shortens the long gaps in the file (the longest is 48 hours), so a slow replay does
not sit idle. At `--speed 0` it sends as fast as the broker acknowledges: the full 1,516,948
readings took 8 minutes 19 seconds on a laptop, about 3,000 a second.

A four-hour excerpt around the start of the first failure is in
[sample-data/](sample-data/), so the tests and a first look need no download.

## From MQTT to Kafka

The bridge subscribes to `metropt3/+/telemetry` and writes each reading to the Kafka topic
`telemetry.readings.v1`, keyed by asset so each machine's readings stay in order. A reading is
acknowledged to MQTT only after Kafka has stored it, so a crash or an outage causes redelivery,
never loss; messages that break the contract go to `telemetry.rejected.v1` with the reason
attached ([ADR 0004](docs/architecture-decisions/0004-mqtt-to-kafka-bridge.md)).

```
python -m ingestion.bridge                           # start it before the first replay
python -m ingestion.replay --speed 0 --limit 100000  # in a second terminal
```

Start the bridge once before replaying: MQTT keeps readings only for a subscriber it already
knows. After that the bridge can stop and restart, and Mosquitto holds its readings meanwhile.
On a laptop it forwarded 100,000 readings at about 1,600 a second, as fast as the replay sent them.

## Planned architecture

```mermaid
flowchart LR
    R[Replay of MetroPT-3] -->|MQTT| M[Mosquitto]
    M --> K[Kafka]
    K --> T[(TimescaleDB<br/>recent readings)]
    K --> I[(Iceberg on S3<br/>full history)]
    T --> A[Anomaly detection]
    A --> E[Evidence: similar episodes,<br/>maintenance records, manual]
    E --> G[Investigation agent<br/>Claude]
    G --> D[Dashboard: causes,<br/>confidence, evidence]
```

Decisions: [local-first stack](docs/architecture-decisions/0003-local-first-stack.md),
[Claude agent with a cost cap](docs/architecture-decisions/0002-claude-investigation-agent.md),
[MQTT to Kafka bridge](docs/architecture-decisions/0004-mqtt-to-kafka-bridge.md).

## How results will be measured

With only four real failures, there is no honest accuracy score. Instead, per failure:

- **warning lead time**: how long before the reported failure the first warning fired;
- **false alarms per week** on normal operation.

## Roadmap

**v1 (weeks 1 to 5)**
- [x] Dataset download with checksum; data description; failure reports as data
- [x] MQTT replay tool at any speed; data contract
- [x] MQTT to Kafka bridge: at-least-once delivery, contract checks, rejected-readings topic
- [ ] Kafka to TimescaleDB and Iceberg; data-quality checks
- [ ] Anomaly detection scored against the failure reports
- [ ] Evidence layer: anomaly episodes, similar-episode search, synthetic records
- [ ] Investigation agent with ranked causes, confidence and cited evidence; evaluation set
- [ ] Dashboard, demo video

**v2 (weeks 6 to 8)**
- [ ] Airflow, drift and freshness monitoring, OpenTelemetry and Grafana
- [ ] Benchmarks, including cost per investigation; Terraform for AWS

## Development

```
python -m venv .venv
.venv\Scripts\Activate.ps1     # Windows; source .venv/bin/activate elsewhere
pip install -r requirements-dev.txt -r requirements-ingestion.txt
pytest -q                                          # unit tests

docker compose up -d --wait
$env:IAP_STACK = "1"; pytest -q -m integration     # against the real broker
```

## Data credit

MetroPT-3 by Davari, Veloso, Ribeiro, Pereira and Gama (INESC TEC, University of Porto),
[UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/791/metropt+3+dataset),
licensed [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Papers: Davari et al.,
DSAA 2021 ([10.1109/DSAA53316.2021.9564181](https://doi.org/10.1109/DSAA53316.2021.9564181));
Veloso et al., *Scientific Data* 9, 764 (2022)
([10.1038/s41597-022-01877-3](https://doi.org/10.1038/s41597-022-01877-3)).
