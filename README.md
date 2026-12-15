# Industrial AI Data Platform

Find developing machine failures in sensor data before they happen, and explain each warning
with evidence an engineer can check.

> **Status: week 1 of 8, scaffold.** The dataset is downloaded, verified and described. Nothing
> below the roadmap is built yet. This README only claims what the repo demonstrates.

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
[Claude agent with a cost cap](docs/architecture-decisions/0002-claude-investigation-agent.md).

## How results will be measured

With only four real failures, there is no honest accuracy score. Instead, per failure:

- **warning lead time**: how long before the reported failure the first warning fired;
- **false alarms per week** on normal operation.

## Roadmap

**v1 (weeks 1 to 5)**
- [x] Dataset download with checksum; data description; failure reports as data
- [ ] MQTT replay tool at any speed; data contract
- [ ] MQTT to Kafka to TimescaleDB and Iceberg; data-quality checks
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
pip install -r requirements-dev.txt
pytest -q
```

## Data credit

MetroPT-3 by Davari, Veloso, Ribeiro, Pereira and Gama (INESC TEC, University of Porto),
[UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/791/metropt+3+dataset),
licensed [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Papers: Davari et al.,
DSAA 2021 ([10.1109/DSAA53316.2021.9564181](https://doi.org/10.1109/DSAA53316.2021.9564181));
Veloso et al., *Scientific Data* 9, 764 (2022)
([10.1038/s41597-022-01877-3](https://doi.org/10.1038/s41597-022-01877-3)).
