# 0003: Local-first stack that fits an 8 GB laptop

Date: 2026-12-16. Status: accepted.

## Context

Everything must run locally with one command, on a laptop with 8 GB of RAM. Cloud resources cost
money while they run.

## Decision

- **Ingestion:** a replay tool publishes MetroPT-3 readings over MQTT (Mosquitto), the protocol
  factories and IoT devices use. A bridge forwards them to Kafka.
- **Storage:** TimescaleDB for recent readings and fast time-window queries; Iceberg tables on
  local S3 for full history.
- **Models:** anomaly detectors tracked in MLflow; a FastAPI service for alerts and
  investigations.
- **No Spark.** The data is 1.5 million rows; Python stream processing is enough, and Spark would
  not fit next to the rest of the stack.
- **v2:** Airflow (started only when needed), OpenTelemetry and Grafana, and Terraform for AWS,
  applied for benchmarks and demos and then destroyed.
- **Snowflake:** optional; at most one benchmark run on a free trial, since it has no local
  version.

## Consequences

- One `docker compose up` starts the core stack; heavier services sit behind compose profiles.
- Cloud numbers will come from short, documented runs, not a permanently running deployment.
