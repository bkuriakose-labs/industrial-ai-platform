# Industrial AI Data Platform

Find developing machine failures in sensor data before they happen, and explain each warning
with evidence an engineer can check.

> **Status: week 3 of 8.** The dataset is downloaded, verified and described. A replay tool
> streams it over MQTT under a versioned data contract. A bridge forwards it to Kafka without
> losing readings, sinks store each reading exactly once in TimescaleDB and Iceberg, and
> checks find any reading lost on the way and any value that cannot be believed, including
> nine frozen stretches in the source itself. A detector warns of one of the four reported
> failures 7.5 hours ahead and catches the others as they start, and each alert gets a package
> of evidence. A rule-based investigator turns that into ranked causes and an urgency, with
> sources. Claude answered the same evidence with names and dates hidden, and a dashboard
> shows both on one page.
> This README only claims what the repo demonstrates.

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
python -m ingestion.replay --speed 0                 # in a second terminal
```

Start the bridge once before replaying: MQTT keeps readings only for a subscriber it already
knows. After that the bridge can stop and restart, and Mosquitto holds its readings meanwhile.

## Into TimescaleDB

The sink reads `telemetry.readings.v1` in batches of up to 5,000 and stores them in the
hypertable `telemetry.readings`: one row per reading, one column per signal, plus the Kafka
partition and offset each row came from. A batch is written in one transaction, and only then is
the Kafka position moved; a repeat of a reading already stored is skipped, so every reading is
stored exactly once ([ADR 0005](docs/architecture-decisions/0005-timescaledb-sink.md)).

```
pip install -r requirements-storage.txt
python -m storage.timescale.sink                     # applies the migrations, then runs
```

The full dataset through the whole pipeline, replay to TimescaleDB on one laptop: 1,516,948
readings stored, none missing and none twice, in 13 minutes 48 seconds (about 1,830 a second).
The first attempt lost 6% of the readings at the broker because the bridge was slower than the
replay; how that was found and fixed is in
[ADR 0004](docs/architecture-decisions/0004-mqtt-to-kafka-bridge.md). A hard kill of the sink
mid-run also lost nothing: on restart it carried on from its last committed batch.

## Full history in Iceberg

A second sink keeps the complete history as an Apache Iceberg table: Parquet files in
S3-compatible storage (RustFS locally), partitioned by machine and month, with the catalog in
the same Postgres. It commits large batches (100,000 readings or every 5 minutes) and, like the
TimescaleDB sink, stores each reading exactly once
([ADR 0007](docs/architecture-decisions/0007-iceberg-history.md)).

```
python -m storage.iceberg.sink
```

Loading the full dataset from Kafka took a little over two minutes, about 12,000 readings a
second. The table matches TimescaleDB reading for reading, in 32 MB of Parquet against 374 MB
in TimescaleDB, and one machine-day reads back in 0.2 s.

## Checking for lost readings

No component can report readings it never received, so the check looks at what was stored.
Every reading keeps its row number from the source, which counts in steps of 10. A jump larger
than that is a loss; a jump in time with consecutive row numbers is the machine recording nothing,
which the source does for 909.5 hours in total
([ADR 0006](docs/architecture-decisions/0006-gap-check.md)).

```
python -m quality.check                              # exit code 1 if anything is missing
python -m quality.check --asset metropt3-apu --since 2020-05-01 --json
```

To test it, 300,000 readings were replayed with the bridge killed for 90 seconds; the broker
kept 100,000 for it and dropped the rest. The check's report:

```
metropt3-apu-outage-test: FAIL
  206,256 readings, rows 0..2,999,990 (2020-02-01T00:00:00Z to 2020-03-12T16:17:01Z); 300,000 expected from row numbers
  missing: 93,744 readings in 1 hole; largest:
    rows 1,265,690..2,203,120: 93,744 readings, between 2020-02-17T19:23:23Z and 2020-03-01T19:02:44Z
  source gaps (machine recorded nothing, not a failure): 46, 96.7 h in total
  FAIL 93,744 readings missing in 1 hole
  FAIL 206,256 readings stored, publisher sent 300,000
```

## Checking the values

Every reading can arrive and still be wrong. The value check looks for broken measurements:
values a sensor cannot report, a feed that repeats itself, a pressure sensor that no longer
reads zero at rest or disagrees with its twin, and status sensors that suddenly behave
differently from the weeks before. It leaves alone what the machine does: an air leak changes
pressures and valves, and finding that is anomaly detection's job
([ADR 0008](docs/architecture-decisions/0008-value-checks.md)).

```
python -m quality.values                             # exit code 1 if a measurement is broken
python -m quality.values --since 2020-08-01 --record # store findings for later stages
```

On the real data it finds faults that are in the published file:

```
metropt3-apu: FAIL (4 warnings)
  1,516,948 readings (2020-02-01T00:00:00Z to 2020-09-01T03:59:50Z)
  range: ok, values within physical limits
  frozen: FAIL 9 stretches, 50,864 readings
    2020-06-22T15:06:11Z to 2020-06-25T05:08:35Z: all analogue signals unchanged for 18,515 readings (62.0 h)
    2020-05-26T09:19:26Z to 2020-05-28T03:16:28Z: all analogue signals unchanged for 12,449 readings (42.0 h)
    2020-04-20T04:49:07Z to 2020-04-21T01:16:52Z: all analogue signals unchanged for 6,110 readings (20.5 h)
    2020-06-12T02:01:46Z to 2020-06-12T17:06:06Z: all analogue signals unchanged for 4,502 readings (15.1 h)
    2020-04-17T09:20:33Z to 2020-04-18T00:18:07Z: all analogue signals unchanged for 4,470 readings (15.0 h)
  tp2_zero: ok, TP2 reads about 0 at rest
  tp3_vs_reservoirs: ok, TP3 and Reservoirs agree
  status_shift: WARN 4 stretches, 211,581 readings
    2020-03-01T04:00:09Z to 2020-03-11T23:59:55Z: caudal_impulses on 1% of the time, usually 100%
    2020-08-05T08:23:01Z to 2020-08-14T19:51:06Z: oil_level on 4% of the time, usually 100%
    2020-08-18T00:00:00Z to 2020-08-24T23:50:34Z: oil_level on 11% of the time, usually 100%
    2020-07-30T00:00:06Z to 2020-07-30T23:41:43Z: oil_level on 32% of the time, usually 100%
```

The frozen stretches matter beyond tidiness: one ends 18 minutes after the first reported
failure starts, another 44 hours before the second. A detector that fires on them could seem
to predict both, so they are recorded and left out of detection and scoring.

## Finding anomalies

Four failures are too few to train a classifier, so the detector learns what is normal for
this machine from its previous 28 days. It watches three things an engineer can check: the
share of time under load, how fast pressure falls at rest, and DV pressure under load. Its
thresholds come from a budget of one alarm a week, set on weeks before the first failure
([ADR 0009](docs/architecture-decisions/0009-anomaly-detection.md)).

```
pip install -r requirements-detection.txt
python -m detection.run --record                     # store alerts with their evidence
python -m detection.run --compare                    # against an isolation forest
```

On the 14.9 weeks after tuning:

| Reported failure | First alert |
| --- | --- |
| 1, 18 April | 1.0 h after the reported start |
| 2, 29 May | at the reported start |
| 3, 5 June | at the reported start |
| 4, 15 July | **7.5 h before** |

False alarms: 16, or 1.07 a week. An isolation forest on the same signals and budget raised
none, but missed failures 1 to 3 and saw failure 4 only 0.3 h ahead.

Failure 4 was a leak that grew over hours. The other three set in within the hour, and are
caught as they happen, not predicted. Two of the false alarms, on 13 and 19 May, look exactly
like failures 1 to 3 and last 11 and 21 hours; with no report to confirm them, they count as
false. The signals were chosen after looking at these failures, so expect less on a new machine.

## Collecting the evidence

For each alert, an evidence package gathers what an engineer would want to see: the three
signals against their usual values, the last 24 hours, faults in the data, the earlier episodes
that began the same way and how they went on, and the records that fit. Every item has an ID to
cite and says whether it was measured, reported by the operator, or is synthetic
([ADR 0010](docs/architecture-decisions/0010-evidence-packages.md)).

```
python -m evidence.records                           # load the reports and synthetic records
python -m evidence.package --list
python -m evidence.package --alert 2020-07-15T07:00
```

A package holds only what was known at that moment, the time of the alert unless `--as-of` says
otherwise. Nothing that happened later can slip into an investigation.

The manual, work orders and parts list in [synthetic-data/](synthetic-data/) are invented. They
let the agent cite documents; they cannot show that a diagnosis is right.

## Investigating an alert

A set of rules reads the package and answers with ranked causes, how urgent it is, what to check
and what is not known. Every statement cites items from the package, and an answer that cites
anything else is refused ([ADR 0011](docs/architecture-decisions/0011-rule-based-investigator.md)).

```
python -m investigation.run --alert 2020-07-15T07:00
python -m investigation.run --all --record           # every alert, at 0, 1, 2 and 4 hours
```

Three of the four reported failures were told to stop within two hours of the alert. The fourth,
a slow leak, got "inspect within 24 hours", and failed 7.5 hours later. Of the 16 alerts without a
report, two were told to stop for good. Both lasted more than 11 hours.

The rules were written after looking at these failures, so this is not a blind test. The reports
do not say where the air escaped, so the named causes cannot be checked. The rules are the
baseline that a Claude agent will have to beat.

## Asking Claude

The same evidence package went to Claude, through the Claude Code command line on a personal
plan, with the unit's name and every date hidden. Its answers had to pass the same checks
([ADR 0013](docs/architecture-decisions/0013-claude-investigator.md)).

```
python -m investigation.claude --dry-run --alert 2020-07-15T07:00   # what Claude sees
python -m investigation.claude --compare                            # Claude next to the rules
```

Two hours after each of the 23 alerts, Claude gave the same urgency as the rules 16 times and was
more cautious the other 7. It gave the same advice on all four failures, including "inspect
within 24 hours" for the slow leak. Its answers explain more. It also found two faults in the
evidence, both now fixed. The answers are recorded in [recorded/claude/](recorded/claude/), so
nothing here calls Claude again.

## Dashboard

```
python -m dashboard.build                           # writes build/dashboard.html
```

![An alert with its urgency, likely cause and signals](docs/images/dashboard.png)

**[Try it live](https://bkuriakose.dev/demo/compressor-alerts)**. One file, no server. Pick an alert and a moment, and the page shows the answer and the signals as
they stood then, with a link from every statement to its source. What happened next stays hidden
until you ask for it ([ADR 0012](docs/architecture-decisions/0012-dashboard-as-one-file.md)).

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
[MQTT to Kafka bridge](docs/architecture-decisions/0004-mqtt-to-kafka-bridge.md),
[TimescaleDB sink](docs/architecture-decisions/0005-timescaledb-sink.md),
[gap check](docs/architecture-decisions/0006-gap-check.md),
[Iceberg history](docs/architecture-decisions/0007-iceberg-history.md),
[value checks](docs/architecture-decisions/0008-value-checks.md),
[anomaly detection](docs/architecture-decisions/0009-anomaly-detection.md),
[evidence packages](docs/architecture-decisions/0010-evidence-packages.md),
[rule-based investigator](docs/architecture-decisions/0011-rule-based-investigator.md),
[dashboard](docs/architecture-decisions/0012-dashboard-as-one-file.md),
[Claude investigator](docs/architecture-decisions/0013-claude-investigator.md).

## How results will be measured

With only four real failures, there is no honest accuracy score. Instead, per failure:

- **warning lead time**: how long before the reported failure the first warning fired;
- **false alarms per week** on normal operation.

## Roadmap

**v1 (weeks 1 to 5)**
- [x] Dataset download with checksum; data description; failure reports as data
- [x] MQTT replay tool at any speed; data contract
- [x] MQTT to Kafka bridge: at-least-once delivery, contract checks, rejected-readings topic
- [x] Kafka to TimescaleDB: exactly-once storage, migrations
- [x] Data-quality check: lost readings, source gaps, freshness
- [x] Kafka to Iceberg: full history, exactly once
- [x] Value checks: frozen feeds, physical limits, sensor drift, status changes
- [x] Anomaly detection scored against the failure reports
- [x] Evidence layer: anomaly episodes, similar-episode search, synthetic records
- [x] Rule-based investigator: ranked causes, confidence, cited evidence, urgency
- [x] Claude investigator, compared with the rules on the same packages
- [x] Dashboard: alerts, answers and their sources on one page
- [ ] Demo video

**v2 (weeks 6 to 8)**
- [ ] Airflow, drift and freshness monitoring, OpenTelemetry and Grafana
- [ ] Benchmarks, including cost per investigation; Terraform for AWS

## Development

```
python -m venv .venv
.venv\Scripts\Activate.ps1     # Windows; source .venv/bin/activate elsewhere
pip install -r requirements-dev.txt -r requirements-ingestion.txt -r requirements-storage.txt -r requirements-detection.txt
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
