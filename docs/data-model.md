# Data model

## Source: MetroPT-3

Sensor readings from the Air Production Unit (APU) of a metro train's compressor in Porto,
published by INESC TEC and the University of Porto under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) on the
[UCI repository](https://archive.ics.uci.edu/dataset/791/metropt+3+dataset).
`python -m ingestion.metropt.download` fetches it and checks its SHA-256.

### What the file actually contains

Measured on the downloaded file (`MetroPT3(AirCompressor).csv`), which differs from the
published description in two ways:

| | Published description | The file |
| --- | --- | --- |
| Rows | 15,169,480 data points at 1 Hz | 1,516,948 rows, about 10 s apart (the index column counts 1 Hz steps) |
| Period | February to August 2020 | 2020-02-01 00:00:00 to 2020-09-01 03:59:50 |

Intervals between rows: 10 s for 88%, 9 s for 8%, 11 to 13 s for most of the rest. There are
331 gaps longer than a minute, 909.5 hours in total, the longest 48 hours. Timestamps never go
backwards. No time zone is stated.

### Faults in the recorded values

Found by `python -m quality.values` and confirmed in the raw CSV
([ADR 0008](architecture-decisions/0008-value-checks.md)):

- Nine frozen stretches, 50,864 readings (3.4%), about 170 hours: all seven analogue signals
  repeat their last values while timestamps keep moving. The longest runs 62 hours, from
  2020-06-22 15:06 to 2020-06-25 05:08. One ends 18 minutes after failure 1 starts.
- `Caudal_impulses` reads 0 from 2020-03-01 to 2020-03-11 and 1 almost always otherwise:
  most likely a dead sensor.
- `Oil_level`, 1 nearly all the time until late July, is mostly 0 from 2020-08-05 to
  2020-08-24. Whether the oil was low or the sensor failed, the file cannot say.

### Signals

| Column | Kind | Unit | Meaning (from the dataset description) |
| --- | --- | --- | --- |
| `TP2` | analogue | bar | Pressure on the compressor |
| `TP3` | analogue | bar | Pressure at the pneumatic panel |
| `H1` | analogue | bar | Pressure drop when the cyclonic separator filter discharges |
| `DV_pressure` | analogue | bar | Pressure drop when the towers discharge the air dryers; zero means the compressor is under load |
| `Reservoirs` | analogue | bar | Downstream pressure of the reservoirs; should be close to `TP3` |
| `Oil_temperature` | analogue | °C | Compressor oil temperature |
| `Motor_current` | analogue | A | One phase of the motor: about 0 A off, 4 A offloaded, 7 A under load, 9 A starting |
| `COMP` | digital | on/off | Air intake valve signal; active when there is no air intake (off or offloaded) |
| `DV_eletric` | digital | on/off | Compressor outlet valve; active under load (spelling as in the file) |
| `Towers` | digital | on/off | Which drying tower is working: off = tower one, on = tower two |
| `MPG` | digital | on/off | Starts the compressor under load when APU pressure falls below 8.2 bar |
| `LPS` | digital | on/off | Pressure below 7 bar |
| `Pressure_switch` | digital | on/off | Discharge in the air-drying towers |
| `Oil_level` | digital | on/off | Oil below the expected level |
| `Caudal_impulses` | digital | on/off | Pulses counting air flowing from the APU to the reservoirs |

### Ground truth: four reported failures

The dataset has no labels. The operator's failure reports are the only ground truth; they are
kept in [`ingestion/metropt/failures.py`](../ingestion/metropt/failures.py).

| # | Start | End | Failure | Maintenance |
| --- | --- | --- | --- | --- |
| 1 | 2020-04-18 00:00 | 2020-04-18 23:59 | Air leak, high stress | Not reported |
| 2 | 2020-05-29 23:30 | 2020-05-30 06:00 | Air leak, high stress | Published as "30 Apr 12:00", before the failure; likely 30 May |
| 3 | 2020-06-05 10:00 | 2020-06-07 14:30 | Air leak, high stress | 2020-06-08 16:00 |
| 4 | 2020-07-15 14:30 | 2020-07-15 19:00 | Air leak, high stress | 2020-07-16 00:00 |

The published table numbers the first two failures both "#1". Four failures, all of one type,
are too few to train a failure classifier honestly; see
[ADR 0001](architecture-decisions/0001-real-compressor-data.md).

### Synthetic data

A technician manual, work orders and a parts list, in
[`synthetic-data/records.json`](../synthetic-data/records.json), give the investigation agent
records to cite ([ADR 0010](architecture-decisions/0010-evidence-packages.md)). Every
synthetic table and document is marked as synthetic, and no measured result depends on it.
