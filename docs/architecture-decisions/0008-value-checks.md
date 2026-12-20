# 0008: Check the measurements, not the machine

Date: 2026-12-18. Status: accepted.

## Context

The gap check ([ADR 0006](0006-gap-check.md)) proves every reading arrived. It cannot tell
whether the values in them can be believed. Looking at all 1,516,948 stored readings showed that
some cannot:

- **Frozen feed.** From 22 June 15:06 to 25 June 05:08, all seven analogue signals repeat the
  same values for 18,515 readings, 62 hours, among them a motor current of 5.575 A, as if the
  compressor ran under load for two and a half days. Timestamps and row numbers keep moving, so
  the gap check passes. The raw CSV holds the same values, so this is in the source, not the
  pipeline. There are nine such stretches, 50,864 readings (3.4%), about 170 hours.
- **Dead sensor.** The air-flow pulse sensor (`caudal_impulses`) reads 0 from 1 to 11 March;
  before and after, it reads 1 almost all the time.
- **Status change.** The oil-level signal, on nearly all the time until late July, is off for
  most of 5 to 24 August.

The frozen stretches sit next to the failures: one ends 18 minutes after failure 1 starts,
another ends 44 hours before failure 2. A detector that fires on them could appear to predict
those failures. So these stretches must be found, kept, and left out of detection and scoring.

*Correction, 2026-12-20: this first said a detector "would" fire on them. Tested with the
detector of [ADR 0009](0009-anomaly-detection.md), it does not.*

## What did not work

Distribution drift (population stability index per signal and day, the usual drift test)
flagged most days. Against March as the reference, TP2, DV pressure, oil temperature, motor
current and the air-flow pulses drifted on 159 to 209 of 212 days. With fixed bins, a rolling
four-week reference and loaded and unloaded running compared apart, oil temperature still
drifted on 190 days. It measures the weather and the timetable, not the sensors.

It also flags the failures. On the days of failures 1 to 3, DV pressure under load reads about
2 bar where it normally reads 0, and the valve signals change with it. That is the air leak,
the thing anomaly detection has to find. A data-quality check that flagged or masked it would
hide the signal.

## Decision

`python -m quality.values` checks only what says a sensor is broken, never what says the
machine is. All limits come from the data above and leave a wide margin.

| Check | Fails or warns | Rule | On the real data |
| --- | --- | --- | --- |
| `range` | fails | value outside what the sensor can report (pressures -0.5..12 bar, oil -20..120 C, current -0.5..15 A) | none; actual -0.04..10.7 bar, 15..89 C, 0..9.3 A |
| `frozen` | fails | all seven analogue signals unchanged for 30 readings (5 minutes) | 9 stretches of 148 to 18,515 readings; elsewhere never more than 2 identical readings in a row |
| `tp2_zero` | fails | TP2's daily median at rest (compressor off) beyond ±0.1 bar | none; actual -0.018..-0.008 bar |
| `tp3_vs_reservoirs` | fails | daily median of TP3 - Reservoirs beyond ±0.05 bar (the two measure nearly the same pressure) | none; actual -0.002..0.004 bar |
| `status_shift` | warns | oil level or air-flow pulses on for a share of the day more than 0.5 away from the median of the previous four weeks | 4 stretches: the dead pulse sensor, three oil-level episodes |

- **Daily checks judge live readings only.** Frozen stretches are left out of the daily
  profiles; otherwise a frozen morning shows up again as a status change.
- **The reference stays trusted.** Days already flagged stay out of the four-week reference,
  so a week of a dead sensor does not become normal and its recovery is not reported as the
  change.
- **Status changes warn, they do not fail.** Low oil is a real possibility, so a person decides.
- **Findings are kept.** `--record` writes each one to `quality.suspect_intervals` (migration
  002). Anomaly detection and its scoring will leave those stretches out.
- **Valve and load signals are left alone** (`comp`, `dv_electric`, `mpg`, `towers`, `lps`,
  `pressure_switch`), and so is DV pressure under load: they follow the machine.
- Like the gap check: SQL reduces the readings to stretches and one profile per asset and
  day; plain Python decides, so the rules have fast unit tests. Exit code 1 on failure.

## Consequences

- The full history fails, on the nine frozen stretches, and warns four times. A routine run
  over a recent window (`--since`) passes unless something new breaks; it reads four weeks
  before the window for the status reference.
- A full run over 1.5 million readings takes about 16 s.
- A frozen stretch cut by the edge of a window is reported as two shorter ones in two runs.
- Limits fitted to one compressor are a starting point for another, not a rule.
- Not covered: a single sensor freezing while the others move, and slow drift of one pressure
  sensor that has no twin. Both need a model of the machine, which comes with anomaly detection.
