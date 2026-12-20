# 0009: Detect anomalies with three physical signals and a rolling baseline

Date: 2026-12-20. Status: accepted.

## Context

There are four reported failures, all air leaks: too few to train a classifier
([ADR 0001](0001-real-compressor-data.md)). The detector has to learn what is normal and flag
departures from it, and it is judged on lead time per failure and false alarms per week.

Looking at the hours around the failures showed two kinds:

- **Sudden (1 to 3).** The compressor goes to full load within the hour, with about 2 bar of DV
  pressure under load instead of 0. For failure 1 the 15 hours before are a frozen feed, so
  nothing can be known about them.
- **Developing (4).** Reservoir pressure falls faster and faster while the compressor rests:
  about 2 mbar/s the day before, 6.4 from midnight, 12 in the hour of the reported start.

## Decision

`python -m detection.run` works in three steps.

1. **Signals.** Over the trailing hour, every 10 minutes: share of time under load, pressure
   lost per second at rest (leak), mean DV pressure under load (dryer). Each is something an
   engineer can check. Frozen stretches are left out.
2. **Score.** Distance above the median of the same machine's previous 28 days, in units of
   its median absolute deviation. Each day is scored only with the days before it.
3. **Threshold.** One per signal, set on the weeks before 17 April 2020, in which no failure
   was reported, from an alarm budget of 1 a week split evenly. Then frozen. The failures play
   no part in it.

Alarms less than 6 hours apart form one alert, stored with its evidence (what fired first,
peak, usual value, score, threshold) in `detection.alerts` for the investigation agent.

## Results

Measured on the 14.9 scored weeks after the tuning period. An alert in the 24 hours before
the reported start counts as a warning; all others outside a failure are false alarms.

| | Rolling baseline | Isolation forest |
| --- | --- | --- |
| Failure 1 (sudden) | 1.0 h after the start | missed |
| Failure 2 (sudden) | at the start | missed |
| Failure 3 (sudden) | at the start | missed |
| Failure 4 (developing) | **7.5 h before** | 0.3 h before |
| False alarms | 16 (1.07 a week) | 0 |

Both used the same signals, the same 28 days and the same budget. The forest gives one score
for everything, so the noisiest signal sets its threshold.

Other budgets for the rolling baseline give the same picture: with 2 a week, failure 4 is
warned of 13.0 h ahead, failure 2 by 0.2 h, at 1.74 false alarms a week; with 3 a week, 13.5 h
and 0.2 h at 1.67.

## Consequences

- **One failure in four gets a useful warning.** The other three are detected as they happen.
  Nothing tried here warned of them hours ahead without raising several false alarms a week.
- **Some false alarms are probably real faults.** On 13 May (11.5 h) and 19 to 20 May (21.5 h)
  the compressor ran at full load with over 2 bar of DV pressure, just like failures 1 to 3,
  but no report exists. Another came four hours before the maintenance of 8 June. They all
  count as false, because the reports are the only ground truth. DV pressure raises no alarm
  after that maintenance.
- **Not fully blind.** The thresholds never saw the failures, but the choice of signals did:
  they were picked after looking at the hours around the failures, and one threshold per
  signal was chosen after seeing a single combined score do worse. A result on another machine
  would be the real test.
- **Frozen stretches did not matter here.** With them left in, no alert fires on them and no
  false warning appears: near failures 1 and 2 the feed froze while the compressor was resting.
  They are still left out, because they hold no measurement.
- The first 28 days, and 28 days on any new machine, give no alerts.
- The detector runs over stored history. Running it on arriving data comes with scheduling.
