# 0006: Detect lost readings from source row numbers, not timestamps

Date: 2026-12-17. Status: accepted.

## Context

The pipeline can lose readings without any component noticing. In the first full run, Mosquitto
dropped 92,310 readings for a bridge that had fallen behind, and logged nothing
([ADR 0004](0004-mqtt-to-kafka-bridge.md)). Making the bridge faster made that unlikely, not
impossible, so loss has to be found where the data ends up.

Timestamps cannot do it. The compressor itself was off or not recorded for 909.5 hours across
331 gaps, so a missing hour in TimescaleDB may be the pipeline's fault or the machine's.

## Decision

- **Row numbers decide.** Every reading carries its row number at the source (`source_row`);
  MetroPT-3 numbers its rows in steps of exactly 10, checked across all 1,516,948. A jump larger
  than the step is a loss; a jump in time with consecutive row numbers is a source gap. A
  sensor with its own message counter would work the same way with a step of 1.
- **`python -m quality.check`** runs the checks in SQL against `telemetry.readings`, per asset
  and optionally per time window, and exits 1 on failure, for a scheduler or CI to act on.
  - Missing readings: count, holes, the largest holes with the times on either side. Fails.
  - Irregular steps (not a multiple of the step). Fails.
  - Source gaps over one minute: count, hours, the longest. Reported, never failed.
  - Freshness (`--max-age`): the newest reading must have been stored recently. For live use.
  - Publisher count (`--expect`): readings lost before the first or after the last stored one
    leave no hole, so only the publisher's own count can reveal them.

## Consequences

- On the clean full run the check passes and reports 331 source gaps totalling 909.5 hours,
  the same figures measured from the raw file in week 1.
- Reproduced loss: 300,000 readings replayed at full speed, with the bridge killed for 90 s.
  Mosquitto queued 100,000 readings for it and dropped the rest. The check found 93,744 missing
  in one hole, exactly the difference between 300,000 sent and 206,256 stored, and gave the
  event times on either side of the hole.
- The shape of the holes points to the cause: one long hole means the consumer was away; many
  short holes (3,780 in the first full run) mean it was too slow, so the queue sat at its limit.
- A full check of 1.5 million readings takes about 10 s. It reads the table more than once;
  fine at this size, and a window (`--since`) keeps routine runs small.
