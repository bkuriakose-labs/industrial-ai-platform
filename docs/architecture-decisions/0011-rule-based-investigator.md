# 0011: A rule-based investigator first

Date: 2026-12-20. Status: accepted.

## Context

[ADR 0002](0002-claude-investigation-agent.md) plans an investigator that uses Claude. Without
something simpler to compare it with, nobody could tell whether the model adds anything.

## Decision

`python -m investigation.run` answers from the evidence package with plain rules. It costs
nothing, and it is the baseline a model has to beat.

- **One form for every investigator.** Ranked causes from a fixed list, confidence in three
  steps, an urgency, checks to make, and what is not known.
- **Every answer is checked.** It must fit the schema, cite only IDs that are in the package, and
  rest each cause on at least one measurement. An answer that fails is refused, not stored.
- **The rules are the manual's reasoning.** One bar in the dryer line under load points to the
  dryer. Pressure falling fast at rest for three hours points to a leak after the compressor.
  More than two hours of compressing without a break means stop.
- **"Fast" is three times the usual rate.** The first version used twice, and blamed a leak for
  several dryer alerts. On moments with no alert near, three hours or more in a day at twice the
  usual rate turned up 10% of the time (53 of 543), and at three times 1% (3 of 543).

## Results

Each of the 23 alerts was investigated when it fired and 1, 2 and 4 hours later. The 20 alerts
after the detector was tuned:

| | Told to stop | Inspect within 24 h (at 4 h) | Watch (at 4 h) |
|---|---|---|---|
| 4 reported failures | 3 | 1 | 0 |
| 16 alerts without a report | 2, and 1 that was withdrawn | 6 | 8 |

- Failures 1, 2 and 3 were told to stop within one to two hours of the alert.
- The two alerts without a report that stayed at "stop" ran for 11.5 and 21.5 hours and look like
  the reported failures. The operator's list may not be complete. This is not known.
- Failure 4 was called a leak after the compressor from the first moment, with "inspect within 24
  hours". The reported failure began 7.5 hours later, so an inspection at the end of that window
  would have come too late.

## What this does not show

- **It is not a blind test.** The rules and the synthetic manual were written after looking at
  these failures, and the leak limit was raised after seeing the first results.
- **The causes cannot be scored.** The reports say "air leak" and not where. Only urgency can be
  compared with what happened, and with four failures that is a description, not an accuracy.
- **Most of the separation is one rule**: two hours at full load. Naming a cause helps the person
  who inspects; it does not sort failures from false alarms.
- The manual also says to stop at low reservoir pressure or hot oil. The package holds neither,
  and every answer says so.

## Consequences

- A model gets the same package, form and checks, and its answers are stored next to these in
  `investigation.results`.
- "Inspect within 24 hours" is said too often to mean much. The rule was left as the manual has
  it, because adjusting it here would only fit it to four failures.
