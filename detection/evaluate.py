"""Score alerts against the operator's failure reports.

A failure counts as warned if an alert is raised in the 24 hours before its reported start,
and as detected if one is raised by its reported end. Every other alert is a false alarm,
including any that point at a real fault nobody reported: the reports are the only ground truth.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC

import numpy as np

from detection.detector import DAY, WEEK, Alert, Scores, episodes, threshold
from ingestion.metropt.failures import FailureReport

HORIZON = DAY
LONG = 6 * 3600


@dataclass
class Outcome:
    failure: int
    first_alert: float | None
    lead_hours: float | None  # before the reported start; negative means after it
    first_signal: str | None


@dataclass
class Result:
    outcomes: list[Outcome]
    false_alarms: list[Alert]
    weeks: float

    @property
    def per_week(self) -> float:
        return len(self.false_alarms) / self.weeks if self.weeks else float("nan")

    @property
    def long_false_alarms(self) -> list[Alert]:
        return [a for a in self.false_alarms if a.ends - a.starts >= LONG]


def epoch(t) -> float:
    return t.replace(tzinfo=UTC).timestamp()  # the source states no zone; UTC throughout


def evaluate(
    found: list[Alert], s: Scores, failures: tuple[FailureReport, ...], since: float
) -> Result:
    """Judge the alerts after `since`; what came before was used for tuning."""
    found = [a for a in found if a.starts > since]
    matched: set[int] = set()
    outcomes = []
    for f in failures:
        start, end = epoch(f.start), epoch(f.end)
        if end <= since:
            continue
        mine = [i for i, a in enumerate(found) if a.ends >= start - HORIZON and a.starts <= end]
        matched.update(mine)
        if not mine:
            outcomes.append(Outcome(f.number, None, None, None))
            continue
        a = found[mine[0]]
        # An episode that began even earlier only counts from the edge of the horizon.
        at = max(a.starts, start - HORIZON)
        outcomes.append(Outcome(f.number, at, round((start - at) / 3600, 1), a.first_signal))
    scored = np.isfinite(s.score).any(axis=1) & (s.time > since)
    return Result(
        outcomes,
        [a for i, a in enumerate(found) if i not in matched],
        float(scored.sum() * 600 / WEEK),
    )


def forest_alerts(s: Scores, until: float, per_week: float) -> list[Alert]:
    """The standard machine-learning alternative: an isolation forest on the same signals.

    Refitted every day on the same 28 days, with its threshold tuned to the same budget.
    """
    from sklearn.ensemble import IsolationForest

    t, x = s.time, s.values
    midnight = (t - 1) // DAY * DAY
    out = np.full(len(t), np.nan)
    usable = np.isfinite(s.score).any(axis=1)
    for day in np.unique(midnight[usable]):
        past = x[(t > day - 28 * DAY) & (t <= day)]
        now = (midnight == day) & usable
        median = np.nanmedian(past, axis=0)
        model = IsolationForest(n_estimators=200, random_state=0)
        model.fit(np.where(np.isnan(past), median, past)[::3])  # every half hour is enough
        out[now] = -model.score_samples(np.where(np.isnan(x[now]), median, x[now]))
    tuning = t <= until
    weeks = np.isfinite(out[tuning]).sum() * 600 / WEEK
    limit = threshold(t[tuning], out[tuning], int(per_week * weeks))
    over = np.nan_to_num(out, nan=-np.inf) > limit
    return [Alert(a, b, "forest", {}) for a, b in episodes(t[over])]
