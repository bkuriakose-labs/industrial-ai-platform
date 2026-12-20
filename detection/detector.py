"""Compare each hour with the same machine's previous four weeks.

Score: how far a signal lies above its usual value (median), in units of its usual spread
(median absolute deviation). Medians barely move when a few days in the four weeks were faulty.
Only high values count: more load, faster leaking, more dryer pressure.

Thresholds: one per signal, set on a tuning period from an alarm budget alone. Nothing about
the failures goes in. Each signal gets an equal share of the budget, so a noisy one cannot
raise the bar for the others.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from detection.features import SIGNALS, Signals

DETECTOR = "robust-baseline-v1"
DAY = 86_400
WEEK = 7 * DAY
REFERENCE_DAYS = 28
MIN_REFERENCE = 500  # usable 10-minute steps, about three and a half days
MERGE_GAP = 6 * 3600  # alarms closer than this belong to one episode
# Smallest spread per signal, so that a very steady month does not make noise look huge.
FLOOR = {"load": 0.02, "leak": 0.2, "dryer": 0.05}


@dataclass
class Scores:
    time: np.ndarray
    values: np.ndarray
    usual: np.ndarray  # median over the reference, per signal
    score: np.ndarray  # NaN where there is no value or not enough history


def score(signals: Signals) -> Scores:
    """Score every step against the 28 days that ended at the previous midnight (UTC)."""
    t, x = signals.time, signals.values
    usual, out = np.full_like(x, np.nan), np.full_like(x, np.nan)
    if not len(t):
        return Scores(t, x, usual, out)
    midnight = (t - 1) // DAY * DAY  # a window ending at midnight belongs to the day before
    floor = np.array([FLOOR[s] for s in SIGNALS])
    for day in np.unique(midnight):
        if day < t[0] + (REFERENCE_DAYS - 1) * DAY:
            continue
        past = x[(t > day - REFERENCE_DAYS * DAY) & (t <= day)]
        now = midnight == day
        for j in range(len(SIGNALS)):
            known = past[:, j][np.isfinite(past[:, j])]
            if len(known) < MIN_REFERENCE:
                continue
            median = np.median(known)
            spread = max(1.4826 * np.median(np.abs(known - median)), floor[j])
            usual[now, j] = median
            out[now, j] = (x[now, j] - median) / spread
    return Scores(t, x, usual, out)


def episodes(times: np.ndarray) -> list[tuple[float, float]]:
    """Join alarm times that lie no more than MERGE_GAP apart."""
    if not len(times):
        return []
    cuts = np.flatnonzero(np.diff(times) > MERGE_GAP) + 1
    return [(float(part[0]), float(part[-1])) for part in np.split(times, cuts)]


def threshold(time: np.ndarray, values: np.ndarray, allowed: int) -> float:
    """The lowest level that keeps alarms (value above it) to `allowed` episodes.

    Searched from the top down and stopped at the first level that breaks the budget: far
    lower levels can look cheap again, because endless alarms merge into one episode.
    """
    known = np.isfinite(values)
    time, values = time[known], values[known]
    if not len(values):
        return float("inf")
    best = float(values.max())  # nothing lies above the highest value: no alarms
    for level in np.unique(values)[::-1]:
        if len(episodes(time[values > level])) > allowed:
            break
        best = float(level)
    return best


def tune(s: Scores, until: float, per_week: float) -> dict[str, float]:
    """Thresholds from the scored steps up to `until`, for a total of `per_week` alarms."""
    tuning = s.time <= until
    weeks = np.isfinite(s.score[tuning]).any(axis=1).sum() * 600 / WEEK
    allowed = int(per_week * weeks / len(SIGNALS))
    return {
        name: threshold(s.time[tuning], s.score[tuning, j], allowed)
        for j, name in enumerate(SIGNALS)
    }


@dataclass
class Alert:
    starts: float
    ends: float
    first_signal: str
    evidence: dict[str, dict]


def alerts(s: Scores, limits: dict[str, float]) -> list[Alert]:
    """Episodes in which at least one signal is above its threshold, with the evidence."""
    limit = np.array([limits[name] for name in SIGNALS])
    over = np.nan_to_num(s.score, nan=-np.inf) > limit
    out = []
    for start, end in episodes(s.time[over.any(axis=1)]):
        inside = (s.time >= start) & (s.time <= end)
        evidence = {}
        for j, name in enumerate(SIGNALS):
            fired = np.flatnonzero(inside & over[:, j])
            if not len(fired):
                continue
            peak = fired[np.argmax(s.score[fired, j])]
            evidence[name] = {
                "first_at": float(s.time[fired[0]]),
                "peak_at": float(s.time[peak]),
                "peak": round(float(s.values[peak, j]), 3),
                "usual": round(float(s.usual[peak, j]), 3),
                "score": round(float(s.score[peak, j]), 1),
                "threshold": round(limits[name], 1),
            }
        first = min(evidence, key=lambda name: evidence[name]["first_at"])
        out.append(Alert(start, end, first, evidence))
    return out
