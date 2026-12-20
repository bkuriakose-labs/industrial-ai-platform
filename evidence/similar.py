"""Which earlier episodes began like this one?

An alert that is ten minutes old is compared with the first ten minutes of each earlier
episode, not with the whole of it. What those episodes did next is then something to learn from.

Each episode is reduced to its highest score per signal so far. Scores are distances from the
machine's usual value at that time, so episodes months apart compare fairly. They are put on a
log scale: 10 against 20 is a real difference, 100 against 110 is not.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from detection.detector import Scores

# Distance up to which an episode counts as similar: about a factor of two on every signal.
SIMILAR = 0.7


@dataclass
class Match:
    starts: float
    ends: float
    distance: float
    similar: bool
    values: np.ndarray  # highest value per signal over the same first stretch


def peaks(s: Scores, start: float, until: float) -> tuple[np.ndarray, np.ndarray]:
    """Highest score and value per signal from `start` to `until`; NaN where never measured."""
    inside = (s.time >= start) & (s.time <= until)
    score, value = np.full(s.score.shape[1], np.nan), np.full(s.score.shape[1], np.nan)
    for j in range(len(score)):
        known = np.flatnonzero(inside & np.isfinite(s.score[:, j]))
        if len(known):
            best = known[np.argmax(s.score[known, j])]
            score[j], value[j] = s.score[best, j], s.values[best, j]
    return score, value


def distance(a: np.ndarray, b: np.ndarray) -> float:
    """Root mean square difference of the log scores, over the signals both have."""
    both = np.isfinite(a) & np.isfinite(b)
    if not both.any():
        return float("inf")
    la, lb = np.log1p(np.maximum(a[both], 0)), np.log1p(np.maximum(b[both], 0))
    return float(np.sqrt(np.mean((la - lb) ** 2)))


def rank(s: Scores, start: float, as_of: float, earlier: list[tuple[float, float]]) -> list[Match]:
    """Earlier episodes, nearest first. Only those over before this one began are used."""
    mine, _ = peaks(s, start, as_of)
    out = []
    for begin, end in earlier:
        if end >= start:
            continue
        theirs, values = peaks(s, begin, min(end, begin + as_of - start))
        d = distance(mine, theirs)
        out.append(Match(begin, end, round(d, 2), d <= SIMILAR, values))
    return sorted(out, key=lambda m: m.distance)
