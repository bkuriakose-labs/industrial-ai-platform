"""The operator's failure reports for MetroPT-3: the only ground truth the dataset has.

Transcribed from the dataset's description (``Data Description_Metro.pdf`` in the UCI archive).
Times are as published; the dataset does not state a time zone. Two errors in the published
table are corrected here and noted, rather than silently fixed:

* the table numbers its first two failures both "#1"; they are numbered 1 to 4 here;
* failure 2 (29-30 May) lists "Maintenance on 30Apr at 12:00", a month before the failure.
  That is most likely a typo for 30 May; ``maintenance`` is left empty rather than guessed.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class FailureReport:
    number: int
    start: datetime
    end: datetime
    failure: str
    severity: str
    maintenance: datetime | None
    note: str = ""


FAILURES: tuple[FailureReport, ...] = (
    FailureReport(
        1,
        datetime(2020, 4, 18, 0, 0),
        datetime(2020, 4, 18, 23, 59),
        "air leak",
        "high stress",
        None,
    ),
    FailureReport(
        2,
        datetime(2020, 5, 29, 23, 30),
        datetime(2020, 5, 30, 6, 0),
        "air leak",
        "high stress",
        None,
        note="Published maintenance time is 30 Apr 12:00, before the failure; likely 30 May.",
    ),
    FailureReport(
        3,
        datetime(2020, 6, 5, 10, 0),
        datetime(2020, 6, 7, 14, 30),
        "air leak",
        "high stress",
        datetime(2020, 6, 8, 16, 0),
    ),
    FailureReport(
        4,
        datetime(2020, 7, 15, 14, 30),
        datetime(2020, 7, 15, 19, 0),
        "air leak",
        "high stress",
        datetime(2020, 7, 16, 0, 0),
    ),
)
