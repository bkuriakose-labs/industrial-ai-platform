import json
import re
from datetime import UTC, datetime, timedelta

import numpy as np
import pytest

from detection.detector import Scores
from detection.features import SIGNALS
from evidence.package import outcome
from evidence.records import ASSET, SOURCE, operator_reports, synthetic_records
from evidence.similar import distance, peaks, rank
from ingestion.metropt.failures import FAILURES

STEP = 600.0


def scores(rows: list[list[float]]) -> Scores:
    z = np.array(rows, dtype=float)
    return Scores(STEP * np.arange(len(z)), z / 10, np.zeros_like(z), z)


def test_peaks_cover_only_the_stretch_asked_for():
    s = scores([[1, 9, np.nan], [5, 2, np.nan], [99, 99, 99]])
    score, value = peaks(s, 0, STEP)
    assert score[:2].tolist() == [5, 9] and value[:2].tolist() == [0.5, 0.9]
    assert np.isnan(score[2])


def test_distance_uses_the_signals_both_have_and_ignores_low_scores():
    nan = np.nan
    assert distance(np.array([10, nan, 3]), np.array([10, 50, 3])) == 0
    assert distance(np.array([-5.0, 10, 0]), np.array([0.0, 10, 0])) == 0
    assert distance(np.array([10, nan, nan]), np.array([nan, 10, nan])) == float("inf")
    near = distance(np.array([100, 0, 0]), np.array([110, 0, 0]))
    assert near < distance(np.array([10, 0, 0]), np.array([20, 0, 0]))


def test_episodes_are_compared_at_the_same_age():
    # The first episode starts mildly and gets bad; the second is bad at once.
    s = scores([[10, 0, 0], [80, 0, 0], [0, 0, 0], [80, 0, 0], [80, 0, 0], [0, 0, 0], [10, 0, 0]])
    earlier = [(0.0, STEP), (3 * STEP, 4 * STEP)]
    best, other = rank(s, 6 * STEP, 6 * STEP, earlier)
    assert best.starts == 0 and best.distance == 0 and best.similar
    assert not other.similar


def test_only_episodes_that_were_over_are_used():
    s = scores([[10, 0, 0]] * 6)
    found = rank(s, 3 * STEP, 5 * STEP, [(0.0, STEP), (2 * STEP, 3 * STEP), (5 * STEP, 5 * STEP)])
    assert [m.starts for m in found] == [0.0]


def test_a_report_counts_only_once_it_was_written():
    f = FAILURES[0]
    start, end = (t.replace(tzinfo=UTC) for t in (f.start, f.end))
    span = (start.timestamp(), start.timestamp() + 3600)
    assert outcome(ASSET, *span, end - timedelta(minutes=1)) == "no failure report"
    assert outcome(ASSET, *span, end) == "failure report REP-1"
    assert outcome("another-unit", *span, end) == "no failure report"


def test_reports_are_real_and_hidden_until_their_last_date():
    reports = operator_reports()
    assert [r.record_id for r in reports] == ["REP-1", "REP-2", "REP-3", "REP-4"]
    assert {r.provenance for r in reports} == {"reported"}
    assert reports[2].known_from == datetime(2020, 6, 8, 16, tzinfo=UTC)  # names the repair
    for r, f in zip(reports, FAILURES, strict=True):
        assert r.known_from >= f.end.replace(tzinfo=UTC)


def test_every_synthetic_record_says_so_and_has_its_own_id():
    records = synthetic_records()
    assert {r.provenance for r in records} == {"synthetic"}
    ids = [r.record_id for r in records + operator_reports()]
    assert len(ids) == len(set(ids))
    assert all(set(r.signals) <= set(SIGNALS) for r in records)


def test_a_file_not_marked_synthetic_is_refused(tmp_path):
    f = tmp_path / "records.json"
    f.write_text(json.dumps({"synthetic": False, "manual": [], "work_orders": [], "parts": []}))
    with pytest.raises(ValueError, match="marked as synthetic"):
        synthetic_records(f)


def test_synthetic_records_do_not_describe_the_real_failures():
    for r in synthetic_records():
        for f in FAILURES:
            if r.known_from:
                day = timedelta(days=1)
                known = r.known_from.replace(tzinfo=None)
                assert not f.start - day <= known <= f.end + 2 * day, r.record_id
        assert not re.search(r"air leak|REP-|failure \d|episode|alert", r.body, re.I), r.record_id
    # every part named in a work order exists
    text = SOURCE.read_text(encoding="utf-8")
    parts = {r.record_id for r in synthetic_records() if r.kind == "part"}
    assert set(re.findall(r"PRT-\d+", text)) == parts
