from datetime import datetime, timedelta

import numpy as np
import pytest

from detection.detector import DAY, Scores, alerts, episodes, score, threshold, tune
from detection.evaluate import epoch, evaluate
from detection.features import Signals, hourly
from detection.run import render
from ingestion.metropt.failures import FailureReport

T0 = epoch(datetime(2020, 2, 1))
STEP = 600
NO_LIMITS = {"load": 5.0, "leak": 5.0, "dryer": 5.0}


def bucket(i, n=60, loaded=6, dv=0.0, lost=0.5, rest=500.0):
    return [T0 + i * STEP, n, loaded, dv, lost, rest]


def healthy(days: int) -> Signals:
    """Steady signals with a little noise, one row every 10 minutes."""
    n = days * 144
    rng = np.random.default_rng(0)
    x = np.column_stack([rng.normal(m, s, n) for m, s in ((0.1, 0.02), (1.5, 0.2), (0.0, 0.02))])
    return Signals(T0 + STEP * np.arange(1, n + 1), x)


def test_signals_cover_the_hour_that_ends_at_their_time():
    s = hourly(np.array([bucket(i, dv=3.0 if i == 5 else 0.0) for i in range(12)]))
    at = {int((t - T0) / STEP): v for t, v in zip(s.time, s.values, strict=True)}
    load, leak, dryer = at[6]
    assert load == pytest.approx(0.1) and leak == pytest.approx(1.0)  # 3 bar in 3000 s
    assert at[5][2] == 0 and dryer == pytest.approx(3 / 36)  # bucket 5 counts once it is over
    assert at[12][2] == 0  # and drops out an hour later


def test_a_signal_without_enough_to_measure_is_unknown_not_zero():
    running = hourly(np.array([bucket(i, loaded=60, lost=0, rest=0) for i in range(6)]))
    assert running.values[-1][0] == 1 and np.isnan(running.values[-1][1])
    resting = hourly(np.array([bucket(i, loaded=0) for i in range(6)]))
    assert np.isnan(resting.values[-1][2])
    # 60 readings before a gap do not describe the hour after it
    gap = hourly(np.array([bucket(0)] + [bucket(i) for i in range(20, 23)]))
    assert [int((t - T0) / STEP) for t in gap.time] == [23]


def test_scores_never_use_the_future():
    s = healthy(40)
    before = score(s)
    changed = Signals(s.time, s.values.copy())
    cut = T0 + 35 * DAY
    changed.values[s.time > cut] += 100
    after = score(changed)
    past = s.time <= cut
    np.testing.assert_array_equal(before.score[past], after.score[past])


def test_the_first_four_weeks_are_not_scored():
    s = score(healthy(40))
    assert np.isnan(s.score[s.time <= T0 + 27 * DAY]).all()
    assert np.isfinite(s.score[s.time > T0 + 28 * DAY]).all()


def test_a_few_faulty_days_do_not_become_normal():
    s = healthy(40)
    s.values[(s.time > T0 + 20 * DAY) & (s.time <= T0 + 25 * DAY), 2] = 2.0
    s.values[-1, 2] = 2.0
    assert score(s).score[-1, 2] > 20


def test_episodes_join_alarms_up_to_six_hours_apart():
    h = 3600.0
    assert episodes(np.array([0, h, 7 * h, 13.5 * h])) == [(0, 7 * h), (13.5 * h, 13.5 * h)]
    assert episodes(np.array([])) == []


def test_the_threshold_is_the_lowest_that_keeps_the_budget():
    t = np.arange(5) * float(DAY)
    v = np.array([1.0, 9.0, 3.0, 7.0, np.nan])
    assert threshold(t, v, 0) == 9 and threshold(t, v, 1) == 7 and threshold(t, v, 2) == 3


def test_constant_alarms_do_not_pass_as_one_cheap_episode():
    t = np.arange(0, 2 * DAY, STEP, dtype=float)
    v = np.ones(len(t))
    v[[0, 100, 200]] = 5, 6, 7
    assert threshold(t, v, 1) == 6  # level 0.9 would give one endless episode


def test_tuning_ignores_everything_after_the_cut():
    s = score(healthy(60))
    cut = T0 + 50 * DAY
    limits = tune(s, cut, 1.0)
    s.score[s.time > cut] = 1000
    assert tune(s, cut, 1.0) == limits


def test_an_alert_names_the_signal_that_fired_first_and_its_evidence():
    t = T0 + STEP * np.arange(1, 6)
    values = np.full((5, 3), 1.0)
    z = np.zeros((5, 3))
    z[1:, 1] = [6, 9, 7, 6]
    z[3:, 0] = 8
    values[2, 1] = 6.4
    [a] = alerts(Scores(t, values, np.full((5, 3), 1.5), z), NO_LIMITS)
    assert (a.starts, a.ends, a.first_signal) == (t[1], t[4], "leak")
    leak = a.evidence["leak"]
    assert (leak["peak"], leak["usual"], leak["score"], leak["peak_at"]) == (6.4, 1.5, 9, t[2])
    assert "dryer" not in a.evidence


def test_failures_and_false_alarms_are_counted_from_the_reports():
    start = datetime(2020, 4, 18)
    report = FailureReport(1, start, start + timedelta(hours=5), "air leak", "", None)
    later = FailureReport(2, start + timedelta(days=9), start + timedelta(days=9), "", "", None)
    t = np.arange(T0, T0 + 100 * DAY, STEP)
    z = np.zeros((len(t), 3))
    for hours, length in ((-60, 7), (-7.5, 3), (3, 1), (30, 1)):
        at = epoch(start) + hours * 3600
        z[(t >= at) & (t <= at + length * 3600), 1] = 9
    s = Scores(t, np.ones_like(z), np.ones_like(z), z)
    r = evaluate(alerts(s, NO_LIMITS), s, (report, later), since=T0 + 20 * DAY)
    assert [(o.failure, o.lead_hours) for o in r.outcomes] == [(1, 7.5), (2, None)]
    assert len(r.false_alarms) == 2 and len(r.long_false_alarms) == 1
    assert r.weeks == pytest.approx(80 / 7, abs=0.01)
    text = render("x", r)
    assert "failure 1: alert 7.5 h before" in text and "failure 2: missed" in text


def test_a_lead_is_capped_at_the_horizon():
    start = datetime(2020, 4, 18)
    report = FailureReport(1, start, start, "air leak", "", None)
    t = np.arange(epoch(start) - 5 * DAY, epoch(start), STEP)
    z = np.full((len(t), 3), 9.0)
    s = Scores(t, z, z, z)
    r = evaluate(alerts(s, NO_LIMITS), s, (report,), since=t[0] - 1)
    assert r.outcomes[0].lead_hours == 24 and not r.false_alarms
