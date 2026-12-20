import copy

import pytest

from investigation.result import problems
from investigation.rules import investigate


def hour(load=0.1, leak=2.0, dryer=0.0):
    return {"hour_to": "t", "load": load, "leak": leak, "dryer": dryer}


def package(hours: list[dict], raised_by: str = "load") -> dict:
    """A package whose signals follow from the hours; usual is load 0.1, leak 2, dryer 0."""

    def signal(name, usual):
        seen = [h[name] for h in hours[-2:] if h.get(name) is not None]
        return {
            "id": f"SIG-{name}",
            "signal": name,
            "now": hours[-1].get(name),
            "highest_since_alert": max(seen, default=None),
            "usual": usual,
        }

    def record(i, kind, *signals):
        return {
            "id": i,
            "kind": kind,
            "provenance": "synthetic",
            "signals": list(signals),
            "title": i,
        }

    quiet = [hour() for _ in range(25 - len(hours))]
    return {
        "alert": {"id": "ALERT-1", "raised_by": [raised_by]},
        "signals": [signal("load", 0.1), signal("leak", 2.0), signal("dryer", 0.0)],
        "last_24_hours": {"id": "TIMELINE", "hours": quiet + hours},
        "data_quality": [],
        "earlier_episodes": [],
        "records": [
            record("MAN-02", "manual", "leak"),
            record("MAN-03", "manual", "dryer"),
            record("MAN-04", "manual", "load"),
            record("MAN-06", "manual", "load", "leak", "dryer"),
            record("PRT-01", "part", "dryer"),
        ],
    }


def solve(p: dict) -> dict:
    r = investigate(p)
    assert problems(p, r) == []
    return r


def test_pressure_in_the_dryer_line_at_full_load_means_stop():
    r = solve(package([hour(1.0, None, 1.5)] * 2))
    assert r["causes"][0]["cause"] == "air_loss_dryer"
    assert r["causes"][0]["confidence"] == "high"
    assert r["urgency"] == "stop" and "MAN-06" in r["urgency_reason"]["evidence"]
    assert ["PRT-01"] in [c["evidence"] for c in r["checks"]]


def test_one_hour_at_full_load_is_not_yet_a_reason_to_stop():
    r = solve(package([hour(), hour(1.0, None, 1.5)]))
    assert r["urgency"] == "inspect_24h"
    assert "has not stopped for the last hour" in r["urgency_reason"]["reason"]


def test_a_compressor_that_still_rests_is_said_to_keep_up():
    r = solve(package([hour(0.4, 8.0)] * 3))
    assert "stops between runs" in r["urgency_reason"]["reason"]


def test_a_leak_must_be_well_above_usual_for_hours_to_be_certain():
    long = solve(package([hour(leak=8.0)] * 3))
    assert (long["causes"][0]["cause"], long["causes"][0]["confidence"]) == (
        "air_loss_downstream",
        "high",
    )
    assert long["urgency"] == "inspect_24h"
    # Twice the usual rate is an ordinary day.
    mild = solve(package([hour(leak=4.5)] * 5))
    assert mild["causes"][0]["confidence"] == "low" and mild["urgency"] == "watch"


def test_an_answer_says_when_the_signal_has_eased():
    r = solve(package([hour(dryer=1.5), hour(dryer=0.0)]))
    assert r["urgency"] == "inspect_24h" and "eased" in r["urgency_reason"]["reason"]


def test_busy_without_lost_air_is_demand():
    r = solve(package([hour(load=0.8)] * 2))
    assert [c["cause"] for c in r["causes"]] == ["high_demand"] and r["urgency"] == "watch"


def test_nothing_unusual_is_not_explained_away():
    r = solve(package([hour()]))
    assert r["causes"][0]["cause"] == "insufficient_data" and r["checks"] == []


def test_a_day_with_large_holes_lowers_confidence():
    p = package([hour(leak=8.0)] * 3)
    for h in range(13):
        p["last_24_hours"]["hours"][h + 1] = {"hour_to": "t", "no_data": True}
    r = solve(p)
    assert r["causes"][0]["confidence"] == "medium"
    assert any("13 of the last 24" in u for u in r["unknowns"])


def test_a_gap_breaks_a_run_at_full_load():
    p = package([hour(1.0, None, 1.5), {"hour_to": "t", "no_data": True}, hour(1.0, None, 1.5)])
    assert solve(p)["urgency"] != "stop"


@pytest.mark.parametrize(
    ("change", "wrong"),
    [
        (lambda r: r["causes"][0]["evidence"].append("WO-9"), "WO-9, which is not in the package"),
        (lambda r: r["causes"][0].update(evidence=["MAN-03"]), "rests on no measurement"),
        (lambda r: r["causes"].append(copy.deepcopy(r["causes"][0])), "listed twice"),
        (lambda r: r["causes"][0].update(confidence="low"), "not ranked"),
        (lambda r: r["causes"][0].update(cause="sabotage"), "sabotage"),
        (lambda r: r["causes"][0].update(evidence=[]), "[]"),
    ],
)
def test_bad_answers_are_refused(change, wrong):
    p = package([hour(leak=8.0, dryer=1.5)] * 3)
    r = solve(p)
    assert len(r["causes"]) == 2
    change(r)
    assert any(wrong in x for x in problems(p, r))
