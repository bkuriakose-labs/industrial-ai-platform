import json

from investigation.claude import blind, unblind
from investigation.result import problems


def package():
    return {
        "asset_id": "metropt3-apu",
        "alert": {
            "id": "ALERT-20200715-0700",
            "as_of": "2020-07-15T09:00:00Z",
            "fired": "2020-07-15T07:00:00Z",
            "detector": "x",
            "raised_by": ["leak"],
        },
        "signals": [{"id": "SIG-leak", "provenance": "measured", "signal": "leak", "now": 7.0}],
        "last_24_hours": {
            "id": "TIMELINE",
            "provenance": "measured",
            "hours": [{"hour_to": "2020-07-15T08:00:00Z", "leak": 7.0}],
        },
        "data_quality": [
            {
                "id": "DQ-20200714-1000",
                "provenance": "measured",
                "from": "2020-07-14T10:00:00Z",
                "to": None,
            }
        ],
        "earlier_episodes": [
            {
                "id": "EP-20200302-1730",
                "provenance": "measured",
                "started": "2020-03-02T17:30:00Z",
                "outcome": "failure report REP-1",
            }
        ],
        "records": [
            {
                "id": "WO-2071",
                "kind": "work_order",
                "provenance": "synthetic",
                "date": "2020-06-24",
                "title": "Postponed",
                "body": "Moved to August. See WO-2003 from 2020-01-14 on metropt3-apu.",
            },
            {
                "id": "WO-2003",
                "kind": "work_order",
                "provenance": "synthetic",
                "date": "2020-01-14",
                "title": "Inspection",
                "body": "Drain valve stiff.",
            },
            {
                "id": "MAN-02",
                "kind": "manual",
                "provenance": "synthetic",
                "date": None,
                "title": "Leak",
                "body": "Check the gauge.",
            },
        ],
    }


def test_claude_sees_no_name_no_date_and_no_month():
    view, _ = blind(package())
    text = json.dumps(view)
    for clue in ("metropt", "2020", "2071", "2003", "August", "0715", "detector"):
        assert clue not in text, clue
    assert (
        view["alert"]["fired"] == "-2.0 h"
        and view["last_24_hours"]["hours"][0]["hour_to"] == "-1.0 h"
    )
    assert view["earlier_episodes"][0]["started"] == "-135 days"
    assert {r["id"] for r in view["records"]} == {"WO-1", "WO-2", "MAN-02"}
    assert "See WO-1 from -183 days" in text


def test_answers_are_checked_with_the_real_ids():
    p = package()
    view, back = blind(p)
    answer = {
        "causes": [
            {
                "cause": "air_loss_downstream",
                "confidence": "high",
                "reason": "Fast leak.",
                "evidence": ["SIG-leak", "EP-1", "WO-2", "MAN-02"],
            }
        ],
        "urgency": "inspect_24h",
        "urgency_reason": {"reason": "Leaking.", "evidence": ["TIMELINE", "DQ-1"]},
        "checks": [{"action": "Isolate the reservoirs.", "evidence": ["MAN-02"]}],
        "unknowns": ["What EP-1 found."],
    }
    real = unblind(answer, back)
    assert real["causes"][0]["evidence"] == ["SIG-leak", "EP-20200302-1730", "WO-2071", "MAN-02"]
    assert real["urgency_reason"]["evidence"] == ["TIMELINE", "DQ-20200714-1000"]
    assert problems(p, real) == []
    assert real["unknowns"] == ["What EP-20200302-1730 found."]
    answer["checks"][0]["evidence"] = ["WO-9"]
    assert problems(p, unblind(answer, back)) == ["cites WO-9, which is not in the package"]
