"""The investigator against a real TimescaleDB. Needs ``docker compose up``."""

import json
import os
import re
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from dashboard.build import main as dashboard
from detection.detector import Alert
from detection.run import record
from evidence.records import load, operator_reports, synthetic_records
from investigation.run import main
from storage.timescale.migrate import dsn, migrate

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("IAP_STACK") != "1", reason="set IAP_STACK=1"),
]

FAULT = datetime(2020, 3, 31, 6, tzinfo=UTC)  # from here on: full load, air leaving by the dryer


@pytest.fixture(scope="module")
def conn():
    import psycopg

    migrate()
    with psycopg.connect(dsn(), autocommit=True) as c:
        load(c, operator_reports() + synthetic_records())  # load replaces everything
        yield c


@pytest.fixture(scope="module")
def asset(conn):
    a = f"it-investigate-{uuid.uuid4().hex[:8]}"
    conn.execute(
        """
        INSERT INTO telemetry.readings
        SELECT %(asset)s, t, extract(epoch FROM t)::bigint, 1, 0, 9, 9,
               CASE WHEN fault THEN 1.5 ELSE 0 END,
               CASE WHEN loaded THEN 10 ELSE 9.9 - 2 * (s - 360) / 1000.0 END,
               60 + (s %% 7), CASE WHEN loaded THEN 5.5 ELSE 0.04 END,
               (NOT loaded)::int, loaded::int, 0, 1, 0, 0, 1, 1, 0, 0, now()
        FROM (SELECT t, extract(epoch FROM t)::int %% 3600 AS s, t >= %(fault)s AS fault,
                     t >= %(fault)s OR extract(epoch FROM t)::int %% 3600 < 360 AS loaded
              FROM generate_series(%(fault)s - interval '30 days', %(fault)s + interval '5 h',
                                   interval '15 s') AS t) AS x""",
        {"asset": a, "fault": FAULT},
    )
    at = FAULT.timestamp() + 1800
    e = {"first_at": at, "peak_at": at, "peak": 1.5, "usual": 0.0, "score": 99.0, "threshold": 20.0}
    record(conn, a, [Alert(at, at + 4 * 3600, "dryer", {"dryer": e})])
    yield a
    for table in ("telemetry.readings", "detection.alerts", "investigation.results"):
        conn.execute(f"DELETE FROM {table} WHERE asset_id = %s", (a,))


def test_every_alert_is_answered_stored_once_and_becomes_urgent(conn, asset, capsys):
    for _ in range(2):  # a second run replaces the answers
        assert main(["--asset", asset, "--all", "--record"]) == 0
    assert "2020-03-31 06:30" in capsys.readouterr().out
    rows = conn.execute(
        "SELECT as_of, result FROM investigation.results WHERE asset_id = %s ORDER BY as_of",
        (asset,),
    ).fetchall()
    start = FAULT + timedelta(minutes=30)
    assert [r[0] - start for r in rows] == [timedelta(hours=h) for h in (0, 1, 2, 4)]
    assert rows[0][1]["urgency"] != "stop" and rows[-1][1]["urgency"] == "stop"
    assert rows[-1][1]["causes"][0]["cause"] == "air_loss_dryer"


def test_one_alert_is_explained_with_its_sources(asset, capsys):
    ask = ["--asset", asset, "--alert", "2020-03-31T06:30"]
    assert main([*ask, "--as-of", "2020-03-31T10:30"]) == 0
    out = capsys.readouterr().out
    assert "Take the unit out of service" in out and "[SIG-dryer, TIMELINE, MAN-03]" in out
    assert main(["--asset", asset, "--alert", "2020-03-31T07:30"]) == 1
    assert "no alert" in capsys.readouterr().err


def test_the_dashboard_holds_every_answer_and_every_source_it_cites(asset, tmp_path, capsys):
    out = tmp_path / "new" / "dashboard.html"
    assert dashboard(["--asset", asset, "--out", str(out)]) == 0
    text = re.search(r'id="data">(.*?)</script>', out.read_text(encoding="utf-8"), re.S).group(1)
    data = json.loads(text)
    assert data["failures"] == []  # the reports are about another machine
    [alert] = data["alerts"]
    assert [a["result"]["urgency"] for a in alert["ages"]][-1] == "stop"
    for age in alert["ages"]:
        shown = {"TIMELINE", *age["records"]}
        shown |= {i["id"] for k in ("signals", "data_quality", "episodes") for i in age[k]}
        r = age["result"]
        for item in [*r["causes"], r["urgency_reason"], *r["checks"]]:
            assert set(item["evidence"]) <= shown
        assert set(age["records"]) <= set(data["records"])
    assert dashboard(["--asset", "no-such-unit", "--out", str(out)]) == 1
    assert "detection.run --record" in capsys.readouterr().err
