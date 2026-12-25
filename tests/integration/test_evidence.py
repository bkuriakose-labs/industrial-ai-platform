"""Evidence packages against a real TimescaleDB. Needs ``docker compose up``."""

import json
import os
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from detection.detector import Alert
from detection.run import record
from evidence.package import build, citable, main
from evidence.records import load, operator_reports, search, synthetic_records
from storage.timescale.migrate import dsn, migrate

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("IAP_STACK") != "1", reason="set IAP_STACK=1"),
]

START = datetime(2020, 3, 1, tzinfo=UTC)
FIRST = START + timedelta(days=29, hours=6)  # a leak, two hours
SECOND = START + timedelta(days=30, hours=6)  # the same again: the alert under investigation


@pytest.fixture(scope="module")
def conn():
    import psycopg

    migrate()
    with psycopg.connect(dsn(), autocommit=True) as c:
        load(c, operator_reports() + synthetic_records())
        yield c


def add_readings(conn, asset: str, since: datetime, until: datetime) -> None:
    """One reading every 15 s: six minutes of load an hour, then pressure falling at rest.

    It falls at 2 mbar/s, and at 10 during the two leaks.
    """
    conn.execute(
        """
        INSERT INTO telemetry.readings
        SELECT %(asset)s, t, extract(epoch FROM t)::bigint, 1, 0, 9, 9, 0,
               CASE WHEN loaded THEN 10 ELSE 9.9 - rate * (s - 360) / 1000.0 END,
               60 + (s %% 7), CASE WHEN loaded THEN 5.5 ELSE 0.04 END,
               (NOT loaded)::int, loaded::int, 0, 1, 0, 0, 1, 1, 0, 0, now()
        FROM (SELECT t, extract(epoch FROM t)::int %% 3600 AS s,
                     extract(epoch FROM t)::int %% 3600 < 360 AS loaded,
                     CASE WHEN t BETWEEN %(a)s AND %(a)s + interval '2 h'
                            OR t BETWEEN %(b)s AND %(b)s + interval '2 h'
                          THEN 10 ELSE 2 END AS rate
              FROM generate_series(%(since)s::timestamptz, %(until)s::timestamptz,
                                   interval '15 s') AS t) AS x""",
        {"asset": asset, "since": since, "until": until, "a": FIRST, "b": SECOND},
    )


def alert(t: datetime, hours: float) -> Alert:
    at = t.timestamp()
    e = {
        "first_at": at,
        "peak_at": at,
        "peak": 10.0,
        "usual": 2.0,
        "score": 40.0,
        "threshold": 12.0,
    }
    return Alert(at, at + hours * 3600, "leak", {"leak": e})


@pytest.fixture(scope="module")
def asset(conn):
    a = f"it-evidence-{uuid.uuid4().hex[:8]}"
    add_readings(conn, a, START, SECOND + timedelta(hours=1))
    record(conn, a, [alert(FIRST + timedelta(hours=1), 1), alert(SECOND + timedelta(hours=1), 1)])
    yield a
    for table in ("telemetry.readings", "quality.suspect_intervals", "detection.alerts"):
        conn.execute(f"DELETE FROM {table} WHERE asset_id = %s", (a,))
    conn.execute("DELETE FROM evidence.records WHERE asset_id = %s", (a,))


def test_a_package_holds_the_leak_and_the_episode_like_it(conn, asset):
    p = build(conn, asset, SECOND + timedelta(hours=1))
    leak = next(s for s in p["signals"] if s["id"] == "SIG-leak")
    assert leak["now"] == pytest.approx(10, abs=0.1) and leak["usual"] == pytest.approx(2, abs=0.1)
    assert leak["raised_the_alert"] and p["alert"]["raised_by"] == ["leak"]
    assert leak["measured_at"] == p["alert"]["as_of"]
    [e] = p["earlier_episodes"]
    assert e["similar"] and e["lasted_hours"] == 1.0 and e["outcome"] == "no failure report"
    records = {r["id"] for r in p["records"]}
    assert {"MAN-02", "PRT-03"} <= records
    assert not records & {"MAN-03", "PRT-01"}  # dryer records do not explain a leak
    assert not any(i.startswith(("WO-", "REP-")) for i in records)  # another machine's history
    assert {"SIG-leak", "TIMELINE", "MAN-02", e["id"], p["alert"]["id"]} <= citable(p)


def test_nothing_after_the_moment_of_the_investigation_changes_the_package(conn, asset):
    at = SECOND + timedelta(hours=1)
    before = build(conn, asset, at)
    add_readings(conn, asset, at + timedelta(seconds=15), at + timedelta(days=2))
    conn.execute(
        """INSERT INTO evidence.records
               (record_id, kind, provenance, asset_id, known_from, title, body, signals)
           VALUES (%s, 'work_order', 'synthetic', %s, %s, 'Leak found', 'It was the hose.',
                   '{leak}')""",
        (f"WO-{asset}", asset, at + timedelta(days=1)),
    )
    conn.execute(
        """INSERT INTO quality.suspect_intervals
               (asset_id, check_name, signal, starts, ends, readings, severity, detail)
           VALUES (%s, 'frozen', '', %s, %s, 100, 'fail', 'later')""",
        (asset, at + timedelta(hours=3), at + timedelta(hours=4)),
    )
    assert build(conn, asset, at) == before
    later = build(conn, asset, at, at + timedelta(days=1, hours=1))
    assert f"WO-{asset}" in {r["id"] for r in later["records"]}


def test_search_finds_any_word_and_respects_time_and_kind(conn):
    asked = datetime(2020, 7, 15, tzinfo=UTC)
    found = search(conn, "metropt3-apu", asked, text="dryer exhaust noise", kinds=["manual"])
    assert found[0].record_id == "MAN-03"
    ids = {r.record_id for r in search(conn, "metropt3-apu", asked, limit=50)}
    assert {"REP-3", "WO-2071"} <= ids and not ids & {"REP-4", "WO-2102"}
    assert search(conn, "metropt3-apu", asked, text="the of") == []  # only stop words


def test_the_command_lists_alerts_and_rejects_unknown_ones(conn, asset, capsys):
    assert main(["--asset", asset, "--list"]) == 0
    assert "2020-03-31T07:00  leak" in capsys.readouterr().out
    assert main(["--asset", asset, "--alert", "2020-03-31T07:00"]) == 0
    assert json.loads(capsys.readouterr().out)["alert"]["id"] == "ALERT-20200331-0700"
    assert main(["--asset", asset, "--alert", "2020-03-31T08:00"]) == 1
    assert main(["--asset", asset, "--alert", "2020-03-31T07:00", "--as-of", "2020-03-30"]) == 1
