"""Value checks against a real TimescaleDB. Needs ``docker compose up``."""

import os
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from ingestion.replay import read_csv
from quality.values import main, record, run_checks
from storage.timescale.migrate import dsn, migrate
from storage.timescale.sink import COLUMNS

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("IAP_STACK") != "1", reason="set IAP_STACK=1"),
]

SAMPLE = (
    Path(__file__).resolve().parents[2] / "sample-data" / "metropt3-2020-04-17T22-to-04-18T02.csv"
)


@pytest.fixture
def conn():
    import psycopg

    migrate()
    with psycopg.connect(dsn(), autocommit=True) as c:
        yield c


@pytest.fixture
def asset(conn):
    a = f"it-values-{uuid.uuid4().hex[:8]}"
    yield a
    conn.execute("DELETE FROM telemetry.readings WHERE asset_id = %s", (a,))
    conn.execute("DELETE FROM quality.suspect_intervals WHERE asset_id = %s", (a,))


def insert(conn, records: list[dict]) -> None:
    cols = ", ".join(COLUMNS)
    marks = ", ".join(["%s"] * len(COLUMNS))
    rows = [
        tuple(({"kafka_partition": 0, "kafka_offset": r["source_row"]} | r)[c] for c in COLUMNS)
        for r in records
    ]
    with conn.cursor() as cur:
        cur.executemany(f"INSERT INTO telemetry.readings ({cols}) VALUES ({marks})", rows)


def sample(asset: str) -> list[dict]:
    return [m.record for m in read_csv(SAMPLE, asset)]


def test_the_real_sample_holds_the_end_of_a_frozen_feed(conn, asset):
    insert(conn, sample(asset))
    [r] = run_checks(conn, asset=asset)
    frozen = [f for f in r.findings if f.check == "frozen"]
    assert [(f.start, f.end) for f in frozen] == [("2020-04-17T22:00:00Z", "2020-04-18T00:18:07Z")]
    assert not r.ok
    assert not [f for f in r.findings if f.check == "range"]


def test_impossible_values_fail_and_are_recorded_once(conn, asset):
    rows = sample(asset)[-200:]  # after the frozen stretch: live readings
    rows[50] = rows[50] | {"tp2": 15.0}
    rows[60] = rows[60] | {"tp2": 13.5}
    rows[70] = rows[70] | {"oil_temperature": -40.0}
    insert(conn, rows)
    [r] = run_checks(conn, asset=asset)
    assert {(f.check, f.signal, f.readings) for f in r.findings} == {
        ("range", "tp2", 2),
        ("range", "oil_temperature", 1),
    }
    tp2 = next(f for f in r.findings if f.signal == "tp2")
    assert tp2.detail == "tp2 outside -0.5..12 bar: 2 readings, from 13.5 to 15"
    assert record(conn, [r]) == 2
    record(conn, [r])  # a second run updates, it does not add
    stored = conn.execute(
        "SELECT check_name, signal, severity FROM quality.suspect_intervals "
        "WHERE asset_id = %s ORDER BY signal",
        (asset,),
    ).fetchall()
    assert stored == [("range", "oil_temperature", "fail"), ("range", "tp2", "fail")]


def test_a_drifting_zero_fails(conn, asset):
    t0 = datetime(2020, 4, 18, 3, tzinfo=UTC)
    base = sample(asset)[-1]
    rest = [
        base
        | {
            "source_row": 20_000_000 + 10 * i,
            "event_time": t0 + timedelta(seconds=10 * i),
            "dv_electric": 0,
            "motor_current": 0.04,
            "tp2": 0.3,
            "oil_temperature": 60 + i / 100,  # still cooling: not frozen
        }
        for i in range(600)
    ]
    insert(conn, rest)
    [r] = run_checks(conn, asset=asset)
    [f] = r.findings
    assert (f.check, f.signal, f.readings) == ("tp2_zero", "tp2", 600)
    assert "+0.300 bar" in f.detail


def test_the_command_exits_1_on_failure_and_0_on_a_clean_window(conn, asset, capsys):
    insert(conn, sample(asset))
    assert main(["--asset", asset]) == 1
    assert "frozen: FAIL 1 stretch" in capsys.readouterr().out
    assert main(["--asset", asset, "--since", "2020-04-18T00:30"]) == 0
    assert f"{asset}: PASS" in capsys.readouterr().out
