"""Signals and stored alerts against a real TimescaleDB. Needs ``docker compose up``."""

import os
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from detection.detector import Alert
from detection.features import hourly, read_buckets
from detection.run import main, record
from ingestion.replay import read_csv
from quality import values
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
    a = f"it-detect-{uuid.uuid4().hex[:8]}"
    yield a
    for table in ("telemetry.readings", "quality.suspect_intervals", "detection.alerts"):
        conn.execute(f"DELETE FROM {table} WHERE asset_id = %s", (a,))


def insert(conn, records: list[dict]) -> None:
    marks = ", ".join(["%s"] * len(COLUMNS))
    rows = [
        tuple(({"kafka_partition": 0, "kafka_offset": r["source_row"]} | r)[c] for c in COLUMNS)
        for r in records
    ]
    with conn.cursor() as cur:
        cur.executemany(
            f"INSERT INTO telemetry.readings ({', '.join(COLUMNS)}) VALUES ({marks})", rows
        )


def test_the_first_failure_shows_once_the_frozen_feed_is_left_out(conn, asset):
    insert(conn, [m.record for m in read_csv(SAMPLE, asset)])
    values.record(conn, values.run_checks(conn, asset=asset))
    s = hourly(read_buckets(conn, asset))
    # The feed came back at 00:18, so nothing can be said before that.
    assert s.time[0] >= datetime(2020, 4, 18, 0, 40, tzinfo=UTC).timestamp()
    load, leak, dryer = s.values[-1]
    assert load == 1 and leak != leak and dryer == pytest.approx(1.9, abs=0.05)


def test_the_leak_is_the_pressure_lost_at_rest(conn, asset):
    base = next(read_csv(SAMPLE, asset)).record
    t0 = datetime(2020, 4, 1, tzinfo=UTC)
    rows = []
    for i in range(360):  # one hour: 9 minutes of rest at 2 mbar/s, then 1 minute of load
        loaded = i % 60 >= 54
        rows.append(
            base
            | {
                "source_row": 30_000_000 + 10 * i,
                "event_time": t0 + timedelta(seconds=10 * i),
                "dv_electric": int(loaded),
                "dv_pressure": 0.5 if loaded else 0.0,
                "reservoirs": 10.0 if loaded else 9.5 - 0.02 * (i % 60),
            }
        )
    insert(conn, rows)
    load, leak, dryer = hourly(read_buckets(conn, asset)).values[-1]
    assert load == pytest.approx(0.1)
    assert leak == pytest.approx(2.0) and dryer == pytest.approx(0.5)


def test_recording_twice_replaces_the_alerts(conn, asset):
    t = datetime(2020, 7, 15, 7, tzinfo=UTC).timestamp()
    e = {"first_at": t, "peak_at": t, "peak": 12.0, "usual": 2.0, "score": 14.0, "threshold": 12.4}
    record(
        conn, asset, [Alert(t, t + 600, "leak", {"leak": e}), Alert(t + 9e4, t + 9e4, "leak", {})]
    )
    record(conn, asset, [Alert(t, t + 600, "leak", {"leak": e})])
    rows = conn.execute(
        "SELECT first_signal, evidence->'leak'->>'first_at' FROM detection.alerts "
        "WHERE asset_id = %s",
        (asset,),
    ).fetchall()
    assert rows == [("leak", "2020-07-15T07:00:00Z")]


def test_an_unknown_asset_is_an_error(conn, asset, capsys):
    assert main(["--asset", asset]) == 1
    assert "no readings" in capsys.readouterr().out
