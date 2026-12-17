"""Data-quality checks against a real TimescaleDB. Needs ``docker compose up``."""

import os
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from ingestion.replay import read_csv
from quality.check import main, run_checks
from storage.timescale.migrate import dsn, migrate
from storage.timescale.sink import COLUMNS

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("IAP_STACK") != "1", reason="set IAP_STACK=1"),
]

SAMPLE = (
    Path(__file__).resolve().parents[2] / "sample-data" / "metropt3-2020-04-17T22-to-04-18T02.csv"
)
START = datetime(2020, 4, 17, 22, tzinfo=UTC)


@pytest.fixture
def conn():
    import psycopg

    migrate()
    with psycopg.connect(dsn(), autocommit=True) as c:
        yield c


@pytest.fixture
def asset(conn):
    a = f"it-quality-{uuid.uuid4().hex[:8]}"
    yield a
    conn.execute("DELETE FROM telemetry.readings WHERE asset_id = %s", (a,))


def store(conn, asset: str, rows: list[int], two_hour_pause_after: int | None = None) -> None:
    """Readings with the given source rows, 10 s apart, optionally with a 2-hour pause."""
    base = next(read_csv(SAMPLE, asset)).record
    values = []
    for row in rows:
        t = START + timedelta(seconds=row)  # rows step by 10, so 10 s apart
        if two_hour_pause_after is not None and row > two_hour_pause_after:
            t += timedelta(hours=2)
        r = {**base, "source_row": row, "event_time": t, "kafka_partition": 0, "kafka_offset": row}
        values.append(tuple(r[c] for c in COLUMNS))
    cols = ", ".join(COLUMNS)
    marks = ", ".join(["%s"] * len(COLUMNS))
    with conn.cursor() as cur:
        cur.executemany(f"INSERT INTO telemetry.readings ({cols}) VALUES ({marks})", values)


def test_a_complete_history_passes_and_a_pause_is_not_a_loss(conn, asset):
    store(conn, asset, list(range(0, 1000, 10)), two_hour_pause_after=700)
    [r] = run_checks(conn, asset=asset)
    assert r.ok, r.failures
    assert (r.stored, r.expected, r.missing) == (100, 100, 0)
    assert r.source_gaps == 1 and r.source_gap_hours == 2.0
    assert r.longest_source_gaps[0]["from"] == "2020-04-17T22:11:40Z"


def test_lost_readings_are_found_counted_and_located(conn, asset):
    rows = [r for r in range(0, 1000, 10) if not 300 <= r <= 340 and r != 900]
    store(conn, asset, rows)
    [r] = run_checks(conn, asset=asset)
    assert not r.ok
    assert (r.stored, r.expected, r.missing, r.holes) == (94, 100, 6, 2)
    biggest = r.largest_holes[0]
    assert (biggest.first_missing, biggest.last_missing, biggest.missing) == (300, 340, 5)
    assert (biggest.after, biggest.before) == ("2020-04-17T22:04:50Z", "2020-04-17T22:05:50Z")
    assert r.source_gaps == 0  # a hole in row numbers is a loss, not a pause


def test_losses_at_the_edges_need_the_publishers_count(conn, asset):
    store(conn, asset, list(range(100, 1000, 10)))  # the first 10 never arrived
    [r] = run_checks(conn, asset=asset)
    assert r.ok  # nothing inside the stored range is missing
    [r] = run_checks(conn, asset=asset, expect=100)
    assert r.failures == ["90 readings stored, publisher sent 100"]


def test_freshness_fails_when_nothing_new_was_stored(conn, asset):
    store(conn, asset, [0, 10])
    [r] = run_checks(conn, asset=asset, max_age=timedelta(hours=1))
    assert r.ok
    [r] = run_checks(conn, asset=asset, max_age=timedelta(0))
    assert r.failures[0].startswith("newest reading stored")


def test_the_command_exits_1_on_failure(conn, asset, capsys):
    store(conn, asset, [0, 10, 30])
    assert main(["--asset", asset]) == 1
    assert "FAIL 1 reading missing in 1 hole" in capsys.readouterr().out
    assert main(["--asset", asset, "--until", "2020-04-17T22:00:20"]) == 0
