"""Everything known about one alert at one moment, with an ID for every item.

    python -m evidence.package --list
    python -m evidence.package --alert 2020-07-15T07:00
    python -m evidence.package --alert 2020-07-15T07:00 --as-of 2020-07-15T12:00

`--as-of` defaults to the moment the alert fired. Nothing later is in the package: no readings,
no records, and not how the alert itself ended. Items are cited by ID, and each says where it
comes from: measured, reported (the operator) or synthetic (invented for this project).
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime, timedelta

import numpy as np

from detection.detector import DETECTOR, Scores, score
from detection.features import SIGNALS, UNITS, Signals, hourly, read_buckets
from evidence.records import ASSET, Record, search
from evidence.similar import peaks, rank
from ingestion.metropt.failures import FAILURES
from quality.check import _utc
from quality.values import FROZEN_READINGS
from storage.timescale.migrate import dsn

HOURS = 24
MATCHES = 5


class UnknownAlert(LookupError):
    pass


def _time(t: float) -> str:
    return datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _num(x: float) -> float | None:
    return round(float(x), 3) if np.isfinite(x) else None


def _values(row: np.ndarray) -> dict[str, float | None]:
    return {name: _num(v) for name, v in zip(SIGNALS, row, strict=True)}


def known_scores(buckets: np.ndarray, as_of: datetime) -> Scores:
    s = hourly(buckets)
    known = s.time <= as_of.timestamp()
    return score(Signals(s.time[known], s.values[known]))


def outcome(asset: str, starts: float, ends: float, as_of: datetime) -> str:
    """What the operator's reports say about an earlier episode, if they were written by then."""
    for f in FAILURES if asset == ASSET else ():  # the reports cover one machine
        begin, end = f.start.replace(tzinfo=UTC), f.end.replace(tzinfo=UTC)
        if end <= as_of and starts <= end.timestamp() and ends >= begin.timestamp():
            return f"failure report REP-{f.number}"
    return "no failure report"


def record_item(r: Record) -> dict:
    return {
        "id": r.record_id,
        "provenance": r.provenance,
        "kind": r.kind,
        "date": r.known_from.strftime("%Y-%m-%d") if r.known_from else None,
        "signals": list(r.signals),
        "title": r.title,
        "body": r.body,
    }


def build(
    conn,
    asset: str,
    alert: datetime,
    as_of: datetime | None = None,
    buckets: np.ndarray | None = None,
) -> dict:
    """The evidence package for the alert that started at `alert`.

    `buckets` saves reading the history again when building many packages.
    """
    rows = conn.execute(
        "SELECT starts, ends, evidence FROM detection.alerts "
        "WHERE asset_id = %s AND detector = %s ORDER BY starts",
        (asset, DETECTOR),
    ).fetchall()
    current = next((r for r in rows if r[0] == alert), None)
    if current is None:
        raise UnknownAlert(f"no alert for {asset} starts at {alert.isoformat()}")
    as_of = as_of or alert
    if as_of < alert:
        raise ValueError("as_of is before the alert")
    start, now = alert.timestamp(), as_of.timestamp()
    s = known_scores(read_buckets(conn, asset) if buckets is None else buckets, as_of)

    fired = {
        name: e for name, e in current[2].items() if datetime.fromisoformat(e["first_at"]) <= as_of
    }
    top, value = peaks(s, start, now)
    last = int(np.flatnonzero(s.time <= now)[-1])
    signals = [
        {
            "id": f"SIG-{name}",
            "provenance": "measured",
            "signal": name,
            "unit": UNITS[name],
            "now": _num(s.values[last, j]),
            # The latest reading can be older than as_of when data stopped arriving.
            "measured_at": _time(s.time[last]),
            "highest_since_alert": _num(value[j]),
            "usual": _num(s.usual[last, j]),
            "score": _num(top[j]),
            "raised_the_alert": name in fired,
            "threshold": fired[name]["threshold"] if name in fired else None,
        }
        for j, name in enumerate(SIGNALS)
    ]

    at = {float(t): v for t, v in zip(s.time, s.values, strict=True)}
    timeline = []
    for h in range(HOURS, -1, -1):
        t = now - 3600 * h
        row = at.get(t)
        timeline.append(
            {"hour_to": _time(t)} | (_values(row) if row is not None else {"no_data": True})
        )

    earlier = [(a.timestamp(), b.timestamp()) for a, b, _ in rows]
    matches = rank(s, start, now, earlier)[:MATCHES]
    episodes = [
        {
            "id": f"EP-{datetime.fromtimestamp(m.starts, UTC):%Y%m%d-%H%M}",
            "provenance": "measured",
            "started": _time(m.starts),
            "similar": m.similar,
            "distance": m.distance if np.isfinite(m.distance) else None,
            "same_point_in_that_episode": _values(m.values),
            "highest_overall": _values(peaks(s, m.starts, m.ends)[1]),
            "lasted_hours": round((m.ends - m.starts) / 3600, 1),
            "outcome": outcome(asset, m.starts, m.ends, as_of),
        }
        for m in matches
    ]

    since = as_of - timedelta(hours=HOURS)
    quality = []
    for begins, ends in conn.execute(
        # A frozen feed can be recognised only once it has repeated itself for five minutes.
        """SELECT starts, ends FROM quality.suspect_intervals
           WHERE asset_id = %s AND check_name = 'frozen' AND ends >= %s AND starts <= %s
           ORDER BY starts""",
        (asset, since, as_of - timedelta(seconds=10 * FROZEN_READINGS)),
    ):
        over = ends <= as_of
        quality.append(
            {
                "id": f"DQ-{begins:%Y%m%d-%H%M}",
                "provenance": "measured",
                "problem": "frozen feed: the sensors repeated their last values",
                "from": _time(begins.timestamp()),
                "to": _time(ends.timestamp()) if over else None,
            }
        )

    found = search(conn, asset, as_of, signals=list(fired), limit=20)
    reports = search(conn, asset, as_of, kinds=["operator_report"], limit=20)
    return {
        "asset_id": asset,
        "alert": {
            "id": f"ALERT-{alert:%Y%m%d-%H%M}",
            "detector": DETECTOR,
            "fired": _time(start),
            "as_of": _time(now),
            "raised_by": list(fired),
        },
        "signals": signals,
        "last_24_hours": {"id": "TIMELINE", "provenance": "measured", "hours": timeline},
        "data_quality": quality,
        "earlier_episodes": episodes,
        "records": [record_item(r) for r in reports + found],
    }


def citable(package: dict) -> set[str]:
    """Every ID a conclusion about this package may cite."""
    ids = {package["alert"]["id"], package["last_24_hours"]["id"]}
    for part in ("signals", "data_quality", "earlier_episodes", "records"):
        ids |= {item["id"] for item in package[part]}
    return ids


def parse(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="python -m evidence.package", description=__doc__.split("\n")[0]
    )
    p.add_argument("--dsn", default=dsn(), help="PostgreSQL URL (or set TIMESCALE_DSN)")
    p.add_argument("--asset", default=ASSET)
    what = p.add_mutually_exclusive_group(required=True)
    what.add_argument("--alert", type=_utc, help="when the alert fired, UTC")
    what.add_argument("--list", action="store_true", help="list the stored alerts")
    p.add_argument("--as-of", type=_utc, help="moment of the investigation (default: the alert)")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    import psycopg

    a = parse(argv)
    with psycopg.connect(a.dsn) as conn:
        if a.list:
            for starts, first in conn.execute(
                "SELECT starts, first_signal FROM detection.alerts "
                "WHERE asset_id = %s AND detector = %s ORDER BY starts",
                (a.asset, DETECTOR),
            ):
                print(f"{starts.astimezone(UTC):%Y-%m-%dT%H:%M}  {first}")
            return 0
        try:
            print(json.dumps(build(conn, a.asset, a.alert, a.as_of), indent=2))
        except (UnknownAlert, ValueError) as e:
            print(e, file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
