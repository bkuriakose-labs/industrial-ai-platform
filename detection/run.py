"""Find anomalies in the stored readings, and score them against the failure reports.

    python -m detection.run                        # detect, score, print the report
    python -m detection.run --record               # also store the alerts in detection.alerts
    python -m detection.run --compare              # isolation forest on the same signals

The value checks run first and their findings are stored, so that frozen stretches are always
left out. Thresholds are set on the weeks before --tune-until, in which no failure was
reported, and the result is measured only on what comes after.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime

from detection.detector import DETECTOR, Alert, alerts, score, tune
from detection.evaluate import Result, evaluate, forest_alerts
from detection.features import SIGNALS, UNITS, hourly, read_buckets
from ingestion.metropt.failures import FAILURES
from quality import values
from quality.check import _utc
from storage.timescale.migrate import dsn, migrate

ASSET = "metropt3-apu"
TUNE_UNTIL = datetime(2020, 4, 17, tzinfo=UTC)  # the day before the first reported failure
ALARMS_PER_WEEK = 1.0


def _time(t: float) -> str:
    return datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def record(conn, asset: str, found: list[Alert]) -> None:
    """Replace this detector's alerts for the asset, in one transaction."""
    rows = []
    for a in found:
        evidence = {
            name: e | {"first_at": _time(e["first_at"]), "peak_at": _time(e["peak_at"])}
            for name, e in a.evidence.items()
        }
        rows.append(
            (asset, DETECTOR, _time(a.starts), _time(a.ends), a.first_signal, json.dumps(evidence))
        )
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            "DELETE FROM detection.alerts WHERE asset_id = %s AND detector = %s", (asset, DETECTOR)
        )
        cur.executemany(
            """INSERT INTO detection.alerts
                   (asset_id, detector, starts, ends, first_signal, evidence)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            rows,
        )


def render(name: str, r: Result, list_alarms: bool = True) -> str:
    out = [f"{name}, measured over {r.weeks:.1f} weeks"]
    for o in r.outcomes:
        if o.lead_hours is None:
            out.append(f"  failure {o.failure}: missed")
        else:
            if o.lead_hours == 0:
                when = "at"
            else:
                side = "before" if o.lead_hours > 0 else "after"
                when = f"{abs(o.lead_hours):.1f} h {side}"
            out.append(f"  failure {o.failure}: alert {when} the reported start ({o.first_signal})")
    out.append(
        f"  false alarms: {len(r.false_alarms)}, {r.per_week:.2f} a week; "
        f"{len(r.long_false_alarms)} of them last 6 hours or more"
    )
    if list_alarms:
        for a in r.false_alarms:
            peaks = ", ".join(
                f"{s} {e['peak']:g} (usually {e['usual']:g}) {UNITS[s]}"
                for s, e in a.evidence.items()
            )
            hours = (a.ends - a.starts) / 3600
            out.append(f"    {_time(a.starts)}, {hours:.1f} h: {peaks}")
    return "\n".join(out) + "\n"


def parse(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m detection.run", description=__doc__.split("\n")[0])
    p.add_argument("--dsn", default=dsn(), help="PostgreSQL URL (or set TIMESCALE_DSN)")
    p.add_argument("--asset", default=ASSET)
    p.add_argument("--tune-until", type=_utc, default=TUNE_UNTIL)
    p.add_argument("--alarms-per-week", type=float, default=ALARMS_PER_WEEK)
    p.add_argument("--record", action="store_true", help="store the alerts")
    p.add_argument("--compare", action="store_true", help="also score an isolation forest")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    import psycopg

    a = parse(argv)
    migrate(a.dsn)
    until = a.tune_until.timestamp()
    with psycopg.connect(a.dsn) as conn:
        values.record(conn, values.run_checks(conn, asset=a.asset))
        signals = hourly(read_buckets(conn, a.asset))
        if not len(signals.time):
            print(f"no readings for {a.asset}")
            return 1
        s = score(signals)
        limits = tune(s, until, a.alarms_per_week)
        found = alerts(s, limits)
        if a.record:
            record(conn, a.asset, found)
    sys.stdout.write(
        "thresholds: " + ", ".join(f"{name} {limits[name]:.1f}" for name in SIGNALS) + "\n"
    )
    sys.stdout.write(render(DETECTOR, evaluate(found, s, FAILURES, until)))
    if a.compare:
        other = forest_alerts(s, until, a.alarms_per_week)
        sys.stdout.write(render("isolation forest", evaluate(other, s, FAILURES, until), False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
