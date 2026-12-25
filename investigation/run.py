"""Investigate alerts from their evidence packages.

    python -m investigation.run --alert 2020-07-15T07:00
    python -m investigation.run --all --record            # every alert, at 0, 1, 2 and 4 hours

`--all` also prints the triage: how urgent each alert was judged to be, and when, next to
whether the operator reported a failure.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Iterator
from datetime import datetime, timedelta

from detection.detector import DETECTOR
from detection.features import read_buckets
from evidence.package import UnknownAlert, build, outcome
from evidence.records import ASSET
from investigation.result import CAUSES, URGENCY, problems
from investigation.rules import INVESTIGATOR, investigate
from quality.check import _utc
from storage.timescale.migrate import dsn, migrate

AGES = (0, 1, 2, 4)  # hours after the alert


def answer(package: dict) -> dict:
    result = investigate(package)
    if wrong := problems(package, result):
        raise ValueError(f"{package['alert']['id']}: " + "; ".join(wrong))
    return result


def answers(conn, asset: str, buckets) -> Iterator[tuple[datetime, datetime, list]]:
    """Every stored alert: (start, end, one (hours, package, answer) per age)."""
    stored = conn.execute(
        "SELECT starts, ends FROM detection.alerts "
        "WHERE asset_id = %s AND detector = %s ORDER BY starts",
        (asset, DETECTOR),
    ).fetchall()
    for start, end in stored:
        steps = []
        for h in AGES:
            package = build(conn, asset, start, start + timedelta(hours=h), buckets)
            steps.append((h, package, answer(package)))
        yield start, end, steps


def record(
    conn, asset: str, alert: datetime, as_of: datetime, result: dict, by: str = INVESTIGATOR
) -> None:
    conn.execute(
        """INSERT INTO investigation.results (asset_id, alert_starts, as_of, investigator, result)
           VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (asset_id, alert_starts, as_of, investigator)
           DO UPDATE SET result = excluded.result, created_at = now()""",
        (asset, alert, as_of, by, json.dumps(result)),
    )


def render(package: dict, r: dict) -> str:
    a = package["alert"]
    out = [f"{a['id']} as of {a['as_of']}", f"  {URGENCY[r['urgency']]}"]
    why = r["urgency_reason"]
    out.append(f"    {why['reason']} [{', '.join(why['evidence'])}]")
    for n, c in enumerate(r["causes"], 1):
        out.append(f"  {n}. {CAUSES[c['cause']]} ({c['confidence']} confidence)")
        out.append(f"    {c['reason']} [{', '.join(c['evidence'])}]")
    if r["checks"]:
        out.append("  Check:")
        out += [f"    {c['action']} [{', '.join(c['evidence'])}]" for c in r["checks"]]
    if r["unknowns"]:
        out.append("  Not known:")
        out += [f"    {u}" for u in r["unknowns"]]
    return "\n".join(out) + "\n"


def triage(rows: list[tuple[datetime, float, str, list[dict]]]) -> str:
    """One line per alert: (start, hours it lasted, outcome, an answer per age)."""
    out = ["alert             lasted  " + "".join(f"+{h} h          " for h in AGES) + "cause"]
    for start, hours, happened, answers in rows:
        cells = "".join(f"{r['urgency']:13}" for r in answers)
        out.append(
            f"{start:%Y-%m-%d %H:%M}  {hours:5.1f}  {cells}{answers[-1]['causes'][0]['cause']}"
            + (f"  <- {happened}" if happened.startswith("failure") else "")
        )
    return "\n".join(out) + "\n"


def parse(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="python -m investigation.run", description=__doc__.split("\n")[0]
    )
    p.add_argument("--dsn", default=dsn(), help="PostgreSQL URL (or set TIMESCALE_DSN)")
    p.add_argument("--asset", default=ASSET)
    what = p.add_mutually_exclusive_group(required=True)
    what.add_argument("--alert", type=_utc, help="when the alert fired, UTC")
    what.add_argument("--all", action="store_true", help="every stored alert")
    p.add_argument("--as-of", type=_utc, help="with --alert: moment of the investigation")
    p.add_argument("--record", action="store_true", help="store the answers")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    import psycopg

    a = parse(argv)
    if a.record:
        migrate(a.dsn)
    with psycopg.connect(a.dsn) as conn:
        if a.alert:
            try:
                package = build(conn, a.asset, a.alert, a.as_of)
            except (UnknownAlert, ValueError) as e:
                print(e, file=sys.stderr)
                return 1
            result = answer(package)
            if a.record:
                record(conn, a.asset, a.alert, a.as_of or a.alert, result)
            sys.stdout.write(render(package, result))
            return 0
        rows = []
        for start, end, steps in answers(conn, a.asset, read_buckets(conn, a.asset)):
            if a.record:
                for h, _, result in steps:
                    record(conn, a.asset, start, start + timedelta(hours=h), result)
            # Judged with hindsight, unlike everything the investigator saw.
            happened = outcome(
                a.asset, start.timestamp(), end.timestamp(), datetime.max.replace(tzinfo=end.tzinfo)
            )
            rows.append(
                (start, (end - start).total_seconds() / 3600, happened, [x[2] for x in steps])
            )
        sys.stdout.write(triage(rows))
    return 0


if __name__ == "__main__":
    sys.exit(main())
