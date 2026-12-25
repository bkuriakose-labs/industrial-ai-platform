"""Write the dashboard: one HTML file with every alert, its signals, answer and evidence.

    python -m dashboard.build                            # writes build/dashboard.html

The file needs no server and makes no network requests. Run `python -m detection.run --record`
and `python -m evidence.records` first. The page shows each alert as it looked at a chosen
moment; what happened later is kept apart.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import numpy as np

from detection.detector import DETECTOR, Alert, score
from detection.evaluate import epoch, evaluate
from detection.features import BUCKET, SIGNALS, Signals, hourly, read_buckets
from detection.run import TUNE_UNTIL
from evidence.package import outcome
from evidence.records import ASSET
from ingestion.metropt.failures import FAILURES
from investigation.claude import path_for
from investigation.result import CAUSES, URGENCY, problems
from investigation.rules import INVESTIGATOR
from investigation.run import AGES, answers
from storage.timescale.migrate import dsn

PAGE = Path(__file__).with_name("page.html")
MARK = "__DATA__"
POLICY = "script-src 'unsafe-inline'"
# Cloudflare adds this script to pages it hosts; it reports to the site itself or to Cloudflare.
COUNTER = (
    " https://static.cloudflareinsights.com; connect-src 'self' https://cloudflareinsights.com"
)
AROUND = 24 * 3600  # seconds drawn on each side of an alert


def series(s: Signals, start: float) -> dict[str, list[float | None]]:
    """The signals around one alert on a fixed 10-minute grid, None where nothing was measured."""
    at = {float(t): v for t, v in zip(s.time, s.values, strict=True)}
    nothing = np.full(len(SIGNALS), np.nan)
    rows = [at.get(start + d, nothing) for d in range(-AROUND, AROUND + 1, BUCKET)]
    return {
        name: [round(float(r[j]), 3) if np.isfinite(r[j]) else None for r in rows]
        for j, name in enumerate(SIGNALS)
    }


def recorded(package: dict, start: datetime, hours: int) -> dict | None:
    """Claude's saved answer for this moment, if there is one. It must still fit the package."""
    target = path_for(start, hours)
    if not target.exists():
        return None
    saved = json.loads(target.read_text(encoding="utf-8"))
    if not saved["accepted"]:
        return None
    if wrong := problems(package, saved["result"]):
        raise ValueError(f"{target.name} no longer fits its evidence: {'; '.join(wrong)}")
    keep = ("investigator", "model", "recorded_at", "result")
    return {k: saved[k] for k in keep}


def collect(conn, asset: str) -> dict:
    buckets = read_buckets(conn, asset)
    signals = hourly(buckets)
    stored = conn.execute(
        "SELECT starts, ends, first_signal, evidence FROM detection.alerts "
        "WHERE asset_id = %s AND detector = %s ORDER BY starts",
        (asset, DETECTOR),
    ).fetchall()
    if not stored:
        raise LookupError(f"no alerts for {asset}; run python -m detection.run --record")
    tuned = TUNE_UNTIL.timestamp()
    failures = FAILURES if asset == ASSET else ()  # the reports cover one machine
    judged = evaluate(
        [Alert(a.timestamp(), b.timestamp(), first, e) for a, b, first, e in stored],
        score(signals),
        failures,
        tuned,
    )
    lead = {o.failure: o.lead_hours for o in judged.outcomes}

    records, shown = {}, []
    for start, end, steps in answers(conn, asset, buckets):
        ages = []
        for hours, package, result in steps:
            records |= {r["id"]: r for r in package["records"]}
            ages.append(
                {
                    "hours": hours,
                    "signals": package["signals"],
                    "data_quality": package["data_quality"],
                    "episodes": package["earlier_episodes"],
                    "records": [r["id"] for r in package["records"]],
                    "result": result,
                    "claude": recorded(package, start, hours),
                }
            )
        begins, ends = start.timestamp(), end.timestamp()
        hindsight = outcome(asset, begins, ends, datetime.max.replace(tzinfo=UTC))
        shown.append(
            {
                "id": f"ALERT-{start.astimezone(UTC):%Y%m%d-%H%M}",
                "starts": begins,
                "ends": ends,
                "tuning": begins <= tuned,
                "reported": hindsight.startswith("failure"),
                "outcome": hindsight,
                "series": series(signals, begins),
                "ages": ages,
            }
        )
    frozen = conn.execute(
        "SELECT starts, ends FROM quality.suspect_intervals "
        "WHERE asset_id = %s AND check_name = 'frozen' ORDER BY starts",
        (asset,),
    ).fetchall()
    return {
        "asset": asset,
        "detector": DETECTOR,
        "investigator": INVESTIGATOR,
        "from": float(signals.time[0]),
        "to": float(signals.time[-1]),
        "step": BUCKET,
        "around": AROUND,
        "hours": list(AGES),
        "causes": CAUSES,
        "urgency": URGENCY,
        "false_alarms": len(judged.false_alarms),
        "weeks": round(judged.weeks, 1),
        "failures": [
            {
                "number": f.number,
                "starts": epoch(f.start),
                "ends": epoch(f.end),
                "lead_hours": lead.get(f.number),
            }
            for f in failures
        ],
        "frozen": [[a.timestamp(), b.timestamp()] for a, b in frozen],
        "records": records,
        "alerts": shown,
    }


def render(data: dict, visit_counter: bool = False) -> str:
    """Put the data into the page. '<' is escaped, so no text can end the script element."""
    text = json.dumps(data, separators=(",", ":"), allow_nan=False).replace("<", "\\u003c")
    page = PAGE.read_text(encoding="utf-8")
    if page.count(MARK) != 1:
        raise ValueError(f"{PAGE.name} must contain {MARK} once")
    if visit_counter:
        if page.count(POLICY) != 1:
            raise ValueError(f"{PAGE.name} must contain its script policy once")
        page = page.replace(POLICY, POLICY + COUNTER)
    return page.replace(MARK, text)


def main(argv: list[str] | None = None) -> int:
    import psycopg

    p = argparse.ArgumentParser(
        prog="python -m dashboard.build", description=__doc__.split("\n")[0]
    )
    p.add_argument("--dsn", default=dsn(), help="PostgreSQL URL (or set TIMESCALE_DSN)")
    p.add_argument("--asset", default=ASSET)
    p.add_argument("--out", type=Path, default=Path("build/dashboard.html"))
    p.add_argument(
        "--visit-counter",
        action="store_true",
        help="for a copy hosted on Cloudflare: let its visit counter run",
    )
    a = p.parse_args(argv)
    with psycopg.connect(a.dsn) as conn:
        try:
            data = collect(conn, a.asset)
        except LookupError as e:
            print(e, file=sys.stderr)
            return 1
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(render(data, a.visit_counter), encoding="utf-8", newline="\n")
    print(f"{a.out}: {len(data['alerts'])} alerts, {a.out.stat().st_size / 1024:.0f} KB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
