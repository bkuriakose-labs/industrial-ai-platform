"""Value checks on the stored readings: is each sensor still measuring?

    python -m quality.values                       # all assets, all time
    python -m quality.values --since 2020-08-01 --record --json

The gap check (quality.check) asks whether every reading arrived. This asks whether the values
in them can be believed. It looks for faults in the measurement, never in the machine: an air
leak changes pressures and valve signals, and finding that is anomaly detection's job, so the
signals that follow the machine's operation are left alone here.

Fails:
- range: an analogue value outside what the sensor can physically report;
- frozen: all seven analogue signals unchanged for 30 readings or more (5 minutes), which a
  running or cooling compressor cannot do; the feed repeats its last values;
- tp2_zero: TP2's daily median at rest (compressor off) away from zero, a calibration drift;
- tp3_vs_reservoirs: TP3 and Reservoirs measure nearly the same pressure; their daily median
  difference moving away from zero means one of them drifts.

Warns:
- status_shift: a status sensor (oil level, air-flow pulses) on for a very different share of a
  day than over the previous four weeks. That may be a dead sensor or a real change, such as
  low oil; a person has to look.

`--record` stores every finding in quality.suspect_intervals, so later stages can leave those
stretches out. Exit code 1 if any check fails.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta

from quality.check import _iso, _n, _utc, _where
from storage.timescale.migrate import dsn, migrate

ANALOGUE = ["tp2", "tp3", "h1", "dv_pressure", "reservoirs", "oil_temperature", "motor_current"]
# What each sensor can physically report, not what is normal. The 1.5 million MetroPT-3
# readings stay well inside: pressures -0.04 to 10.7 bar, oil 15 to 89 C, current 0 to 9.3 A.
LIMITS = {s: (-0.5, 12.0, "bar") for s in ANALOGUE[:5]} | {
    "oil_temperature": (-20.0, 120.0, "C"),
    "motor_current": (-0.5, 15.0, "A"),
}
FROZEN_READINGS = 30  # 5 minutes; elsewhere in MetroPT-3 a value set never repeats 3 times
ZERO_LIMIT = 0.1  # bar; TP2's daily median at rest stays within -0.018..-0.008
PAIR_LIMIT = 0.05  # bar; the daily median of TP3 - Reservoirs stays within -0.002..0.004
STATUS = ["oil_level", "caudal_impulses"]
SHIFT = 0.5  # change in the share of the day a status sensor is on
REFERENCE_DAYS = 28
MIN_REFERENCE_DAYS = 7
MIN_DAY_READINGS = 500  # a day with fewer is too thin to judge (a full day has about 8,600)
MIN_REST_READINGS = 100
SHOW = 5
CHECKS = ["range", "frozen", "tp2_zero", "tp3_vs_reservoirs", "status_shift"]


@dataclass
class Finding:
    check: str
    severity: str  # "fail" or "warn"
    signal: str  # "" when it covers every analogue signal
    start: str
    end: str
    readings: int
    detail: str


@dataclass
class Day:
    """One asset's UTC day, reduced to the numbers the daily checks need."""

    day: date
    first: datetime
    last: datetime
    readings: int
    rest_readings: int
    tp2_rest: float | None  # median TP2 with the compressor off
    pair: float  # median TP3 - Reservoirs
    status: dict[str, float]  # share of readings with the sensor on


@dataclass
class ValueReport:
    asset_id: str
    readings: int
    first_time: str
    last_time: str
    findings: list[Finding] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not any(f.severity == "fail" for f in self.findings)


# --- decisions, in plain Python -------------------------------------------------------------


def _merge(days: list[tuple[Day, float]]) -> list[list[tuple[Day, float]]]:
    """Group flagged days into runs of consecutive calendar days."""
    runs: list[list[tuple[Day, float]]] = []
    for d, v in sorted(days, key=lambda x: x[0].day):
        if runs and (d.day - runs[-1][-1][0].day).days == 1:
            runs[-1].append((d, v))
        else:
            runs.append([(d, v)])
    return runs


def _finding(check, severity, signal, run, detail) -> Finding:
    return Finding(
        check,
        severity,
        signal,
        _iso(run[0][0].first),
        _iso(run[-1][0].last),
        sum(d.readings for d, _ in run),
        detail,
    )


def drift_findings(days: list[Day]) -> list[Finding]:
    """TP2's zero and the TP3/Reservoirs difference, judged day by day."""
    out = []
    zero = [
        (d, d.tp2_rest)
        for d in days
        if d.tp2_rest is not None
        and d.rest_readings >= MIN_REST_READINGS
        and abs(d.tp2_rest) > ZERO_LIMIT
    ]
    for run in _merge(zero):
        worst = max((v for _, v in run), key=abs)
        out.append(
            _finding(
                "tp2_zero",
                "fail",
                "tp2",
                run,
                f"TP2 at rest reads {worst:+.3f} bar, not about 0 (limit {ZERO_LIMIT} bar)",
            )
        )
    pair = [
        (d, d.pair) for d in days if d.readings >= MIN_DAY_READINGS and abs(d.pair) > PAIR_LIMIT
    ]
    for run in _merge(pair):
        worst = max((v for _, v in run), key=abs)
        out.append(
            _finding(
                "tp3_vs_reservoirs",
                "fail",
                "",
                run,
                f"TP3 - Reservoirs is {worst:+.3f} bar, not about 0 (limit {PAIR_LIMIT} bar)",
            )
        )
    return out


def status_shifts(days: list[Day], since: date | None = None) -> list[Finding]:
    """Days a status sensor was on for a very different share than over the weeks before.

    The reference is the median over the previous four weeks, so a slow change is accepted
    and a sudden one stands out. Days already flagged stay out of the reference: otherwise a
    week of a dead sensor becomes the new normal and its recovery is reported as the change.
    Days before `since` serve only as reference.
    """
    full = {d.day: d for d in days if d.readings >= MIN_DAY_READINGS}
    out = []
    for signal in STATUS:
        flagged = []
        odd: set[date] = set()
        for d in sorted(full.values(), key=lambda x: x.day):
            before = [
                full[d.day - timedelta(days=i)].status[signal]
                for i in range(1, REFERENCE_DAYS + 1)
                if d.day - timedelta(days=i) in full and d.day - timedelta(days=i) not in odd
            ]
            if len(before) < MIN_REFERENCE_DAYS:
                continue
            usual = statistics.median(before)
            if abs(d.status[signal] - usual) > SHIFT:
                odd.add(d.day)
                if not since or d.day >= since:
                    flagged.append((d, usual))
        for run in _merge(flagged):
            share = sum(d.status[signal] * d.readings for d, _ in run) / sum(
                d.readings for d, _ in run
            )
            out.append(
                _finding(
                    "status_shift",
                    "warn",
                    signal,
                    run,
                    f"{signal} on {share:.0%} of the time, usually {run[0][1]:.0%}",
                )
            )
    return out


# --- measurements, in SQL ---------------------------------------------------------------------


def _ranges(conn, where, params) -> dict[str, list[Finding]]:
    parts = []
    for s, (lo, hi, _) in LIMITS.items():
        bad = f"({s} < {lo} OR {s} > {hi})"
        parts += [
            f"count(*) FILTER (WHERE {bad})",
            f"min(event_time) FILTER (WHERE {bad})",
            f"max(event_time) FILTER (WHERE {bad})",
            f"min({s}) FILTER (WHERE {bad})",
            f"max({s}) FILTER (WHERE {bad})",
        ]
    rows = conn.execute(
        f"SELECT asset_id, {', '.join(parts)} FROM telemetry.readings {where} GROUP BY 1", params
    ).fetchall()
    out: dict[str, list[Finding]] = {}
    for asset, *vals in rows:
        for i, (s, (lo, hi, unit)) in enumerate(LIMITS.items()):
            n, t0, t1, v0, v1 = vals[i * 5 : i * 5 + 5]
            if n:
                out.setdefault(asset, []).append(
                    Finding(
                        "range",
                        "fail",
                        s,
                        _iso(t0),
                        _iso(t1),
                        n,
                        f"{s} outside {lo:g}..{hi:g} {unit}: {_n(n, 'reading')}, "
                        f"from {v0:g} to {v1:g}",
                    )
                )
    return out


def _frozen(conn, where, params, min_run) -> dict[str, list[Finding]]:
    same = " AND ".join(f"{s} = lag({s}) OVER w" for s in ANALOGUE)
    rows = conn.execute(
        f"""
        WITH x AS (
            SELECT asset_id, source_row, event_time, ({same}) AS same
            FROM telemetry.readings {where}
            WINDOW w AS (PARTITION BY asset_id ORDER BY source_row)
        ), g AS (
            SELECT *, sum(CASE WHEN same THEN 0 ELSE 1 END)
                      OVER (PARTITION BY asset_id ORDER BY source_row) AS run
            FROM x
        )
        SELECT asset_id, count(*), min(event_time), max(event_time)
        FROM g GROUP BY asset_id, run HAVING count(*) >= %(min_run)s
        ORDER BY asset_id, min(source_row)""",
        params | {"min_run": min_run},
    ).fetchall()
    out: dict[str, list[Finding]] = {}
    for asset, n, t0, t1 in rows:
        hours = (t1 - t0).total_seconds() / 3600
        out.setdefault(asset, []).append(
            Finding(
                "frozen",
                "fail",
                "",
                _iso(t0),
                _iso(t1),
                n,
                f"all analogue signals unchanged for {_n(n, 'reading')} ({hours:.1f} h)",
            )
        )
    return out


def _days(conn, where, params, frozen: dict[str, list[Finding]]) -> dict[str, list[Day]]:
    """Daily profiles of the live readings: a frozen stretch says nothing about the sensors."""
    status = ", ".join(f"avg({s})::float8" for s in STATUS)
    stretches = [(a, f.start, f.end) for a, fs in frozen.items() for f in fs]
    live = """NOT EXISTS (
        SELECT 1 FROM unnest(%(f_asset)s::text[], %(f_start)s::timestamptz[],
                             %(f_end)s::timestamptz[]) AS f(asset_id, starts, ends)
        WHERE f.asset_id = r.asset_id AND r.event_time BETWEEN f.starts AND f.ends)"""
    where = f"{where} AND {live}" if where else f"WHERE {live}"
    params = params | {
        "f_asset": [s[0] for s in stretches],
        "f_start": [s[1] for s in stretches],
        "f_end": [s[2] for s in stretches],
    }
    rows = conn.execute(
        f"""
        SELECT asset_id, (event_time AT TIME ZONE 'UTC')::date, min(event_time), max(event_time),
               count(*),
               count(*) FILTER (WHERE dv_electric = 0 AND motor_current < 1),
               percentile_cont(0.5) WITHIN GROUP (ORDER BY tp2)
                   FILTER (WHERE dv_electric = 0 AND motor_current < 1),
               percentile_cont(0.5) WITHIN GROUP (ORDER BY tp3 - reservoirs),
               {status}
        FROM telemetry.readings r {where} GROUP BY 1, 2 ORDER BY 1, 2""",
        params,
    ).fetchall()
    out: dict[str, list[Day]] = {}
    for asset, day, t0, t1, n, n_rest, tp2_rest, pair, *rates in rows:
        out.setdefault(asset, []).append(
            Day(day, t0, t1, n, n_rest, tp2_rest, pair, dict(zip(STATUS, rates, strict=True)))
        )
    return out


def run_checks(
    conn,
    asset: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    min_frozen: int = FROZEN_READINGS,
) -> list[ValueReport]:
    where, params = _where(asset, since, until)
    summary = conn.execute(
        f"SELECT asset_id, count(*), min(event_time), max(event_time) "
        f"FROM telemetry.readings {where} GROUP BY 1 ORDER BY 1",
        params,
    ).fetchall()
    ranges = _ranges(conn, where, params)
    frozen = _frozen(conn, where, params, min_frozen)
    # The status check compares each day with the four weeks before it, so read those too.
    # Frozen stretches in those weeks matter too, so they are looked for over the same span.
    ref_since = since - timedelta(days=REFERENCE_DAYS) if since else None
    rwhere, rparams = _where(asset, ref_since, until)
    ref_frozen = _frozen(conn, rwhere, rparams, min_frozen) if since else frozen
    days = _days(conn, rwhere, rparams, ref_frozen)

    reports = []
    for a, n, t0, t1 in summary:
        in_window = [d for d in days.get(a, []) if not since or d.last >= since]
        rep = ValueReport(a, n, _iso(t0), _iso(t1))
        rep.findings = (
            ranges.get(a, [])
            + frozen.get(a, [])
            + drift_findings(in_window)
            + status_shifts(days.get(a, []), since.date() if since else None)
        )
        reports.append(rep)
    return reports


def record(conn, reports: list[ValueReport]) -> int:
    """Store the findings in quality.suspect_intervals; a repeat updates the stored row."""
    rows = [
        (r.asset_id, f.check, f.signal, f.start, f.end, f.readings, f.severity, f.detail)
        for r in reports
        for f in r.findings
    ]
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO quality.suspect_intervals
                   (asset_id, check_name, signal, starts, ends, readings, severity, detail)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (asset_id, check_name, signal, starts) DO UPDATE
               SET ends = excluded.ends, readings = excluded.readings,
                   severity = excluded.severity, detail = excluded.detail, found_at = now()""",
            rows,
        )
    return len(rows)


# --- report -----------------------------------------------------------------------------------

DESCRIBE = {
    "range": "values within physical limits",
    "frozen": "no frozen feed",
    "tp2_zero": "TP2 reads about 0 at rest",
    "tp3_vs_reservoirs": "TP3 and Reservoirs agree",
    "status_shift": "status sensors steady",
}


def render(reports: list[ValueReport]) -> str:
    if not reports:
        return "no readings in this window\n"
    out = []
    for r in reports:
        fails = sum(f.severity == "fail" for f in r.findings)
        warns = len(r.findings) - fails
        verdict = "PASS" if r.ok else "FAIL"
        extra = f" ({_n(warns, 'warning')})" if warns else ""
        out.append(f"{r.asset_id}: {verdict}{extra}")
        out.append(f"  {r.readings:,} readings ({r.first_time} to {r.last_time})")
        for check in CHECKS:
            found = [f for f in r.findings if f.check == check]
            if not found:
                out.append(f"  {check}: ok, {DESCRIBE[check]}")
                continue
            word = "FAIL" if found[0].severity == "fail" else "WARN"
            stretches = f"{len(found)} stretch" + ("" if len(found) == 1 else "es")
            out.append(
                f"  {check}: {word} {stretches}, {_n(sum(f.readings for f in found), 'reading')}"
            )
            for f in sorted(found, key=lambda f: -f.readings)[:SHOW]:
                out.append(f"    {f.start} to {f.end}: {f.detail}")
    return "\n".join(out) + "\n"


def parse(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m quality.values", description=__doc__.split("\n")[0])
    p.add_argument("--dsn", default=dsn(), help="PostgreSQL URL (or set TIMESCALE_DSN)")
    p.add_argument("--asset")
    p.add_argument("--since", type=_utc, help="event time, UTC unless a zone is given")
    p.add_argument("--until", type=_utc, help="event time, UTC unless a zone is given")
    p.add_argument("--record", action="store_true", help="store findings for later stages")
    p.add_argument("--json", action="store_true", help="machine-readable output")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    import psycopg

    a = parse(argv)
    if a.record:
        migrate(a.dsn)  # the findings table arrived in migration 002
    with psycopg.connect(a.dsn) as conn:
        reports = run_checks(conn, asset=a.asset, since=a.since, until=a.until)
        if a.record:
            record(conn, reports)
    if a.json:
        print(json.dumps([asdict(r) | {"ok": r.ok} for r in reports], indent=2))
    else:
        sys.stdout.write(render(reports))
    return 0 if all(r.ok for r in reports) else 1


if __name__ == "__main__":
    sys.exit(main())
