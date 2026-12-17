"""Data-quality checks on the stored readings in TimescaleDB.

    python -m quality.check                        # all assets, all time
    python -m quality.check --asset metropt3-apu --since 2020-05-01 --json

Missing readings: every reading carries the row number it had at the source, and the source
numbers its rows in fixed steps (10 in the MetroPT-3 file; a sensor with its own counter would
count in ones). A jump larger than the step means readings were sent but never stored: the
pipeline lost them. This is the check that would have caught the broker dropping 6% of a replay.

Source gaps: a jump in time with no jump in row numbers means the machine recorded nothing,
for example while it was switched off. That is a fact about the source, reported but not failed.

Freshness (opt-in, for live operation): the newest reading must have been stored recently.

Limit: readings lost before the first or after the last stored one leave no hole to find.
Comparing with the publisher's own count closes that gap (`--expect`).

Exit code 1 if any check fails, so a scheduler or CI can act on it.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta

from storage.timescale.migrate import dsn

STEP = 10  # MetroPT-3 numbers its rows 0, 10, 20, ...
SOURCE_GAP = timedelta(minutes=1)
SHOW = 5  # largest holes / gaps listed per asset


@dataclass
class Hole:
    first_missing: int
    last_missing: int
    missing: int
    after: str  # event_time of the last reading before the hole
    before: str  # event_time of the first reading after it


@dataclass
class AssetReport:
    asset_id: str
    stored: int
    first_row: int
    last_row: int
    first_time: str
    last_time: str
    expected: int
    missing: int
    holes: int
    largest_holes: list[Hole] = field(default_factory=list)
    irregular_steps: int = 0
    source_gaps: int = 0
    source_gap_hours: float = 0.0
    longest_source_gaps: list[dict] = field(default_factory=list)
    newest_ingested: str = ""
    failures: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.failures


def _where(asset: str | None, since: datetime | None, until: datetime | None):
    clauses, params = [], {}
    if asset:
        clauses.append("asset_id = %(asset)s")
        params["asset"] = asset
    if since:
        clauses.append("event_time >= %(since)s")
        params["since"] = since
    if until:
        clauses.append("event_time < %(until)s")
        params["until"] = until
    return ("WHERE " + " AND ".join(clauses)) if clauses else "", params


def _utc(text: str) -> datetime:
    """A command-line time; without a zone it is UTC, like the readings."""
    t = datetime.fromisoformat(text)
    return t if t.tzinfo else t.replace(tzinfo=UTC)


def _n(count: int, word: str) -> str:
    return f"{count:,} {word}" + ("" if count == 1 else "s")


def _iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def run_checks(
    conn,
    asset: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    step: int = STEP,
    source_gap: timedelta = SOURCE_GAP,
    max_age: timedelta | None = None,
    expect: int | None = None,
) -> list[AssetReport]:
    where, params = _where(asset, since, until)
    params |= {"step": step, "gap": source_gap, "show": SHOW}
    # One pass over the rows: each reading next to the one after it, per asset.
    pairs = f"""
        WITH r AS (
            SELECT asset_id, source_row, event_time,
                   lead(source_row) OVER w AS next_row,
                   lead(event_time) OVER w AS next_time
            FROM telemetry.readings {where}
            WINDOW w AS (PARTITION BY asset_id ORDER BY source_row)
        )"""
    summary = conn.execute(
        pairs
        + """
        SELECT asset_id, count(*), min(source_row), max(source_row),
               min(event_time), max(event_time),
               coalesce(sum((next_row - source_row) / %(step)s - 1)
                        FILTER (WHERE next_row - source_row > %(step)s), 0),
               count(*) FILTER (WHERE next_row - source_row > %(step)s),
               count(*) FILTER (WHERE (next_row - source_row) %% %(step)s <> 0),
               count(*) FILTER (WHERE next_row - source_row = %(step)s
                                  AND next_time - event_time > %(gap)s),
               coalesce(extract(epoch FROM sum(next_time - event_time)
                        FILTER (WHERE next_row - source_row = %(step)s
                                  AND next_time - event_time > %(gap)s)) / 3600, 0)
        FROM r GROUP BY asset_id ORDER BY asset_id""",
        params,
    ).fetchall()
    holes = conn.execute(
        pairs
        + """, h AS (
            SELECT asset_id, source_row + %(step)s, next_row - %(step)s,
                   (next_row - source_row) / %(step)s - 1 AS missing, event_time, next_time,
                   row_number() OVER (PARTITION BY asset_id
                                      ORDER BY next_row - source_row DESC, source_row) AS n
            FROM r WHERE next_row - source_row > %(step)s)
        SELECT * FROM h WHERE n <= %(show)s ORDER BY asset_id, n""",
        params,
    ).fetchall()
    gaps = conn.execute(
        pairs
        + """, g AS (
            SELECT asset_id, event_time, next_time,
                   row_number() OVER (PARTITION BY asset_id
                                      ORDER BY next_time - event_time DESC) AS n
            FROM r WHERE next_row - source_row = %(step)s AND next_time - event_time > %(gap)s)
        SELECT asset_id, event_time, next_time FROM g WHERE n <= %(show)s ORDER BY asset_id, n""",
        params,
    ).fetchall()
    fresh = dict(
        conn.execute(
            f"SELECT asset_id, max(ingested_at) FROM telemetry.readings {where} GROUP BY 1",
            params,
        ).fetchall()
    )

    reports = []
    for a, stored, r0, r1, t0, t1, missing, n_holes, irregular, n_gaps, gap_h in summary:
        rep = AssetReport(
            asset_id=a,
            stored=stored,
            first_row=r0,
            last_row=r1,
            first_time=_iso(t0),
            last_time=_iso(t1),
            expected=(r1 - r0) // step + 1,
            missing=int(missing),
            holes=n_holes,
            irregular_steps=irregular,
            source_gaps=n_gaps,
            source_gap_hours=round(float(gap_h), 1),
            newest_ingested=_iso(fresh[a]),
        )
        rep.largest_holes = [
            Hole(int(f), int(last), int(m), _iso(t), _iso(nt))
            for (ha, f, last, m, t, nt, _n) in holes
            if ha == a
        ]
        rep.longest_source_gaps = [
            {"from": _iso(t), "to": _iso(nt), "hours": round((nt - t).total_seconds() / 3600, 1)}
            for (ga, t, nt) in gaps
            if ga == a
        ]
        if rep.missing:
            rep.failures.append(f"{_n(rep.missing, 'reading')} missing in {_n(rep.holes, 'hole')}")
        if rep.irregular_steps:
            rep.failures.append(f"{rep.irregular_steps} row-number steps not a multiple of {step}")
        if max_age is not None:
            age = datetime.now(fresh[a].tzinfo) - fresh[a]
            if age > max_age:
                rep.failures.append(f"newest reading stored {age} ago (limit {max_age})")
        if expect is not None and stored != expect:
            rep.failures.append(f"{_n(stored, 'reading')} stored, publisher sent {expect:,}")
        reports.append(rep)
    return reports


def render(reports: list[AssetReport]) -> str:
    if not reports:
        return "no readings in this window\n"
    out = []
    for r in reports:
        out.append(f"{r.asset_id}: {'PASS' if r.ok else 'FAIL'}")
        out.append(
            f"  {r.stored:,} readings, rows {r.first_row:,}..{r.last_row:,} "
            f"({r.first_time} to {r.last_time}); {r.expected:,} expected from row numbers"
        )
        if r.missing:
            out.append(f"  missing: {_n(r.missing, 'reading')} in {_n(r.holes, 'hole')}; largest:")
            for h in r.largest_holes:
                out.append(
                    f"    rows {h.first_missing:,}..{h.last_missing:,}: "
                    f"{_n(h.missing, 'reading')}, between {h.after} and {h.before}"
                )
        else:
            out.append("  missing: none")
        out.append(
            f"  source gaps (machine recorded nothing, not a failure): {r.source_gaps:,}, "
            f"{r.source_gap_hours:,} h in total"
        )
        for g in r.longest_source_gaps[:3]:
            out.append(f"    {g['from']} to {g['to']}: {g['hours']} h")
        for f in r.failures:
            out.append(f"  FAIL {f}")
    return "\n".join(out) + "\n"


def parse(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m quality.check", description=__doc__.split("\n")[0])
    p.add_argument("--dsn", default=dsn(), help="PostgreSQL URL (or set TIMESCALE_DSN)")
    p.add_argument("--asset")
    p.add_argument("--since", type=_utc, help="event time, UTC unless a zone is given")
    p.add_argument("--until", type=_utc, help="event time, UTC unless a zone is given")
    p.add_argument("--step", type=int, default=STEP, help="row-number step at the source")
    p.add_argument("--source-gap", type=float, default=SOURCE_GAP.total_seconds(), help="seconds")
    p.add_argument("--max-age", type=float, help="fail if the newest reading is older (seconds)")
    p.add_argument("--expect", type=int, help="readings the publisher sent (one asset)")
    p.add_argument("--json", action="store_true", help="machine-readable output")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    import psycopg

    a = parse(argv)
    with psycopg.connect(a.dsn) as conn:
        reports = run_checks(
            conn,
            asset=a.asset,
            since=a.since,
            until=a.until,
            step=a.step,
            source_gap=timedelta(seconds=a.source_gap),
            max_age=None if a.max_age is None else timedelta(seconds=a.max_age),
            expect=a.expect,
        )
    if a.json:
        print(json.dumps([asdict(r) | {"ok": r.ok} for r in reports], indent=2))
    else:
        sys.stdout.write(render(reports))
    return 0 if all(r.ok for r in reports) else 1


if __name__ == "__main__":
    sys.exit(main())
