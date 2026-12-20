"""Written records for investigations: load them, and search them as of a moment in time.

    python -m evidence.records                     # load or refresh the records

Two provenances, never mixed up: the operator's four failure reports are real ("reported");
the manual, work orders and parts list are invented ("synthetic"). A record carries the moment
it became known, and a search never returns one from after the moment it is asked about.
"""

from __future__ import annotations

import json
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from ingestion.metropt.failures import FAILURES
from storage.timescale.migrate import dsn, migrate

ASSET = "metropt3-apu"
SOURCE = Path(__file__).resolve().parents[1] / "synthetic-data" / "records.json"


@dataclass(frozen=True)
class Record:
    record_id: str
    kind: str
    provenance: str
    asset_id: str | None
    known_from: datetime | None
    title: str
    body: str
    signals: tuple[str, ...] = ()


def operator_reports() -> list[Record]:
    """The real reports. Known once the failure was over, as reports are written afterwards."""
    out = []
    for f in FAILURES:
        fixed = f" Maintenance: {f.maintenance:%Y-%m-%d %H:%M}." if f.maintenance else ""
        body = (
            f"{f.failure.capitalize()}, {f.severity}. From {f.start:%Y-%m-%d %H:%M} to "
            f"{f.end:%Y-%m-%d %H:%M}."
        )
        # Maintenance comes after the report's end, so it is known only from then on.
        known = max(f.end, f.maintenance) if f.maintenance else f.end
        out.append(
            Record(
                f"REP-{f.number}",
                "operator_report",
                "reported",
                ASSET,
                known.replace(tzinfo=UTC),
                f"Failure report {f.number}",
                body + fixed,
            )
        )
    return out


def synthetic_records(source: Path = SOURCE) -> list[Record]:
    data = json.loads(source.read_text(encoding="utf-8"))
    if data.get("synthetic") is not True:
        raise ValueError(f"{source.name} must be marked as synthetic")
    out = []
    for kind, items in (
        ("manual", data["manual"]),
        ("work_order", data["work_orders"]),
        ("part", data["parts"]),
    ):
        for i in items:
            known = datetime.fromisoformat(i["date"]).replace(tzinfo=UTC) if "date" in i else None
            asset = data["asset_id"] if kind == "work_order" else None
            signals = tuple(i["signals"])
            out.append(
                Record(i["id"], kind, "synthetic", asset, known, i["title"], i["body"], signals)
            )
    return out


def load(conn, records: list[Record]) -> int:
    """Replace all records in one transaction."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("DELETE FROM evidence.records")
        cur.executemany(
            """INSERT INTO evidence.records
                   (record_id, kind, provenance, asset_id, known_from, title, body, signals)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
            [
                (
                    r.record_id,
                    r.kind,
                    r.provenance,
                    r.asset_id,
                    r.known_from,
                    r.title,
                    r.body,
                    list(r.signals),
                )
                for r in records
            ],
        )
    return len(records)


def search(
    conn,
    asset: str,
    as_of: datetime,
    text: str = "",
    signals: list[str] | None = None,
    kinds: list[str] | None = None,
    limit: int = 10,
) -> list[Record]:
    """Records known at `as_of` that match any word of `text` or any of `signals`.

    Best text match first, then the newest. With neither text nor signals, everything known.
    """
    rows = conn.execute(
        """
        WITH q AS (
            -- any word may match, not all of them
            SELECT replace(plainto_tsquery('english', %(text)s)::text, '&', '|')::tsquery AS query
        )
        SELECT record_id, kind, provenance, asset_id, known_from, title, body, signals
        FROM evidence.records, q
        WHERE (asset_id IS NULL OR asset_id = %(asset)s)
          AND (known_from IS NULL OR known_from <= %(as_of)s)
          AND (%(kinds)s::text[] IS NULL OR kind = ANY(%(kinds)s::text[]))
          AND ((%(text)s = '' AND cardinality(%(signals)s::text[]) = 0)
               OR search @@ query OR signals && %(signals)s::text[])
        ORDER BY ts_rank(search, query) DESC, known_from DESC NULLS LAST, record_id
        LIMIT %(limit)s""",
        {
            "asset": asset,
            "as_of": as_of,
            "text": text,
            "signals": signals or [],
            "kinds": kinds,
            "limit": limit,
        },
    ).fetchall()
    return [Record(*r[:7], tuple(r[7])) for r in rows]


def main() -> int:
    import psycopg

    migrate()
    with psycopg.connect(dsn()) as conn:
        n = load(conn, operator_reports() + synthetic_records())
    print(f"{n} records loaded")
    return 0


if __name__ == "__main__":
    sys.exit(main())
