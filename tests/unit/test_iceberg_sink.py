import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa

from ingestion.bridge import load_validator
from ingestion.replay import read_csv
from storage.iceberg.sink import first_occurrences, parse, to_arrow
from storage.iceberg.table import arrow_schema, schema, spec
from storage.timescale.sink import COLUMNS

SAMPLE = (
    Path(__file__).resolve().parents[2] / "sample-data" / "metropt3-2020-04-17T22-to-04-18T02.csv"
)
NOW = datetime(2026, 12, 17, 12, tzinfo=UTC)


class Msg:
    def __init__(self, value: bytes, offset: int, partition: int = 0) -> None:
        self._v, self._o, self._p = value, offset, partition

    def value(self):
        return self._v

    def offset(self):
        return self._o

    def partition(self):
        return self._p


def records(n: int) -> list[dict]:
    return [r.record for _, r in zip(range(n), read_csv(SAMPLE, "metropt3-apu"), strict=False)]


def test_the_iceberg_table_has_the_same_columns_as_timescaledb():
    assert schema().column_names == [*COLUMNS, "ingested_at"]
    assert [f.name for f in spec(schema()).fields] == ["asset_id", "month"]


def test_messages_become_an_arrow_table_with_exact_values_and_utc_times():
    recs = records(2)
    batch = to_arrow(
        [Msg(json.dumps(r).encode(), i + 40) for i, r in enumerate(recs)], load_validator(), NOW
    )
    t = batch.table
    assert t.schema == arrow_schema()
    first = t.slice(0, 1).to_pylist()[0]
    assert first["event_time"] == datetime(2020, 4, 17, 22, 0, tzinfo=UTC)
    assert first["tp2"] == recs[0]["tp2"]  # doubles kept exactly
    assert (first["kafka_offset"], first["ingested_at"]) == (40, NOW)
    assert batch.rejects == []


def test_off_contract_messages_are_counted_not_written():
    batch = to_arrow(
        [Msg(b"{nope", 1), Msg(json.dumps(records(1)[0]).encode(), 2)], load_validator(), NOW
    )
    assert batch.table.num_rows == 1
    assert batch.rejects[0][:2] == (0, 1) and batch.rejects[0][2].startswith("not JSON")


def test_an_empty_batch_is_still_a_valid_table():
    batch = to_arrow([], load_validator(), NOW)
    assert batch.table.num_rows == 0 and batch.table.schema == arrow_schema()


def test_repeats_within_a_batch_keep_the_first_copy():
    t = pa.table(
        {
            "asset_id": ["a", "a", "b", "a"],
            "source_row": [10, 20, 10, 10],
            "kafka_offset": [1, 2, 3, 4],
        }
    )
    assert first_occurrences(t)["kafka_offset"].to_pylist() == [1, 2, 3]


def test_cli_defaults():
    o = parse([])
    assert (o.group_id, o.namespace, o.table) == ("iceberg-sink", "telemetry", "readings")
    assert (o.max_rows, o.max_wait) == (100_000, 300.0)
