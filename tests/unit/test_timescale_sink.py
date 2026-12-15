import json
import re
from pathlib import Path

from ingestion.bridge import SCHEMA_PATH, load_validator
from ingestion.replay import read_csv
from storage.timescale.migrate import MIGRATIONS, pending_files
from storage.timescale.sink import COLUMNS, FROM_MESSAGE, parse, to_batch

SAMPLE = (
    Path(__file__).resolve().parents[2] / "sample-data" / "metropt3-2020-04-17T22-to-04-18T02.csv"
)


class Msg:
    def __init__(self, value: bytes, offset: int, partition: int = 0) -> None:
        self._v, self._o, self._p = value, offset, partition

    def value(self):
        return self._v

    def offset(self):
        return self._o

    def partition(self):
        return self._p

    def topic(self):
        return "telemetry.readings.v1"


def first_record() -> dict:
    return next(read_csv(SAMPLE, "metropt3-apu")).record


def test_every_contract_field_has_a_column_and_nothing_else():
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    assert set(FROM_MESSAGE) == set(schema["properties"])
    table = (MIGRATIONS / "001_readings.sql").read_text(encoding="utf-8")
    readings = table.split("CREATE TABLE telemetry.readings")[1].split(");")[0]
    declared = re.findall(
        r"^\s{4}([a-z_0-9]+)\s+(?:text|timestamptz|bigint|smallint|double|integer)", readings, re.M
    )
    assert set(declared) == {*COLUMNS, "ingested_at"}


def test_valid_messages_become_rows_in_column_order_with_lineage():
    record = first_record()
    batch = to_batch([Msg(json.dumps(record).encode(), offset=41, partition=2)], load_validator())
    [row] = batch.rows
    assert dict(zip(COLUMNS, row, strict=True)) == {
        **record,
        "kafka_partition": 2,
        "kafka_offset": 41,
    }
    assert batch.rejects == []


def test_off_contract_messages_become_rejects_not_rows():
    record = first_record()
    record["tp2"] = "high"
    batch = to_batch(
        [
            Msg(b"nope", 1),
            Msg(json.dumps(record).encode(), 2),
            Msg(json.dumps(first_record()).encode(), 3),
        ],
        load_validator(),
    )
    assert len(batch.rows) == 1
    assert [(r[2], r[4].split(":")[0]) for r in batch.rejects] == [(1, "not JSON"), (2, "tp2")]
    assert batch.rejects[0][3] == b"nope"  # the payload is kept as it arrived


def test_migrations_are_numbered_once_each():
    names = [p.name for p in pending_files()]
    assert names[0] == "001_readings.sql"
    assert len({n[:3] for n in names}) == len(names)


def test_cli_defaults():
    o = parse([])
    assert (o.topic, o.group_id, o.batch_size) == ("telemetry.readings.v1", "timescale-sink", 5000)
    assert o.dsn.startswith("postgresql://") and "127.0.0.1" in o.dsn
