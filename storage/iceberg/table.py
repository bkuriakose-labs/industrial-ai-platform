"""The Iceberg history table: where it lives, and its schema.

Catalog: PyIceberg's SQL catalog, kept in the Postgres the stack already runs, so there is no
extra catalog service. Data: Parquet files in S3-compatible storage (RustFS locally; the same
code targets AWS S3). Settings come from environment variables with local defaults.
"""

from __future__ import annotations

import contextlib
import os

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import IdentityTransform, MonthTransform
from pyiceberg.types import (
    DoubleType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

from storage.timescale.sink import SIGNALS

NAMESPACE = "telemetry"
TABLE = "readings"
ANALOG = SIGNALS[:7]
DIGITAL = SIGNALS[7:]


def catalog(name: str = "iap") -> SqlCatalog:
    env = os.environ.get
    return SqlCatalog(
        name,
        **{
            "uri": env(
                "ICEBERG_CATALOG_URI",
                "postgresql+psycopg://iap:iap-local-only@127.0.0.1:5432/iap",
            ),
            "warehouse": env("ICEBERG_WAREHOUSE", "s3://warehouse/"),
            "s3.endpoint": env("S3_ENDPOINT", "http://127.0.0.1:9000"),
            "s3.access-key-id": env("AWS_ACCESS_KEY_ID", "s3-local"),
            "s3.secret-access-key": env("AWS_SECRET_ACCESS_KEY", "s3-local-only"),
            "s3.region": env("AWS_REGION", "eu-west-1"),
            "s3.path-style-access": "true",
        },
    )


def schema() -> Schema:
    fields = [
        NestedField(1, "asset_id", StringType(), required=True),
        NestedField(2, "event_time", TimestamptzType(), required=True),
        NestedField(3, "source_row", LongType(), required=True),
        NestedField(4, "schema_version", IntegerType(), required=True),
    ]
    next_id = 5
    for name in ANALOG:
        fields.append(NestedField(next_id, name, DoubleType(), required=True))
        next_id += 1
    for name in DIGITAL:  # Iceberg has no small integers; int holds 0 or 1 fine
        fields.append(NestedField(next_id, name, IntegerType(), required=True))
        next_id += 1
    fields += [
        NestedField(next_id, "kafka_partition", IntegerType(), required=True),
        NestedField(next_id + 1, "kafka_offset", LongType(), required=True),
        NestedField(next_id + 2, "ingested_at", TimestamptzType(), required=True),
    ]
    return Schema(*fields)


def spec(s: Schema) -> PartitionSpec:
    # One machine-month per partition: about 260,000 readings, a few files of useful size.
    return PartitionSpec(
        PartitionField(s.find_field("asset_id").field_id, 1000, IdentityTransform(), "asset_id"),
        PartitionField(s.find_field("event_time").field_id, 1001, MonthTransform(), "month"),
    )


def sort_order(s: Schema) -> SortOrder:
    return SortOrder(SortField(source_id=s.find_field("event_time").field_id))


def arrow_schema() -> pa.Schema:
    return schema().as_arrow()


def load_or_create(cat: SqlCatalog, namespace: str = NAMESPACE, name: str = TABLE):
    try:
        return cat.load_table((namespace, name))
    except NoSuchTableError:
        pass
    with contextlib.suppress(NamespaceAlreadyExistsError):
        cat.create_namespace(namespace)
    s = schema()
    return cat.create_table(
        (namespace, name),
        schema=s,
        partition_spec=spec(s),
        sort_order=sort_order(s),
        properties={"write.parquet.compression-codec": "zstd"},
    )
