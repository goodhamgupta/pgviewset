"""Tutorial 2: execute the computation and count all input records."""

from __future__ import annotations

from pgviewkit import MaterializedView, ViewKey
from pgviewkit.sql import ProgramSql

from .output_contracts import T02_OUTPUT_SCHEMA

VIEW_NAME = "t02_record_count"

SQL = ProgramSql("""
SELECT
    CAST(1 AS INTEGER) AS "metric_id",
    CAST(COUNT(*) AS BIGINT) AS "record_count"
FROM "vaccinations"
""")

OUTPUT_SCHEMA = T02_OUTPUT_SCHEMA

VIEW = MaterializedView(
    name=VIEW_NAME,
    query=SQL,
    key=ViewKey(("metric_id",)),
    output_schema=OUTPUT_SCHEMA,
    description="Weighted input cardinality represented as one keyed row.",
)

__all__ = ["OUTPUT_SCHEMA", "SQL", "VIEW", "VIEW_NAME"]
