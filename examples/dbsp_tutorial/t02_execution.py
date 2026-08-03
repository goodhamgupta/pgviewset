"""Tutorial 2: execute the computation and count all input records."""

from __future__ import annotations

from pgviewkit import MaterializedView
from pgviewkit.schema import (
    FelderaField,
    FelderaSqlType,
    FelderaType,
    OutputSchema,
)
from pgviewkit.sql import ProgramSql

VIEW_NAME = "t02_record_count"

SQL = ProgramSql("""
SELECT
    CAST(1 AS INTEGER) AS "metric_id",
    CAST(COUNT(*) AS BIGINT) AS "record_count"
FROM "vaccinations"
""")

OUTPUT_SCHEMA = OutputSchema(
    columns=(
        FelderaField(
            name="metric_id",
            case_sensitive=True,
            data_type=FelderaType.scalar(
                FelderaSqlType.INTEGER,
                nullable=False,
            ),
        ),
        FelderaField(
            name="record_count",
            case_sensitive=True,
            data_type=FelderaType.scalar(
                FelderaSqlType.BIGINT,
                nullable=False,
            ),
        ),
    )
)

VIEW = MaterializedView(
    name=VIEW_NAME,
    query=SQL,
    primary_key=("metric_id",),
    output_schema=OUTPUT_SCHEMA,
    description="Weighted input cardinality represented as one keyed row.",
)

__all__ = ["OUTPUT_SCHEMA", "SQL", "VIEW", "VIEW_NAME"]
