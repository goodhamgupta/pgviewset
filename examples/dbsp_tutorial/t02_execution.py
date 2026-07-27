"""Tutorial 2: execute the computation and count all input records."""

from __future__ import annotations

from pgviewkit import MaterializedView

VIEW_NAME = "t02_record_count"

SQL = """
SELECT
    CAST(1 AS INTEGER) AS "metric_id",
    CAST(COUNT(*) AS BIGINT) AS "record_count"
FROM "vaccinations"
""".strip()

VIEW = MaterializedView(
    name=VIEW_NAME,
    query=SQL,
    primary_key=("metric_id",),
    description="Weighted input cardinality represented as one keyed row.",
)

__all__ = ["SQL", "VIEW", "VIEW_NAME"]
