"""Tutorial 5: three-month partitioned rolling average."""

from __future__ import annotations

from pgviewkit import MaterializedView, ViewKey
from pgviewkit.sql import ProgramSql

from .output_contracts import T05_OUTPUT_SCHEMA

VIEW_NAME = "t05_rolling_averages"

SQL = ProgramSql("""
WITH "windowed" AS (
    SELECT
        "location",
        "report_year",
        "report_month",
        SUM("monthly_total") OVER (
            PARTITION BY "location"
            ORDER BY ("report_year" * 12 + ("report_month" - 1))
            RANGE BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS "rolling_sum",
        COUNT(*) OVER (
            PARTITION BY "location"
            ORDER BY ("report_year" * 12 + ("report_month" - 1))
            RANGE BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS "rolling_count"
    FROM "t04_monthly_totals"
)
SELECT
    "location",
    "report_year",
    "report_month",
    CAST(
        FLOOR(
            CAST("rolling_sum" AS DECIMAL(38, 6))
            / CAST("rolling_count" AS DECIMAL(38, 6))
        )
        AS BIGINT
    ) AS "rolling_average"
FROM "windowed"
""")

VIEW = MaterializedView(
    name=VIEW_NAME,
    query=SQL,
    key=ViewKey(("location", "report_year", "report_month")),
    output_schema=T05_OUTPUT_SCHEMA,
    description=("Current month plus the two prior month ordinals, with exact integer truncation."),
)

__all__ = ["SQL", "VIEW", "VIEW_NAME"]
