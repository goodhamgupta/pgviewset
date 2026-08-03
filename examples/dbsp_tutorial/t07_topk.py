"""Tutorial 7: deterministically select each location's top three months."""

from __future__ import annotations

from pgviewkit import MaterializedView, ViewKey
from pgviewkit.sql import ProgramSql

from .output_contracts import T07_OUTPUT_SCHEMA

VIEW_NAME = "t07_top_three_months"

# Feldera 0.324 does not support a multi-expression ORDER BY in a window.
# Packing the non-negative integer total and month ordinal into one DECIMAL
# preserves the required lexicographic order:
#     monthly_total DESC, report_year DESC, report_month DESC.
SQL = ProgramSql("""
WITH "ranked" AS (
    SELECT
        "location",
        "report_year",
        "report_month",
        "monthly_total",
        ROW_NUMBER() OVER (
            PARTITION BY "location"
            ORDER BY (
                CAST("monthly_total" AS DECIMAL(38, 0))
                * CAST(10000000 AS DECIMAL(38, 0))
                + CAST(
                    "report_year" * 12 + "report_month"
                    AS DECIMAL(38, 0)
                )
            ) DESC
        ) AS "top_rank"
    FROM "t04_monthly_totals"
)
SELECT
    "location",
    "report_year",
    "report_month",
    "monthly_total"
FROM "ranked"
WHERE "top_rank" <= 3
""")

VIEW = MaterializedView(
    name=VIEW_NAME,
    query=SQL,
    key=ViewKey(("location", "report_year", "report_month")),
    output_schema=T07_OUTPUT_SCHEMA,
    description=(
        "Top three monthly totals per location with latest year/month as deterministic ties."
    ),
)

__all__ = ["SQL", "VIEW", "VIEW_NAME"]
