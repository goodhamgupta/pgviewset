"""Tutorial 8: cumulative vaccination totals joined to population."""

from __future__ import annotations

from pgviewkit import MaterializedView, ViewKey
from pgviewkit.sql import ProgramSql

from .output_contracts import T08_OUTPUT_SCHEMA

VIEW_NAME = "t08_vaccination_rates"

SQL = ProgramSql("""
WITH "running" AS (
    SELECT
        "location",
        "report_year",
        "report_month",
        CAST(
            SUM("monthly_total") OVER (
                PARTITION BY "location"
                ORDER BY ("report_year" * 12 + ("report_month" - 1))
                RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )
            AS BIGINT
        ) AS "cumulative_vaccinations"
    FROM "t04_monthly_totals"
)
SELECT
    "running"."location",
    "running"."report_year",
    "running"."report_month",
    "running"."cumulative_vaccinations",
    "populations"."population"
FROM "running"
JOIN "populations"
    ON "populations"."location" = "running"."location"
""")

VIEW = MaterializedView(
    name=VIEW_NAME,
    query=SQL,
    key=ViewKey(("location", "report_year", "report_month")),
    output_schema=T08_OUTPUT_SCHEMA,
    description="Cumulative monthly vaccinations joined to fixed population inputs.",
)

__all__ = ["SQL", "VIEW", "VIEW_NAME"]
