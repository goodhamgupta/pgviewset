"""Tutorial 4: aggregate daily vaccination counts by location and month."""

from __future__ import annotations

from pgviewkit import MaterializedView, ViewKey
from pgviewkit.sql import ProgramSql

from .output_contracts import T04_OUTPUT_SCHEMA

VIEW_NAME = "t04_monthly_totals"

SQL = ProgramSql("""
SELECT
    "location",
    CAST(EXTRACT(YEAR FROM "report_date") AS INTEGER) AS "report_year",
    CAST(EXTRACT(MONTH FROM "report_date") AS INTEGER) AS "report_month",
    CAST(
        SUM(COALESCE("daily_vaccinations", CAST(0 AS BIGINT)))
        AS BIGINT
    ) AS "monthly_total"
FROM "vaccinations"
WHERE "location" IN ('England', 'Northern Ireland', 'Scotland', 'Wales')
GROUP BY
    "location",
    EXTRACT(YEAR FROM "report_date"),
    EXTRACT(MONTH FROM "report_date")
""")

VIEW = MaterializedView(
    name=VIEW_NAME,
    query=SQL,
    key=ViewKey(("location", "report_year", "report_month")),
    output_schema=T04_OUTPUT_SCHEMA,
    description="Monthly vaccination totals with missing daily values treated as zero.",
)

__all__ = ["SQL", "VIEW", "VIEW_NAME"]
