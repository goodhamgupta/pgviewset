"""Tutorial 6: join each monthly total to its rolling average."""

from __future__ import annotations

from pgviewkit import MaterializedView, ViewKey
from pgviewkit.sql import ProgramSql

from .output_contracts import T06_OUTPUT_SCHEMA

VIEW_NAME = "t06_monthly_with_averages"

SQL = ProgramSql("""
SELECT
    "totals"."location",
    "totals"."report_year",
    "totals"."report_month",
    "totals"."monthly_total",
    "averages"."rolling_average"
FROM "t04_monthly_totals" AS "totals"
JOIN "t05_rolling_averages" AS "averages"
    ON "averages"."location" = "totals"."location"
    AND "averages"."report_year" = "totals"."report_year"
    AND "averages"."report_month" = "totals"."report_month"
""")

VIEW = MaterializedView(
    name=VIEW_NAME,
    query=SQL,
    key=ViewKey(("location", "report_year", "report_month")),
    output_schema=T06_OUTPUT_SCHEMA,
    description="Monthly totals and rolling averages joined on their common key.",
)

__all__ = ["SQL", "VIEW", "VIEW_NAME"]
