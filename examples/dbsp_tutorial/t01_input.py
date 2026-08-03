"""Tutorial 1: parse input and preserve its source order."""

from __future__ import annotations

from pgviewkit import MaterializedView
from pgviewkit.sql import ProgramSql

VIEW_NAME = "t01_input_records"

SQL = ProgramSql("""
SELECT
    "source_ordinal",
    "location",
    "report_date",
    CAST(
        TIMESTAMPDIFF(DAY, DATE '1970-01-01', "report_date")
        AS INTEGER
    ) AS "epoch_day",
    "daily_vaccinations"
FROM "vaccinations"
""")

VIEW = MaterializedView(
    name=VIEW_NAME,
    query=SQL,
    primary_key=("location", "report_date"),
    description="All source-ordered vaccination rows with DBSP epoch-day values.",
)

__all__ = ["SQL", "VIEW", "VIEW_NAME"]
