"""Tutorial 3: filter the input stream to United Kingdom locations."""

from __future__ import annotations

from pgviewkit import MaterializedView
from pgviewkit.sql import ProgramSql

VIEW_NAME = "t03_uk_vaccinations"

SQL = ProgramSql("""
SELECT
    "location",
    "report_date",
    "daily_vaccinations",
    "source_ordinal"
FROM "vaccinations"
WHERE "location" IN ('England', 'Northern Ireland', 'Scotland', 'Wales')
""")

VIEW = MaterializedView(
    name=VIEW_NAME,
    query=SQL,
    primary_key=("location", "report_date"),
    description="The four UK location series selected by the DBSP tutorial.",
)

__all__ = ["SQL", "VIEW", "VIEW_NAME"]
