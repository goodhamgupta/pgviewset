"""Tutorial 3: filter the input stream to United Kingdom locations."""

from __future__ import annotations

from pgviewkit import MaterializedView, ViewKey
from pgviewkit.sql import ProgramSql

from .output_contracts import T03_OUTPUT_SCHEMA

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
    key=ViewKey(("location", "report_date")),
    output_schema=T03_OUTPUT_SCHEMA,
    description="The four UK location series selected by the DBSP tutorial.",
)

__all__ = ["SQL", "VIEW", "VIEW_NAME"]
