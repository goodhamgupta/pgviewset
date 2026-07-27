"""Stable names and values shared by the tutorial examples."""

from __future__ import annotations

from pathlib import Path

TUTORIAL_DIRECTORY = Path(__file__).resolve().parent
DEFAULT_FIXTURE_PATH = TUTORIAL_DIRECTORY / "data" / "vaccinations.csv"
DEFAULT_SOURCE_METADATA_PATH = TUTORIAL_DIRECTORY / "data" / "SOURCE.json"

VACCINATIONS_SOURCE_NAME = "vaccinations"
POPULATIONS_SOURCE_NAME = "populations"

VACCINATIONS_TABLE_NAME = "dbsp_tutorial_vaccinations"
POPULATIONS_TABLE_NAME = "dbsp_tutorial_populations"
SOURCE_SCHEMA = "public"

DEFAULT_VACCINATIONS_PUBLICATION = "pgviewkit_dbsp_tutorial_vaccinations"
DEFAULT_POPULATIONS_PUBLICATION = "pgviewkit_dbsp_tutorial_populations"

UK_LOCATIONS = (
    "England",
    "Northern Ireland",
    "Scotland",
    "Wales",
)

POPULATION_VALUES = (
    ("England", 56_286_961),
    ("Northern Ireland", 1_893_667),
    ("Scotland", 5_463_300),
    ("Wales", 3_152_879),
)

FIXTURE_SHA256 = "9e51e2117960f6da0e890d92d178084e563d77ef48221f25bb7cf795b984cc73"
FIXTURE_BYTES = 110_492
FIXTURE_ROWS = 3_961
FIXTURE_NULL_DAILY_VACCINATIONS = 12
FIXTURE_UK_ROWS = 3_083
FIXTURE_MONTHLY_GROUPS = 105

BATCH_SIZE = 500
