"""SQLAlchemy declarations for the tutorial's PostgreSQL sources."""

from __future__ import annotations

import sqlalchemy as sa

from .constants import (
    POPULATIONS_TABLE_NAME,
    SOURCE_SCHEMA,
    VACCINATIONS_TABLE_NAME,
)

metadata = sa.MetaData()

vaccinations = sa.Table(
    VACCINATIONS_TABLE_NAME,
    metadata,
    sa.Column("location", sa.Text(), nullable=False),
    sa.Column("report_date", sa.Date(), nullable=False),
    sa.Column("daily_vaccinations", sa.BigInteger(), nullable=True),
    sa.Column("source_ordinal", sa.BigInteger(), nullable=False),
    sa.PrimaryKeyConstraint("location", "report_date"),
    sa.UniqueConstraint(
        "source_ordinal",
        name="uq_dbsp_tutorial_vaccinations_source_ordinal",
    ),
    sa.CheckConstraint(
        "daily_vaccinations IS NULL OR daily_vaccinations >= 0",
        name="ck_dbsp_tutorial_vaccinations_nonnegative",
    ),
    sa.CheckConstraint(
        "source_ordinal > 0",
        name="ck_dbsp_tutorial_vaccinations_positive_ordinal",
    ),
    schema=SOURCE_SCHEMA,
)

populations = sa.Table(
    POPULATIONS_TABLE_NAME,
    metadata,
    sa.Column("location", sa.Text(), primary_key=True),
    sa.Column("population", sa.BigInteger(), nullable=False),
    sa.CheckConstraint(
        "population > 0",
        name="ck_dbsp_tutorial_populations_positive",
    ),
    schema=SOURCE_SCHEMA,
)

__all__ = ["metadata", "populations", "vaccinations"]
