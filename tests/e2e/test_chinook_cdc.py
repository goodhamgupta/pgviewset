"""Chinook differential test for the PostgreSQL CDC/Feldera contract.

This suite intentionally tests the v1 consistency claim at quiescence.  A
PostgreSQL transaction that changes several source tables can cross independent
CDC connectors at different times, so intermediate Feldera snapshots are
observed and reported but are not required to be transaction-atomic.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import socket
import time
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal
from importlib import metadata
from typing import Any
from urllib.parse import urlsplit

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from pgviewkit import (
    AsyncExecutionPool,
    AsyncPostgresAdvisoryLock,
    AsyncPostgresDeploymentLedger,
    AsyncPostgresDeploymentLedgerReader,
    CompilationProfile,
    ControllerCompatibilityError,
    DeploymentDisposition,
    FelderaBackend,
    FelderaField,
    FelderaSqlType,
    FelderaType,
    MaterializedView,
    NativePostgresPipeline,
    NativePostgresSourceBinding,
    OutputSchema,
    PipelineState,
    PostgresCDCConfig,
    RuntimeIdentity,
    StreamingWorkerOwnership,
    SubscriptionMessageKind,
    ViewKey,
    create_router,
    generate_postgres_setup,
    generate_postgres_state_store_setup,
    postgres_cdc_state_is_reset_async,
    validate_logical_replication,
)
from pgviewkit.capabilities import NativePostgresCdcCapability
from tests.chinook import chinook_metadata, load_chinook

POSTGRES_URL_ENV = "PGVIEWKIT_E2E_DATABASE_URL"
FELDERA_URL_ENV = "PGVIEWKIT_E2E_FELDERA_URL"
SOURCE_URI_ENV = "PGVIEWKIT_E2E_SOURCE_URI"
PROFILE_ENV = "PGVIEWKIT_E2E_PROFILE"
EXPECTED_VERSION_ENV = "PGVIEWKIT_E2E_EXPECTED_VERSION"
EXPECTED_REVISION_ENV = "PGVIEWKIT_E2E_EXPECTED_REVISION"
EXPECTED_IMAGE_DIGEST_ENV = "PGVIEWKIT_E2E_EXPECTED_IMAGE_DIGEST"
EXPECTED_BUILD_ID_ENV = "PGVIEWKIT_E2E_EXPECTED_BUILD_ID"
EXPECTED_PLATFORM_ENV = "PGVIEWKIT_E2E_EXPECTED_PLATFORM"
PIPELINE_NAME_ENV = "PGVIEWKIT_E2E_PIPELINE_NAME"
DESTRUCTIVE_RUNTIME_ACK_ENV = "PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_RUNTIME"
DESTRUCTIVE_RUNTIME_ACK = "DELETE_EXPLICIT_TEST_PIPELINE_AND_STORAGE"
DATABASE_SENTINEL_ENV = "PGVIEWKIT_E2E_DATABASE_SENTINEL"
DESTRUCTIVE_DATABASE_ACK_ENV = "PGVIEWKIT_E2E_ALLOW_DESTRUCTIVE_DATABASE"
DESTRUCTIVE_DATABASE_ACK = "RESET_EXPLICIT_SENTINEL_DATABASE"
DATABASE_SENTINEL_NAME = "pgviewkit-verified-positive-v1"
DATABASE_SENTINEL_RELATION = "pgviewkit_e2e_guard.database_sentinel"

DEFAULT_POSTGRES_URL = "postgresql+psycopg://pgviewkit:pgviewkit@127.0.0.1:55432/chinook"
DEFAULT_FELDERA_URL = "http://127.0.0.1:58080"
DEFAULT_SOURCE_URI = "postgresql://pgviewkit:pgviewkit@postgres:5432/chinook"

STOCK_PIPELINE_NAME = "pgviewkit_chinook_cdc_e2e"
PIPELINE_NAME = os.environ.get(PIPELINE_NAME_ENV, STOCK_PIPELINE_NAME)
FELDERA_VERSION = "0.324.0"
FELDERA_REVISION = "79b56b76bc4f23b7d518ce5d48c6f5b21b269214"
FELDERA_IMAGE_DIGEST = "sha256:7eb67e48f6cb0d6e65db56cd07e3bbf297af8c48a2be41b0618839b7ec50ea48"
FELDERA_BUILD_ID = "feldera-official-0.324.0-arm64"
FELDERA_PLATFORM = "linux/arm64"
SDK_VERSION = metadata.version("feldera")
SOURCE_TABLES = (
    "genre",
    "media_type",
    "artist",
    "album",
    "track",
    "employee",
    "customer",
    "invoice",
    "invoice_line",
    "playlist",
    "playlist_track",
)
PUBLICATIONS = {table_name: f"pgviewkit_chinook_{table_name}_e2e" for table_name in SOURCE_TABLES}
EXPECTED_SOURCE_COUNTS = {
    "genre": 10,
    "media_type": 3,
    "artist": 14,
    "album": 17,
    "track": 30,
    "employee": 5,
    "customer": 5,
    "invoice": 6,
    "invoice_line": 30,
    "playlist": 6,
    "playlist_track": 72,
}


def _output_field(
    name: str,
    kind: FelderaSqlType,
    *,
    nullable: bool,
    precision: int | None = None,
    scale: int | None = None,
) -> FelderaField:
    return FelderaField(
        name=name,
        case_sensitive=False,
        data_type=FelderaType.scalar(
            kind,
            nullable=nullable,
            precision=precision,
            scale=scale,
        ),
    )


CHINOOK_OUTPUT_SCHEMAS = {
    "customer_sales": OutputSchema(
        columns=(
            _output_field("customer_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("first_name", FelderaSqlType.VARCHAR, nullable=False, precision=40),
            _output_field("last_name", FelderaSqlType.VARCHAR, nullable=False, precision=20),
            _output_field("line_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field("unit_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field(
                "revenue",
                FelderaSqlType.DECIMAL,
                nullable=False,
                precision=18,
                scale=2,
            ),
        )
    ),
    "invoice_totals": OutputSchema(
        columns=(
            _output_field("invoice_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("customer_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field(
                "declared_total",
                FelderaSqlType.DECIMAL,
                nullable=False,
                precision=18,
                scale=2,
            ),
            _output_field("line_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field(
                "computed_total",
                FelderaSqlType.DECIMAL,
                nullable=False,
                precision=18,
                scale=2,
            ),
        )
    ),
    "track_catalog": OutputSchema(
        columns=(
            _output_field("track_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("track_name", FelderaSqlType.VARCHAR, nullable=False, precision=200),
            _output_field("album_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("album_title", FelderaSqlType.VARCHAR, nullable=False, precision=160),
            _output_field("artist_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("artist_name", FelderaSqlType.VARCHAR, nullable=True, precision=120),
            _output_field("genre_id", FelderaSqlType.INTEGER, nullable=True),
            _output_field("genre_name", FelderaSqlType.VARCHAR, nullable=True, precision=120),
            _output_field("media_type_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("media_type_name", FelderaSqlType.VARCHAR, nullable=True, precision=120),
            _output_field("composer", FelderaSqlType.VARCHAR, nullable=True, precision=-1),
            _output_field("milliseconds", FelderaSqlType.INTEGER, nullable=False),
            _output_field("bytes", FelderaSqlType.BIGINT, nullable=True),
            _output_field(
                "unit_price",
                FelderaSqlType.DECIMAL,
                nullable=False,
                precision=18,
                scale=2,
            ),
        )
    ),
    "country_revenue": OutputSchema(
        columns=(
            _output_field("country", FelderaSqlType.VARCHAR, nullable=False, precision=40),
            _output_field("invoice_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field("line_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field(
                "revenue",
                FelderaSqlType.DECIMAL,
                nullable=False,
                precision=18,
                scale=2,
            ),
        )
    ),
    "genre_sales": OutputSchema(
        columns=(
            _output_field("genre_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("genre_name", FelderaSqlType.VARCHAR, nullable=True, precision=120),
            _output_field("track_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field("line_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field("unit_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field(
                "revenue",
                FelderaSqlType.DECIMAL,
                nullable=False,
                precision=18,
                scale=2,
            ),
            _output_field(
                "min_track_price",
                FelderaSqlType.DECIMAL,
                nullable=True,
                precision=18,
                scale=2,
            ),
            _output_field(
                "max_track_price",
                FelderaSqlType.DECIMAL,
                nullable=True,
                precision=18,
                scale=2,
            ),
            _output_field(
                "avg_track_price",
                FelderaSqlType.DECIMAL,
                nullable=True,
                precision=18,
                scale=4,
            ),
        )
    ),
    "playlist_tracks": OutputSchema(
        columns=(
            _output_field("playlist_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("track_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("playlist_name", FelderaSqlType.VARCHAR, nullable=True, precision=120),
            _output_field("track_name", FelderaSqlType.VARCHAR, nullable=False, precision=200),
            _output_field("composer", FelderaSqlType.VARCHAR, nullable=True, precision=-1),
            _output_field(
                "unit_price",
                FelderaSqlType.DECIMAL,
                nullable=False,
                precision=18,
                scale=2,
            ),
        )
    ),
    "customer_support": OutputSchema(
        columns=(
            _output_field("customer_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("first_name", FelderaSqlType.VARCHAR, nullable=False, precision=40),
            _output_field("last_name", FelderaSqlType.VARCHAR, nullable=False, precision=20),
            _output_field("company", FelderaSqlType.VARCHAR, nullable=True, precision=80),
            _output_field("state", FelderaSqlType.VARCHAR, nullable=True, precision=40),
            _output_field("country", FelderaSqlType.VARCHAR, nullable=True, precision=40),
            _output_field("support_rep_id", FelderaSqlType.INTEGER, nullable=True),
            _output_field(
                "support_first_name",
                FelderaSqlType.VARCHAR,
                nullable=True,
                precision=20,
            ),
            _output_field(
                "support_last_name",
                FelderaSqlType.VARCHAR,
                nullable=True,
                precision=20,
            ),
            _output_field("reports_to", FelderaSqlType.INTEGER, nullable=True),
            _output_field(
                "support_hire_date",
                FelderaSqlType.TIMESTAMP,
                nullable=True,
                precision=6,
            ),
            _output_field("invoice_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field(
                "declared_revenue",
                FelderaSqlType.DECIMAL,
                nullable=False,
                precision=18,
                scale=2,
            ),
        )
    ),
    "sales_statistics": OutputSchema(
        columns=(
            _output_field("metric_id", FelderaSqlType.BIGINT, nullable=False),
            _output_field("line_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field("invoice_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field("distinct_track_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field("unit_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field(
                "min_unit_price",
                FelderaSqlType.DECIMAL,
                nullable=True,
                precision=18,
                scale=2,
            ),
            _output_field(
                "max_unit_price",
                FelderaSqlType.DECIMAL,
                nullable=True,
                precision=18,
                scale=2,
            ),
            _output_field(
                "avg_unit_price",
                FelderaSqlType.DECIMAL,
                nullable=True,
                precision=18,
                scale=4,
            ),
        )
    ),
    "employee_directory": OutputSchema(
        columns=(
            _output_field("employee_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("first_name", FelderaSqlType.VARCHAR, nullable=False, precision=20),
            _output_field("last_name", FelderaSqlType.VARCHAR, nullable=False, precision=20),
            _output_field("title", FelderaSqlType.VARCHAR, nullable=True, precision=30),
            _output_field("reports_to", FelderaSqlType.INTEGER, nullable=True),
            _output_field("birth_date", FelderaSqlType.TIMESTAMP, nullable=True, precision=6),
            _output_field("hire_date", FelderaSqlType.TIMESTAMP, nullable=True, precision=6),
            _output_field("state", FelderaSqlType.VARCHAR, nullable=True, precision=40),
            _output_field("country", FelderaSqlType.VARCHAR, nullable=True, precision=40),
            _output_field("email", FelderaSqlType.VARCHAR, nullable=True, precision=60),
        )
    ),
    "source_cardinality": OutputSchema(
        columns=(
            _output_field("source_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("source_name", FelderaSqlType.VARCHAR, nullable=False, precision=-1),
            _output_field("row_count", FelderaSqlType.BIGINT, nullable=False),
        )
    ),
    "album_track_summary": OutputSchema(
        columns=(
            _output_field("album_id", FelderaSqlType.INTEGER, nullable=False),
            _output_field("album_title", FelderaSqlType.VARCHAR, nullable=False, precision=160),
            _output_field("track_count", FelderaSqlType.BIGINT, nullable=False),
            _output_field("total_milliseconds", FelderaSqlType.BIGINT, nullable=False),
        )
    ),
}

CUSTOMER_SALES_SQL = """
SELECT
    c."customer_id" AS "customer_id",
    c."first_name" AS "first_name",
    c."last_name" AS "last_name",
    COUNT(il."invoice_line_id") AS "line_count",
    COALESCE(SUM(CAST(il."quantity" AS BIGINT)), CAST(0 AS BIGINT)) AS "unit_count",
    CAST(
        COALESCE(
            SUM(CAST(il."unit_price" * il."quantity" AS DECIMAL(18, 2))),
            CAST(0 AS DECIMAL(18, 2))
        )
        AS DECIMAL(18, 2)
    ) AS "revenue"
FROM "customer" AS c
LEFT JOIN "invoice" AS i ON i."customer_id" = c."customer_id"
LEFT JOIN "invoice_line" AS il ON il."invoice_id" = i."invoice_id"
GROUP BY c."customer_id", c."first_name", c."last_name"
""".strip()

INVOICE_TOTALS_SQL = """
SELECT
    i."invoice_id" AS "invoice_id",
    i."customer_id" AS "customer_id",
    CAST(i."total" AS DECIMAL(18, 2)) AS "declared_total",
    COUNT(il."invoice_line_id") AS "line_count",
    CAST(
        COALESCE(
            SUM(CAST(il."unit_price" * il."quantity" AS DECIMAL(18, 2))),
            CAST(0 AS DECIMAL(18, 2))
        )
        AS DECIMAL(18, 2)
    ) AS "computed_total"
FROM "invoice" AS i
LEFT JOIN "invoice_line" AS il ON il."invoice_id" = i."invoice_id"
GROUP BY i."invoice_id", i."customer_id", i."total"
""".strip()

TRACK_CATALOG_SQL = """
SELECT
    t."track_id" AS "track_id",
    t."name" AS "track_name",
    al."album_id" AS "album_id",
    al."title" AS "album_title",
    ar."artist_id" AS "artist_id",
    ar."name" AS "artist_name",
    g."genre_id" AS "genre_id",
    g."name" AS "genre_name",
    mt."media_type_id" AS "media_type_id",
    mt."name" AS "media_type_name",
    t."composer" AS "composer",
    t."milliseconds" AS "milliseconds",
    t."bytes" AS "bytes",
    CAST(t."unit_price" AS DECIMAL(18, 2)) AS "unit_price"
FROM "track" AS t
JOIN "album" AS al ON al."album_id" = t."album_id"
JOIN "artist" AS ar ON ar."artist_id" = al."artist_id"
LEFT JOIN "genre" AS g ON g."genre_id" = t."genre_id"
JOIN "media_type" AS mt ON mt."media_type_id" = t."media_type_id"
WHERE t."milliseconds" >= 0
""".strip()

COUNTRY_REVENUE_SQL = """
SELECT
    COALESCE(i."billing_country", '') AS "country",
    COUNT(DISTINCT i."invoice_id") AS "invoice_count",
    COUNT(il."invoice_line_id") AS "line_count",
    CAST(
        COALESCE(
            SUM(CAST(il."unit_price" * il."quantity" AS DECIMAL(18, 2))),
            CAST(0 AS DECIMAL(18, 2))
        )
        AS DECIMAL(18, 2)
    ) AS "revenue"
FROM "invoice" AS i
LEFT JOIN "invoice_line" AS il ON il."invoice_id" = i."invoice_id"
GROUP BY COALESCE(i."billing_country", '')
""".strip()

GENRE_SALES_SQL = """
SELECT
    g."genre_id" AS "genre_id",
    g."name" AS "genre_name",
    COUNT(DISTINCT t."track_id") AS "track_count",
    COUNT(il."invoice_line_id") AS "line_count",
    COALESCE(SUM(CAST(il."quantity" AS BIGINT)), CAST(0 AS BIGINT)) AS "unit_count",
    CAST(
        COALESCE(
            SUM(CAST(il."unit_price" * il."quantity" AS DECIMAL(18, 2))),
            CAST(0 AS DECIMAL(18, 2))
        )
        AS DECIMAL(18, 2)
    ) AS "revenue",
    CAST(MIN(t."unit_price") AS DECIMAL(18, 2)) AS "min_track_price",
    CAST(MAX(t."unit_price") AS DECIMAL(18, 2)) AS "max_track_price",
    CAST(
        ROUND(AVG(CAST(t."unit_price" AS DECIMAL(28, 8))), 4)
        AS DECIMAL(18, 4)
    )
        AS "avg_track_price"
FROM "genre" AS g
LEFT JOIN "track" AS t ON t."genre_id" = g."genre_id"
LEFT JOIN "invoice_line" AS il ON il."track_id" = t."track_id"
GROUP BY g."genre_id", g."name"
""".strip()

PLAYLIST_TRACKS_SQL = """
SELECT
    p."playlist_id" AS "playlist_id",
    pt."track_id" AS "track_id",
    p."name" AS "playlist_name",
    t."name" AS "track_name",
    t."composer" AS "composer",
    CAST(t."unit_price" AS DECIMAL(18, 2)) AS "unit_price"
FROM "playlist" AS p
JOIN "playlist_track" AS pt ON pt."playlist_id" = p."playlist_id"
JOIN "track" AS t ON t."track_id" = pt."track_id"
""".strip()

CUSTOMER_SUPPORT_SQL = """
SELECT
    c."customer_id" AS "customer_id",
    c."first_name" AS "first_name",
    c."last_name" AS "last_name",
    c."company" AS "company",
    c."state" AS "state",
    c."country" AS "country",
    c."support_rep_id" AS "support_rep_id",
    e."first_name" AS "support_first_name",
    e."last_name" AS "support_last_name",
    e."reports_to" AS "reports_to",
    e."hire_date" AS "support_hire_date",
    COUNT(i."invoice_id") AS "invoice_count",
    CAST(
        COALESCE(SUM(CAST(i."total" AS DECIMAL(18, 2))), CAST(0 AS DECIMAL(18, 2)))
        AS DECIMAL(18, 2)
    ) AS "declared_revenue"
FROM "customer" AS c
LEFT JOIN "employee" AS e ON e."employee_id" = c."support_rep_id"
LEFT JOIN "invoice" AS i ON i."customer_id" = c."customer_id"
GROUP BY
    c."customer_id", c."first_name", c."last_name", c."company", c."state",
    c."country", c."support_rep_id", e."first_name", e."last_name",
    e."reports_to", e."hire_date"
""".strip()

SALES_STATISTICS_SQL = """
SELECT
    CAST(1 AS BIGINT) AS "metric_id",
    COUNT(il."invoice_line_id") AS "line_count",
    COUNT(DISTINCT il."invoice_id") AS "invoice_count",
    COUNT(DISTINCT il."track_id") AS "distinct_track_count",
    COALESCE(SUM(CAST(il."quantity" AS BIGINT)), CAST(0 AS BIGINT)) AS "unit_count",
    CAST(MIN(il."unit_price") AS DECIMAL(18, 2)) AS "min_unit_price",
    CAST(MAX(il."unit_price") AS DECIMAL(18, 2)) AS "max_unit_price",
    CAST(
        ROUND(AVG(CAST(il."unit_price" AS DECIMAL(28, 8))), 4)
        AS DECIMAL(18, 4)
    )
        AS "avg_unit_price"
FROM "invoice_line" AS il
""".strip()

EMPLOYEE_DIRECTORY_SQL = """
SELECT
    e."employee_id" AS "employee_id",
    e."first_name" AS "first_name",
    e."last_name" AS "last_name",
    e."title" AS "title",
    e."reports_to" AS "reports_to",
    e."birth_date" AS "birth_date",
    e."hire_date" AS "hire_date",
    e."state" AS "state",
    e."country" AS "country",
    e."email" AS "email"
FROM "employee" AS e
""".strip()

SOURCE_CARDINALITY_SQL = """
SELECT 1 AS "source_id", CAST('genre' AS VARCHAR) AS "source_name", COUNT(*) AS "row_count"
FROM "genre"
UNION ALL
SELECT 2 AS "source_id", CAST('media_type' AS VARCHAR) AS "source_name", COUNT(*) AS "row_count"
FROM "media_type"
UNION ALL
SELECT 3 AS "source_id", CAST('artist' AS VARCHAR) AS "source_name", COUNT(*) AS "row_count"
FROM "artist"
UNION ALL
SELECT 4 AS "source_id", CAST('album' AS VARCHAR) AS "source_name", COUNT(*) AS "row_count"
FROM "album"
UNION ALL
SELECT 5 AS "source_id", CAST('track' AS VARCHAR) AS "source_name", COUNT(*) AS "row_count"
FROM "track"
UNION ALL
SELECT 6 AS "source_id", CAST('employee' AS VARCHAR) AS "source_name", COUNT(*) AS "row_count"
FROM "employee"
UNION ALL
SELECT 7 AS "source_id", CAST('customer' AS VARCHAR) AS "source_name", COUNT(*) AS "row_count"
FROM "customer"
UNION ALL
SELECT 8 AS "source_id", CAST('invoice' AS VARCHAR) AS "source_name", COUNT(*) AS "row_count"
FROM "invoice"
UNION ALL
SELECT 9 AS "source_id", CAST('invoice_line' AS VARCHAR) AS "source_name", COUNT(*) AS "row_count"
FROM "invoice_line"
UNION ALL
SELECT 10 AS "source_id", CAST('playlist' AS VARCHAR) AS "source_name", COUNT(*) AS "row_count"
FROM "playlist"
UNION ALL
SELECT
    11 AS "source_id",
    CAST('playlist_track' AS VARCHAR) AS "source_name",
    COUNT(*) AS "row_count"
FROM "playlist_track"
""".strip()

ALBUM_TRACK_SUMMARY_SQL = """
SELECT
    al."album_id" AS "album_id",
    al."title" AS "album_title",
    COUNT(t."track_id") AS "track_count",
    COALESCE(
        SUM(CAST(t."milliseconds" AS BIGINT)),
        CAST(0 AS BIGINT)
    ) AS "total_milliseconds"
FROM "album" AS al
LEFT JOIN "track" AS t ON t."album_id" = al."album_id"
GROUP BY al."album_id", al."title"
""".strip()

POSTGRES_ORACLES = {
    "customer_sales": """
        SELECT
            c.customer_id,
            c.first_name,
            c.last_name,
            COUNT(il.invoice_line_id)::bigint AS line_count,
            COALESCE(SUM(il.quantity), 0)::bigint AS unit_count,
            COALESCE(SUM(il.unit_price * il.quantity), 0)::numeric(18, 2) AS revenue
        FROM customer AS c
        LEFT JOIN invoice AS i ON i.customer_id = c.customer_id
        LEFT JOIN invoice_line AS il ON il.invoice_id = i.invoice_id
        GROUP BY c.customer_id, c.first_name, c.last_name
        ORDER BY c.customer_id
    """,
    "invoice_totals": """
        SELECT
            i.invoice_id,
            i.customer_id,
            i.total::numeric(18, 2) AS declared_total,
            COUNT(il.invoice_line_id)::bigint AS line_count,
            COALESCE(SUM(il.unit_price * il.quantity), 0)::numeric(18, 2)
                AS computed_total
        FROM invoice AS i
        LEFT JOIN invoice_line AS il ON il.invoice_id = i.invoice_id
        GROUP BY i.invoice_id, i.customer_id, i.total
        ORDER BY i.invoice_id
    """,
    "track_catalog": """
        SELECT
            t.track_id,
            t.name AS track_name,
            al.album_id,
            al.title AS album_title,
            ar.artist_id,
            ar.name AS artist_name,
            g.genre_id,
            g.name AS genre_name,
            mt.media_type_id,
            mt.name AS media_type_name,
            t.composer,
            t.milliseconds,
            t.bytes,
            t.unit_price::numeric(18, 2) AS unit_price
        FROM track AS t
        JOIN album AS al ON al.album_id = t.album_id
        JOIN artist AS ar ON ar.artist_id = al.artist_id
        LEFT JOIN genre AS g ON g.genre_id = t.genre_id
        JOIN media_type AS mt ON mt.media_type_id = t.media_type_id
        WHERE t.milliseconds >= 0
        ORDER BY t.track_id
    """,
    "country_revenue": """
        SELECT
            COALESCE(i.billing_country, '') AS country,
            COUNT(DISTINCT i.invoice_id)::bigint AS invoice_count,
            COUNT(il.invoice_line_id)::bigint AS line_count,
            COALESCE(SUM(il.unit_price * il.quantity), 0)::numeric(18, 2) AS revenue
        FROM invoice AS i
        LEFT JOIN invoice_line AS il ON il.invoice_id = i.invoice_id
        GROUP BY COALESCE(i.billing_country, '')
        ORDER BY country
    """,
    "genre_sales": """
        SELECT
            g.genre_id,
            g.name AS genre_name,
            COUNT(DISTINCT t.track_id)::bigint AS track_count,
            COUNT(il.invoice_line_id)::bigint AS line_count,
            COALESCE(SUM(il.quantity), 0)::bigint AS unit_count,
            COALESCE(SUM(il.unit_price * il.quantity), 0)::numeric(18, 2) AS revenue,
            MIN(t.unit_price)::numeric(18, 2) AS min_track_price,
            MAX(t.unit_price)::numeric(18, 2) AS max_track_price,
            ROUND(AVG(t.unit_price), 4)::numeric(18, 4) AS avg_track_price
        FROM genre AS g
        LEFT JOIN track AS t ON t.genre_id = g.genre_id
        LEFT JOIN invoice_line AS il ON il.track_id = t.track_id
        GROUP BY g.genre_id, g.name
        ORDER BY g.genre_id
    """,
    "playlist_tracks": """
        SELECT
            p.playlist_id,
            pt.track_id,
            p.name AS playlist_name,
            t.name AS track_name,
            t.composer,
            t.unit_price::numeric(18, 2) AS unit_price
        FROM playlist AS p
        JOIN playlist_track AS pt ON pt.playlist_id = p.playlist_id
        JOIN track AS t ON t.track_id = pt.track_id
        ORDER BY p.playlist_id, pt.track_id
    """,
    "customer_support": """
        SELECT
            c.customer_id,
            c.first_name,
            c.last_name,
            c.company,
            c.state,
            c.country,
            c.support_rep_id,
            e.first_name AS support_first_name,
            e.last_name AS support_last_name,
            e.reports_to,
            e.hire_date AS support_hire_date,
            COUNT(i.invoice_id)::bigint AS invoice_count,
            COALESCE(SUM(i.total), 0)::numeric(18, 2) AS declared_revenue
        FROM customer AS c
        LEFT JOIN employee AS e ON e.employee_id = c.support_rep_id
        LEFT JOIN invoice AS i ON i.customer_id = c.customer_id
        GROUP BY
            c.customer_id, c.first_name, c.last_name, c.company, c.state,
            c.country, c.support_rep_id, e.first_name, e.last_name,
            e.reports_to, e.hire_date
        ORDER BY c.customer_id
    """,
    "sales_statistics": """
        SELECT
            1::bigint AS metric_id,
            COUNT(il.invoice_line_id)::bigint AS line_count,
            COUNT(DISTINCT il.invoice_id)::bigint AS invoice_count,
            COUNT(DISTINCT il.track_id)::bigint AS distinct_track_count,
            COALESCE(SUM(il.quantity), 0)::bigint AS unit_count,
            MIN(il.unit_price)::numeric(18, 2) AS min_unit_price,
            MAX(il.unit_price)::numeric(18, 2) AS max_unit_price,
            ROUND(AVG(il.unit_price), 4)::numeric(18, 4) AS avg_unit_price
        FROM invoice_line AS il
        ORDER BY metric_id
    """,
    "employee_directory": """
        SELECT
            e.employee_id,
            e.first_name,
            e.last_name,
            e.title,
            e.reports_to,
            e.birth_date,
            e.hire_date,
            e.state,
            e.country,
            e.email
        FROM employee AS e
        ORDER BY e.employee_id
    """,
    "source_cardinality": """
        SELECT 1 AS source_id, 'genre' AS source_name, COUNT(*)::bigint AS row_count
        FROM genre
        UNION ALL
        SELECT 2, 'media_type', COUNT(*)::bigint FROM media_type
        UNION ALL
        SELECT 3, 'artist', COUNT(*)::bigint FROM artist
        UNION ALL
        SELECT 4, 'album', COUNT(*)::bigint FROM album
        UNION ALL
        SELECT 5, 'track', COUNT(*)::bigint FROM track
        UNION ALL
        SELECT 6, 'employee', COUNT(*)::bigint FROM employee
        UNION ALL
        SELECT 7, 'customer', COUNT(*)::bigint FROM customer
        UNION ALL
        SELECT 8, 'invoice', COUNT(*)::bigint FROM invoice
        UNION ALL
        SELECT 9, 'invoice_line', COUNT(*)::bigint FROM invoice_line
        UNION ALL
        SELECT 10, 'playlist', COUNT(*)::bigint FROM playlist
        UNION ALL
        SELECT 11, 'playlist_track', COUNT(*)::bigint FROM playlist_track
        ORDER BY source_id
    """,
    "album_track_summary": """
        SELECT
            al.album_id,
            al.title AS album_title,
            COUNT(t.track_id)::bigint AS track_count,
            COALESCE(SUM(t.milliseconds), 0)::bigint AS total_milliseconds
        FROM album AS al
        LEFT JOIN track AS t ON t.album_id = al.album_id
        GROUP BY al.album_id, al.title
        ORDER BY al.album_id
    """,
}

VIEW_KEYS = {
    "customer_sales": ("customer_id",),
    "invoice_totals": ("invoice_id",),
    "track_catalog": ("track_id",),
    "country_revenue": ("country",),
    "genre_sales": ("genre_id",),
    "playlist_tracks": ("playlist_id", "track_id"),
    "customer_support": ("customer_id",),
    "sales_statistics": ("metric_id",),
    "employee_directory": ("employee_id",),
    "source_cardinality": ("source_id",),
    "album_track_summary": ("album_id",),
}
BASE_VIEW_NAMES = tuple(
    view_name for view_name in POSTGRES_ORACLES if view_name != "album_track_summary"
)
UPGRADE_VIEW_NAMES = tuple(POSTGRES_ORACLES)
E2E_CURSOR_SIGNING_KEY = b"pgviewkit-e2e-shared-cursor-signing-key-v2"
E2E_DEPLOYMENT_IDENTITY_KEY = b"pgviewkit-e2e-deployment-identity-key-v1"
TOAST_PROBE_COMPOSER = "".join(
    hashlib.sha256(f"pgviewkit-toast-probe-{index}".encode()).hexdigest() for index in range(512)
)


@dataclass(frozen=True)
class LiveConfig:
    postgres_url: str
    feldera_url: str
    source_uri: str
    database_sentinel: str | None
    destructive_database_ack: str | None


@dataclass(frozen=True)
class RuntimeExpectation:
    profile: str
    version: str
    revision: str
    image_digest: str
    build_id: str
    platform: str


@dataclass(frozen=True)
class Convergence:
    elapsed_seconds: float
    polls: int
    mismatched_polls: int
    distinct_intermediate_states: int


def _tcp_endpoint(url: str) -> tuple[str, int]:
    try:
        parsed = urlsplit(url.replace("postgresql+psycopg://", "postgresql://", 1))
        hostname = parsed.hostname
        port = parsed.port
    except ValueError:
        raise AssertionError("E2E URL is invalid (value redacted)") from None
    if hostname is None:
        raise AssertionError("E2E URL has no host (value redacted)")
    default_port = 443 if parsed.scheme == "https" else 5432
    if parsed.scheme in {"http", "https"}:
        default_port = 443 if parsed.scheme == "https" else 80
    return hostname, port or default_port


def _can_connect(url: str) -> bool:
    host, port = _tcp_endpoint(url)
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except OSError:
        return False


@pytest.fixture(scope="module")
def feldera_url() -> str:
    if (
        os.environ.get(PROFILE_ENV, "stock-negative") == "verified-positive"
        and FELDERA_URL_ENV not in os.environ
    ):
        pytest.fail(f"verified-positive E2E requires explicit {FELDERA_URL_ENV}")
    feldera_url = os.environ.get(FELDERA_URL_ENV, DEFAULT_FELDERA_URL)
    feldera_reachable = _can_connect(feldera_url)
    if not feldera_reachable and FELDERA_URL_ENV not in os.environ:
        pytest.skip(
            f"live Feldera service is absent; start compose.e2e.yaml or configure {FELDERA_URL_ENV}"
        )
    if not feldera_reachable:
        pytest.fail("explicitly configured Feldera service is unreachable (URL redacted)")
    return feldera_url


@pytest.fixture(scope="module")
def runtime_expectation() -> RuntimeExpectation:
    profile = os.environ.get(PROFILE_ENV, "stock-negative")
    if profile == "stock-negative":
        return RuntimeExpectation(
            profile=profile,
            version=FELDERA_VERSION,
            revision=FELDERA_REVISION,
            image_digest=FELDERA_IMAGE_DIGEST,
            build_id=FELDERA_BUILD_ID,
            platform=FELDERA_PLATFORM,
        )
    if profile != "verified-positive":
        pytest.fail(
            f"{PROFILE_ENV} must be 'stock-negative' or 'verified-positive', got {profile!r}"
        )

    required = {
        FELDERA_URL_ENV: os.environ.get(FELDERA_URL_ENV),
        POSTGRES_URL_ENV: os.environ.get(POSTGRES_URL_ENV),
        SOURCE_URI_ENV: os.environ.get(SOURCE_URI_ENV),
        EXPECTED_VERSION_ENV: os.environ.get(EXPECTED_VERSION_ENV),
        EXPECTED_REVISION_ENV: os.environ.get(EXPECTED_REVISION_ENV),
        EXPECTED_IMAGE_DIGEST_ENV: os.environ.get(EXPECTED_IMAGE_DIGEST_ENV),
        EXPECTED_BUILD_ID_ENV: os.environ.get(EXPECTED_BUILD_ID_ENV),
        EXPECTED_PLATFORM_ENV: os.environ.get(EXPECTED_PLATFORM_ENV),
        PIPELINE_NAME_ENV: os.environ.get(PIPELINE_NAME_ENV),
        DESTRUCTIVE_RUNTIME_ACK_ENV: os.environ.get(DESTRUCTIVE_RUNTIME_ACK_ENV),
    }
    missing = sorted(name for name, value in required.items() if not value)
    if missing:
        pytest.fail(
            "verified-positive E2E requires explicit runtime identity: " + ", ".join(missing)
        )
    if required[DESTRUCTIVE_RUNTIME_ACK_ENV] != DESTRUCTIVE_RUNTIME_ACK:
        pytest.fail(f"{DESTRUCTIVE_RUNTIME_ACK_ENV} must exactly equal {DESTRUCTIVE_RUNTIME_ACK!r}")
    pipeline_name = str(required[PIPELINE_NAME_ENV])
    if (
        pipeline_name == STOCK_PIPELINE_NAME
        or not pipeline_name.startswith(f"{STOCK_PIPELINE_NAME}_")
        or re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,127}", pipeline_name) is None
    ):
        pytest.fail(
            f"{PIPELINE_NAME_ENV} must be a unique name beginning "
            f"{(STOCK_PIPELINE_NAME + '_')!r}, not the stock test name"
        )
    return RuntimeExpectation(
        profile=profile,
        version=str(required[EXPECTED_VERSION_ENV]),
        revision=str(required[EXPECTED_REVISION_ENV]),
        image_digest=str(required[EXPECTED_IMAGE_DIGEST_ENV]),
        build_id=str(required[EXPECTED_BUILD_ID_ENV]),
        platform=str(required[EXPECTED_PLATFORM_ENV]),
    )


@pytest.fixture(scope="module")
def backend(
    feldera_url: str,
    runtime_expectation: RuntimeExpectation,
    diagnostic_overlay_qualification: None,
) -> FelderaBackend:
    del diagnostic_overlay_qualification
    return FelderaBackend(
        feldera_url,
        timeout=300,
        connection_timeout=10,
        compilation_timeout=1200,
        image_digest=runtime_expectation.image_digest,
        build_id=runtime_expectation.build_id,
        platform=runtime_expectation.platform,
    )


@pytest.fixture(scope="module")
def live_config(feldera_url: str) -> LiveConfig:
    database_sentinel: str | None = None
    destructive_database_ack: str | None = None
    if os.environ.get(PROFILE_ENV, "stock-negative") == "verified-positive":
        missing = sorted(
            name
            for name in (
                POSTGRES_URL_ENV,
                SOURCE_URI_ENV,
                DATABASE_SENTINEL_ENV,
                DESTRUCTIVE_DATABASE_ACK_ENV,
            )
            if not os.environ.get(name)
        )
        if missing:
            pytest.fail(
                "verified-positive E2E requires explicit database safety configuration: "
                + ", ".join(missing)
            )
        destructive_database_ack = os.environ[DESTRUCTIVE_DATABASE_ACK_ENV]
        if destructive_database_ack != DESTRUCTIVE_DATABASE_ACK:
            pytest.fail(
                f"{DESTRUCTIVE_DATABASE_ACK_ENV} must exactly equal {DESTRUCTIVE_DATABASE_ACK!r}"
            )
        database_sentinel = os.environ[DATABASE_SENTINEL_ENV]
        if (
            database_sentinel != database_sentinel.strip()
            or not 16 <= len(database_sentinel) <= 256
            or not database_sentinel.isprintable()
        ):
            pytest.fail(
                f"{DATABASE_SENTINEL_ENV} must be an opaque 16-256 character printable token "
                "without surrounding whitespace"
            )
    postgres_url = os.environ.get(POSTGRES_URL_ENV, DEFAULT_POSTGRES_URL)
    source_uri = os.environ.get(SOURCE_URI_ENV, DEFAULT_SOURCE_URI)
    postgres_reachable = _can_connect(postgres_url)
    postgres_explicitly_configured = any(
        name in os.environ for name in (POSTGRES_URL_ENV, SOURCE_URI_ENV)
    )

    if not postgres_reachable and not postgres_explicitly_configured:
        pytest.skip(
            "live PostgreSQL E2E service is absent; start compose.e2e.yaml or configure "
            f"{POSTGRES_URL_ENV}"
        )
    if not postgres_reachable:
        pytest.fail("explicitly configured PostgreSQL E2E service is unreachable (URL redacted)")
    return LiveConfig(
        postgres_url=postgres_url,
        feldera_url=feldera_url,
        source_uri=source_uri,
        database_sentinel=database_sentinel,
        destructive_database_ack=destructive_database_ack,
    )


def _delete_pipeline(backend: FelderaBackend) -> None:
    status = backend.status(PIPELINE_NAME)
    if status.state is PipelineState.NOT_FOUND:
        return
    if status.state is not PipelineState.STOPPED:
        backend.shutdown(PIPELINE_NAME, force=True, wait=True, timeout_s=120)
    backend.delete(PIPELINE_NAME, clear_storage=True, missing_ok=True)


def _require_pipeline_name_unused(backend: FelderaBackend) -> None:
    """Refuse to clear or replace any pipeline that this run did not create."""

    status = backend.status(PIPELINE_NAME)
    if status.state is not PipelineState.NOT_FOUND:
        pytest.fail(
            f"refusing destructive E2E: pipeline {PIPELINE_NAME!r} already exists; "
            f"choose a new {PIPELINE_NAME_ENV}"
        )


def _require_database_sentinel(engine: Engine, expected_sentinel: str) -> None:
    """Prove that the target was provisioned as this disposable E2E database."""

    lookup_failed = False
    observed_sentinel: object | None = None
    try:
        with engine.connect() as connection:
            observed_sentinel = connection.execute(
                text(
                    f"""
                    SELECT sentinel_value
                    FROM {DATABASE_SENTINEL_RELATION}
                    WHERE sentinel_name = :sentinel_name
                    """
                ),
                {"sentinel_name": DATABASE_SENTINEL_NAME},
            ).scalar_one_or_none()
    except Exception:
        # The originating database error can contain a credential-bearing DSN.
        # Fail outside the exception handler so pytest does not retain it as
        # context in the public test output.
        lookup_failed = True

    if (
        lookup_failed
        or not isinstance(observed_sentinel, str)
        or not hmac.compare_digest(observed_sentinel, expected_sentinel)
    ):
        pytest.fail(
            "refusing destructive E2E: required in-database sentinel "
            f"{DATABASE_SENTINEL_RELATION}({DATABASE_SENTINEL_NAME!r}) "
            "is missing or does not match (values redacted)"
        )


def _reset_chinook(
    engine: Engine,
    *,
    expected_database_sentinel: str,
    destructive_database_ack: str,
) -> None:
    if destructive_database_ack != DESTRUCTIVE_DATABASE_ACK:
        pytest.fail(
            "refusing destructive E2E: explicit database-destruction acknowledgement is absent"
        )
    _require_database_sentinel(engine, expected_database_sentinel)
    metadata = chinook_metadata()
    with engine.begin() as connection:
        connector_slots = tuple(
            connection.execute(
                text(
                    "SELECT slot_name, active "
                    "FROM pg_catalog.pg_replication_slots "
                    "WHERE database = current_database() "
                    "AND slot_type = 'logical' "
                    "AND slot_name LIKE 'supabase_etl_%' "
                    "ORDER BY slot_name"
                )
            ).mappings()
        )
        unexpected_slots = tuple(
            str(row["slot_name"])
            for row in connector_slots
            if re.fullmatch(
                r"supabase_etl_(?:apply_[0-9]+|table_sync_[0-9]+_[0-9]+)",
                str(row["slot_name"]),
            )
            is None
        )
        if unexpected_slots:
            pytest.fail(
                "refusing destructive E2E reset for unrecognized connector slot names: "
                + ", ".join(unexpected_slots)
            )
        active_slots = tuple(
            str(row["slot_name"]) for row in connector_slots if bool(row["active"])
        )
        if active_slots:
            pytest.fail(
                "refusing destructive E2E reset while connector slots are active: "
                + ", ".join(active_slots)
            )
        for row in connector_slots:
            connection.execute(
                text("SELECT pg_catalog.pg_drop_replication_slot(:slot_name)"),
                {"slot_name": str(row["slot_name"])},
            )
        for publication in PUBLICATIONS.values():
            connection.exec_driver_sql(f'DROP PUBLICATION IF EXISTS "{publication}"')
        # This suite owns the disposable database. Remove connector-managed
        # replication state so repeated clean-room runs cannot resume against
        # stale table OIDs from the previous fixture generation.
        connection.exec_driver_sql("DROP SCHEMA IF EXISTS etl CASCADE")
        connection.exec_driver_sql("DROP SCHEMA IF EXISTS pgviewkit_control CASCADE")
        metadata.drop_all(connection)
    load_chinook(engine)
    # Chinook's original Composer column is VARCHAR(220), which cannot exercise
    # PostgreSQL's unchanged-TOAST marker. Widen only the disposable E2E copy
    # and force external storage so the live connector has to reconstruct the
    # value from the REPLICA IDENTITY FULL old-row image on a later update.
    with engine.begin() as connection:
        connection.exec_driver_sql("ALTER TABLE track ALTER COLUMN composer TYPE TEXT")
        connection.exec_driver_sql("ALTER TABLE track ALTER COLUMN composer SET STORAGE EXTERNAL")


def _configure_sources(
    engine: Engine,
    source_uri: str,
) -> tuple[NativePostgresSourceBinding, ...]:
    bindings: list[NativePostgresSourceBinding] = []
    state_store_plan = generate_postgres_state_store_setup()
    assert source_uri not in state_store_plan.sql
    with engine.begin() as connection:
        for statement in state_store_plan.statements:
            connection.exec_driver_sql(statement)

    for table_name in SOURCE_TABLES:
        connector_name = f"cdc_{table_name}"
        cdc = PostgresCDCConfig(
            uri=source_uri,
            publication=PUBLICATIONS[table_name],
            source_table=f"public.{table_name}",
        )
        plan = generate_postgres_setup(cdc, include_truncate_guard=True)
        assert "pgviewkit:pgviewkit" not in plan.sql
        assert source_uri not in plan.sql
        with engine.begin() as connection:
            for statement in plan.statements:
                connection.exec_driver_sql(statement)

        report = validate_logical_replication(engine, cdc, raise_on_error=True)
        assert report.ok, {check.code: check.message for check in report.checks if not check.passed}
        bindings.append(
            NativePostgresSourceBinding.reflected(
                cdc,
                source_name=table_name,
                connector_name=connector_name,
            )
        )
    return tuple(bindings)


def _pipeline(
    sources: tuple[NativePostgresSourceBinding, ...],
    *,
    include_upgrade_view: bool = False,
) -> NativePostgresPipeline:
    views = (
        MaterializedView(
            name="customer_sales",
            query=CUSTOMER_SALES_SQL,
            key=ViewKey(("customer_id",)),
            output_schema=CHINOOK_OUTPUT_SCHEMAS["customer_sales"],
        ),
        MaterializedView(
            name="invoice_totals",
            query=INVOICE_TOTALS_SQL,
            key=ViewKey(("invoice_id",)),
            output_schema=CHINOOK_OUTPUT_SCHEMAS["invoice_totals"],
        ),
        MaterializedView(
            name="track_catalog",
            query=TRACK_CATALOG_SQL,
            key=ViewKey(("track_id",)),
            output_schema=CHINOOK_OUTPUT_SCHEMAS["track_catalog"],
        ),
        MaterializedView(
            name="country_revenue",
            query=COUNTRY_REVENUE_SQL,
            key=ViewKey(("country",)),
            output_schema=CHINOOK_OUTPUT_SCHEMAS["country_revenue"],
        ),
        MaterializedView(
            name="genre_sales",
            query=GENRE_SALES_SQL,
            key=ViewKey(("genre_id",)),
            output_schema=CHINOOK_OUTPUT_SCHEMAS["genre_sales"],
        ),
        MaterializedView(
            name="playlist_tracks",
            query=PLAYLIST_TRACKS_SQL,
            key=ViewKey(("playlist_id", "track_id")),
            output_schema=CHINOOK_OUTPUT_SCHEMAS["playlist_tracks"],
        ),
        MaterializedView(
            name="customer_support",
            query=CUSTOMER_SUPPORT_SQL,
            key=ViewKey(("customer_id",)),
            output_schema=CHINOOK_OUTPUT_SCHEMAS["customer_support"],
        ),
        MaterializedView(
            name="sales_statistics",
            query=SALES_STATISTICS_SQL,
            key=ViewKey(("metric_id",)),
            output_schema=CHINOOK_OUTPUT_SCHEMAS["sales_statistics"],
        ),
        MaterializedView(
            name="employee_directory",
            query=EMPLOYEE_DIRECTORY_SQL,
            key=ViewKey(("employee_id",)),
            output_schema=CHINOOK_OUTPUT_SCHEMAS["employee_directory"],
        ),
        MaterializedView(
            name="source_cardinality",
            query=SOURCE_CARDINALITY_SQL,
            key=ViewKey(("source_id",)),
            output_schema=CHINOOK_OUTPUT_SCHEMAS["source_cardinality"],
        ),
    )
    if include_upgrade_view:
        views += (
            MaterializedView(
                name="album_track_summary",
                query=ALBUM_TRACK_SUMMARY_SQL,
                key=ViewKey(("album_id",)),
                output_schema=CHINOOK_OUTPUT_SCHEMAS["album_track_summary"],
            ),
        )
    return NativePostgresPipeline(
        name=PIPELINE_NAME,
        sources=sources,
        views=views,
        description="Full 11-table Chinook PostgreSQL CDC differential E2E",
        # Exercise the package default. Feldera's DEV profile builds a
        # second, debug-info-heavy dependency graph (~13 GiB for 0.324.0)
        # and is not a semantic requirement of this conformance workload.
        compilation_profile=CompilationProfile.OPTIMIZED,
    )


def _normalize_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, str) and re.fullmatch(
        r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?",
        value,
    ):
        return datetime.fromisoformat(value.replace(" ", "T")).isoformat()
    return value


def _normalize_rows(
    rows: list[Mapping[str, Any]] | tuple[dict[str, Any], ...],
    *,
    key: tuple[str, ...],
) -> list[dict[str, Any]]:
    normalized = [
        {str(column).lower(): _normalize_value(value) for column, value in row.items()}
        for row in rows
    ]
    return sorted(normalized, key=lambda row: tuple(row[column] for column in key))


def _postgres_rows(engine: Engine, view_name: str) -> list[dict[str, Any]]:
    with engine.connect() as connection:
        result = connection.execute(text(POSTGRES_ORACLES[view_name]))
        return _normalize_rows(
            [dict(row._mapping) for row in result],
            key=VIEW_KEYS[view_name],
        )


def _feldera_rows(
    backend: FelderaBackend,
    view_name: str,
) -> list[dict[str, Any]]:
    order_by = ", ".join(f'"{column}"' for column in VIEW_KEYS[view_name])
    result = backend.query(
        PIPELINE_NAME,
        f'SELECT * FROM "{view_name}" ORDER BY {order_by} LIMIT 10001',
    )
    return _normalize_rows(result.rows, key=VIEW_KEYS[view_name])


def _state_signature(state: Mapping[str, list[dict[str, Any]]]) -> str:
    return json.dumps(state, ensure_ascii=False, sort_keys=True, default=str)


def _await_convergence(
    engine: Engine,
    backend: FelderaBackend,
    *,
    view_names: tuple[str, ...] = BASE_VIEW_NAMES,
    timeout_seconds: float = 90,
    stable_polls: int = 3,
) -> Convergence:
    started = time.monotonic()
    deadline = started + timeout_seconds
    polls = 0
    mismatches = 0
    consecutive_matches = 0
    intermediate_states: set[str] = set()
    last_expected: dict[str, list[dict[str, Any]]] = {}
    last_actual: dict[str, list[dict[str, Any]]] = {}
    last_error: BaseException | None = None

    while time.monotonic() < deadline:
        polls += 1
        try:
            expected = {view_name: _postgres_rows(engine, view_name) for view_name in view_names}
            actual = {view_name: _feldera_rows(backend, view_name) for view_name in view_names}
            last_expected = expected
            last_actual = actual
            last_error = None
            if actual == expected:
                consecutive_matches += 1
                if consecutive_matches >= stable_polls:
                    return Convergence(
                        elapsed_seconds=time.monotonic() - started,
                        polls=polls,
                        mismatched_polls=mismatches,
                        distinct_intermediate_states=len(intermediate_states),
                    )
            else:
                mismatches += 1
                consecutive_matches = 0
                intermediate_states.add(_state_signature(actual))
        except Exception as exc:  # connector startup/query availability is transient
            last_error = exc
            mismatches += 1
            consecutive_matches = 0
        time.sleep(0.2)

    diagnostics = {
        "polls": polls,
        "mismatches": mismatches,
        "last_expected": last_expected,
        "last_actual": last_actual,
        "last_error": repr(last_error),
    }
    pytest.fail(
        "Feldera did not reach quiescent equality with the PostgreSQL batch oracle: "
        + json.dumps(diagnostics, ensure_ascii=False, sort_keys=True, default=str)
    )


def _insert_cross_table_commit(engine: Engine) -> None:
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                INSERT INTO artist (artist_id, name)
                VALUES (99000, 'Élan 空')
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO album (album_id, title, artist_id)
                VALUES (99000, 'CDC Δ Album', 99000)
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO track (
                    track_id, name, album_id, media_type_id, genre_id,
                    composer, milliseconds, bytes, unit_price
                ) VALUES (
                    99000, 'Quiescent View', 99000, 1, 1,
                    NULL, 123456, NULL, 0.99
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO playlist (playlist_id, name)
                VALUES (99000, '')
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO playlist_track (playlist_id, track_id)
                VALUES (99000, 99000)
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO customer (
                    customer_id, first_name, last_name, company, state,
                    country, email, support_rep_id
                ) VALUES (
                    9000, 'Cross', 'Connector', '', NULL,
                    'Testland', 'cross.connector@example.test', 3
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO customer (
                    customer_id, first_name, last_name, company, state,
                    country, email, support_rep_id
                ) VALUES (
                    9002, 'Zoë', '空', '', NULL,
                    'Testland', 'no.invoice@example.test', 3
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice (
                    invoice_id, customer_id, invoice_date, billing_country, total
                ) VALUES (
                    9000, 9000, TIMESTAMP '2026-07-25 12:00:00', 'Testland', 0.99
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice_line (
                    invoice_line_id, invoice_id, track_id, unit_price, quantity
                ) VALUES (
                    99000, 9000, 99000, 0.99, 1
                )
                """
            )
        )


def _update_cross_table_commit(engine: Engine) -> None:
    with engine.begin() as connection:
        connection.execute(
            text("UPDATE invoice_line SET quantity = 3 WHERE invoice_line_id = 99000")
        )
        connection.execute(text("UPDATE invoice SET total = 2.97 WHERE invoice_id = 9000"))
        connection.execute(text("UPDATE track SET genre_id = 2 WHERE track_id = 99000"))
        connection.execute(text("UPDATE playlist SET name = 'CDC ✓' WHERE playlist_id = 99000"))


def _prime_toast_probe(engine: Engine) -> None:
    with engine.begin() as connection:
        connection.execute(
            text("UPDATE track SET composer = :composer WHERE track_id = 99000"),
            {"composer": TOAST_PROBE_COMPOSER},
        )
        storage = connection.execute(
            text(
                """
                SELECT a.attstorage, pg_catalog.octet_length(t.composer)
                FROM pg_catalog.pg_attribute AS a
                CROSS JOIN track AS t
                WHERE a.attrelid = 'track'::pg_catalog.regclass
                  AND a.attname = 'composer'
                  AND t.track_id = 99000
                """
            )
        ).one()
    assert storage == ("e", len(TOAST_PROBE_COMPOSER))


def _delete_cross_table_commit(engine: Engine) -> None:
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM invoice_line WHERE invoice_line_id = 99000"))
        connection.execute(text("DELETE FROM invoice WHERE invoice_id = 9000"))
        connection.execute(text("DELETE FROM customer WHERE customer_id IN (9000, 9002)"))
        connection.execute(
            text("DELETE FROM playlist_track WHERE playlist_id = 99000 AND track_id = 99000")
        )
        connection.execute(text("DELETE FROM playlist WHERE playlist_id = 99000"))
        connection.execute(text("DELETE FROM track WHERE track_id = 99000"))
        connection.execute(text("DELETE FROM album WHERE album_id = 99000"))
        connection.execute(text("DELETE FROM artist WHERE artist_id = 99000"))


def _rollback_cross_table_write(engine: Engine) -> None:
    with engine.connect() as connection:
        transaction = connection.begin()
        connection.execute(
            text(
                """
                INSERT INTO customer (
                    customer_id, first_name, last_name, email
                ) VALUES (
                    9001, 'Rolled', 'Back', 'rolled.back@example.test'
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice (
                    invoice_id, customer_id, invoice_date, total
                ) VALUES (
                    9001, 9001, TIMESTAMP '2026-07-25 12:01:00', 1.98
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice_line (
                    invoice_line_id, invoice_id, track_id, unit_price, quantity
                ) VALUES (
                    99001, 9001, 2, 0.99, 2
                )
                """
            )
        )
        transaction.rollback()


def _commit_rollback_barrier(engine: Engine) -> None:
    """Commit later rows on every rolled-back connector to prove WAL advancement."""

    with engine.begin() as connection:
        connection.execute(
            text(
                """
                INSERT INTO customer (
                    customer_id, first_name, last_name, email, support_rep_id
                ) VALUES (
                    9003, 'Barrier', 'Committed', 'barrier@example.test', 3
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice (
                    invoice_id, customer_id, invoice_date, billing_country, total
                ) VALUES (
                    9003, 9003, TIMESTAMP '2026-07-25 12:03:00', 'Barrierland', 0.99
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice_line (
                    invoice_line_id, invoice_id, track_id, unit_price, quantity
                ) VALUES (
                    99003, 9003, 2, 0.99, 1
                )
                """
            )
        )


def _write_while_paused(engine: Engine) -> None:
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                INSERT INTO invoice (
                    invoice_id, customer_id, invoice_date, total
                ) VALUES (
                    9010, 1, TIMESTAMP '2026-07-25 12:10:00', 1.98
                )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO invoice_line (
                    invoice_line_id, invoice_id, track_id, unit_price, quantity
                ) VALUES (
                    99010, 9010, 2, 0.99, 2
                )
                """
            )
        )


@pytest.mark.e2e
def test_stock_runtime_rejects_native_postgres_cdc_without_pipeline_mutation(
    backend: FelderaBackend,
    runtime_expectation: RuntimeExpectation,
) -> None:
    """The stock 0.324 runtime must fail closed at its non-mutating probe."""

    if runtime_expectation.profile != "stock-negative":
        pytest.skip("stock incompatibility assertion belongs to the stock-negative profile")

    client = backend._client
    before = {pipeline.name for pipeline in client.pipelines()}

    report = backend.capabilities()

    after = {pipeline.name for pipeline in client.pipelines()}
    assert after == before
    assert report.identity.version == runtime_expectation.version
    assert report.identity.revision == runtime_expectation.revision
    assert report.identity.image_digest == runtime_expectation.image_digest
    assert report.identity.build_id == runtime_expectation.build_id
    assert report.identity.platform == runtime_expectation.platform
    assert report.native_postgres_cdc is NativePostgresCdcCapability.UNSUPPORTED
    assert report.reason == ("runtime cannot generate an input endpoint for postgres_cdc_input")


@pytest.mark.e2e
async def test_chinook_postgres_cdc_reaches_quiescent_batch_equality(
    live_config: LiveConfig,
    backend: FelderaBackend,
    runtime_expectation: RuntimeExpectation,
    record_property: Any,
) -> None:
    """Exercise snapshot, WAL changes, rollback, pause/resume, and forced stop."""

    if runtime_expectation.profile != "verified-positive":
        pytest.skip("positive CDC differential suite requires the verified-positive profile")

    capability = backend.capabilities()
    if capability.native_postgres_cdc is not NativePostgresCdcCapability.VERIFIED:
        pytest.fail(
            "verified-positive runtime failed its required capability probe: "
            f"capability; observed {capability.native_postgres_cdc.value}: "
            f"{capability.reason}"
        )
    assert capability.identity.version == runtime_expectation.version
    assert capability.identity.revision == runtime_expectation.revision
    assert capability.identity.image_digest == runtime_expectation.image_digest
    assert capability.identity.build_id == runtime_expectation.build_id
    assert capability.identity.platform == runtime_expectation.platform

    engine = create_engine(live_config.postgres_url, pool_pre_ping=True)
    async_engine = create_async_engine(live_config.postgres_url, pool_pre_ping=True)
    execution_pool = AsyncExecutionPool(
        max_mutation_concurrency=4,
        max_observation_concurrency=4,
    )
    prepared = None
    generation_two = None
    owns_pipeline_name = False
    try:
        _require_pipeline_name_unused(backend)
        owns_pipeline_name = True
        assert live_config.database_sentinel is not None
        assert live_config.destructive_database_ack is not None
        _reset_chinook(
            engine,
            expected_database_sentinel=live_config.database_sentinel,
            destructive_database_ack=live_config.destructive_database_ack,
        )
        sources = _configure_sources(engine, live_config.source_uri)
        pipeline = _pipeline(sources)
        ledger = AsyncPostgresDeploymentLedger(async_engine)
        async with async_engine.begin() as connection:
            for statement in ledger.setup_statements:
                await connection.exec_driver_sql(statement)
        runtime_identity = RuntimeIdentity(
            version=runtime_expectation.version,
            revision=runtime_expectation.revision,
            image_digest=runtime_expectation.image_digest,
            build_id=runtime_expectation.build_id,
            platform=runtime_expectation.platform,
        )

        async def resolve_source(_config: PostgresCDCConfig) -> AsyncEngine:
            return async_engine

        async_plan = await pipeline.plan_async(
            backend,
            generation=1,
            runtime_identity=runtime_identity,
            sdk_version=SDK_VERSION,
            alpha_accepted=True,
            postgres_connection_resolver=resolve_source,
            execution_pool=execution_pool,
        )
        assert async_plan.report.ready is True
        assert len(async_plan.report.sources) == 11
        assert len(async_plan.report.preflight) == 11
        assert all(item.ok for item in async_plan.report.preflight)

        prepared = await pipeline.prepare_async(
            backend,
            AsyncPostgresAdvisoryLock(async_engine),
            ledger,
            generation=1,
            runtime_identity=runtime_identity,
            sdk_version=SDK_VERSION,
            alpha_accepted=True,
            postgres_connection_resolver=resolve_source,
            readable_ledger=AsyncPostgresDeploymentLedgerReader(async_engine),
            cursor_signing_key=E2E_CURSOR_SIGNING_KEY,
            deployment_identity_key=E2E_DEPLOYMENT_IDENTITY_KEY,
            execution_pool=execution_pool,
            streaming_worker_ownership=StreamingWorkerOwnership.dedicated_process(
                "chinook-e2e-stream-worker"
            ),
        )
        assert prepared.report.ready is True
        assert len(prepared.report.sources) == 11
        assert len(prepared.report.preflight) == 11
        assert all(item.ok for item in prepared.report.preflight)
        assert live_config.source_uri not in repr(prepared)
        assert live_config.source_uri not in prepared.report.model_dump_json()
        before_apply = await prepared.inspect()
        assert before_apply.disposition is DeploymentDisposition.APPLY
        assert before_apply.authoritative is False

        deployed = await prepared.apply()
        assert deployed.deployment_identity == prepared._manifest.program_identity
        assert deployed.applied is True
        assert deployed.generation == 1
        assert (await prepared.apply()).applied is False

        exact = await prepared.inspect()
        assert exact.disposition is DeploymentDisposition.NOOP
        with engine.connect() as connection:
            ledger_row = connection.execute(
                text(
                    f"SELECT generation, manifest_hash FROM {ledger.qualified_table} "
                    "WHERE pipeline_name = :pipeline_name"
                ),
                {"pipeline_name": PIPELINE_NAME},
            ).one()
        assert ledger_row == (1, exact.desired_manifest_hash)
        with engine.connect() as connection:
            fixture_counts = {
                table_name: int(
                    connection.execute(text(f'SELECT COUNT(*) FROM "{table_name}"')).scalar_one()
                )
                for table_name in SOURCE_TABLES
            }
        assert fixture_counts == EXPECTED_SOURCE_COUNTS
        assert sum(fixture_counts.values()) == 198

        started = await prepared.start(
            resnapshot_acknowledged=True,
            wait=True,
            timeout_s=180,
        )
        assert started.state is PipelineState.RUNNING
        initial = _await_convergence(engine, backend)
        record_property("initial_snapshot_convergence", json.dumps(asdict(initial)))
        for view_name in BASE_VIEW_NAMES:
            expected_rows = _postgres_rows(engine, view_name)
            actual_rows = _feldera_rows(backend, view_name)
            assert actual_rows == expected_rows
            record_property(f"{view_name}_row_count", str(len(actual_rows)))
            record_property(
                f"{view_name}_sha256",
                hashlib.sha256(
                    json.dumps(
                        actual_rows,
                        ensure_ascii=False,
                        separators=(",", ":"),
                        sort_keys=True,
                    ).encode("utf-8")
                ).hexdigest(),
            )
        cardinality = {
            row["source_name"]: row["row_count"]
            for row in _feldera_rows(backend, "source_cardinality")
        }
        assert cardinality == EXPECTED_SOURCE_COUNTS
        employee_rows = _feldera_rows(backend, "employee_directory")
        assert len(employee_rows) == EXPECTED_SOURCE_COUNTS["employee"]
        assert next(row for row in employee_rows if row["employee_id"] == 1)["reports_to"] is None
        assert (
            next(row for row in employee_rows if row["employee_id"] == 1)["birth_date"]
            == "1962-02-18T00:00:00"
        )
        initial_customer_rows = _feldera_rows(backend, "customer_support")
        assert (
            next(row for row in initial_customer_rows if row["customer_id"] == 1)["first_name"]
            == "Luís"
        )
        assert (
            next(row for row in initial_customer_rows if row["customer_id"] == 2)["company"] == ""
        )
        assert (
            next(row for row in initial_customer_rows if row["customer_id"] == 2)[
                "support_hire_date"
            ]
            == "2003-10-17T00:00:00"
        )

        _insert_cross_table_commit(engine)
        inserted = _await_convergence(engine, backend)
        record_property("cross_table_insert_convergence", json.dumps(asdict(inserted)))
        invoice_rows = _feldera_rows(backend, "invoice_totals")
        assert any(row["invoice_id"] == 9000 for row in invoice_rows)
        inserted_track = next(
            row for row in _feldera_rows(backend, "track_catalog") if row["track_id"] == 99000
        )
        assert inserted_track["artist_name"] == "Élan 空"
        assert inserted_track["composer"] is None
        assert inserted_track["bytes"] is None
        no_invoice_customer = next(
            row for row in _feldera_rows(backend, "customer_support") if row["customer_id"] == 9002
        )
        assert no_invoice_customer["last_name"] == "空"
        assert no_invoice_customer["company"] == ""
        assert no_invoice_customer["state"] is None
        assert no_invoice_customer["invoice_count"] == 0
        inserted_playlist = next(
            row for row in _feldera_rows(backend, "playlist_tracks") if row["playlist_id"] == 99000
        )
        assert inserted_playlist["playlist_name"] == ""

        _prime_toast_probe(engine)
        toast_primed = _await_convergence(engine, backend)
        record_property("toast_value_convergence", json.dumps(asdict(toast_primed)))
        primed_track = next(
            row for row in _feldera_rows(backend, "track_catalog") if row["track_id"] == 99000
        )
        assert primed_track["composer"] == TOAST_PROBE_COMPOSER

        _update_cross_table_commit(engine)
        updated = _await_convergence(engine, backend)
        record_property(
            "cross_table_unchanged_toast_update_convergence",
            json.dumps(asdict(updated)),
        )
        changed = next(
            row for row in _feldera_rows(backend, "invoice_totals") if row["invoice_id"] == 9000
        )
        assert changed["declared_total"] == "2.97"
        assert changed["computed_total"] == "2.97"
        moved_track = next(
            row for row in _feldera_rows(backend, "track_catalog") if row["track_id"] == 99000
        )
        assert moved_track["genre_id"] == 2
        assert moved_track["composer"] == TOAST_PROBE_COMPOSER
        moved_playlist = next(
            row for row in _feldera_rows(backend, "playlist_tracks") if row["playlist_id"] == 99000
        )
        assert moved_playlist["playlist_name"] == "CDC ✓"

        _delete_cross_table_commit(engine)
        deleted = _await_convergence(engine, backend)
        record_property("cross_table_delete_convergence", json.dumps(asdict(deleted)))
        assert not any(
            row["invoice_id"] == 9000 for row in _feldera_rows(backend, "invoice_totals")
        )
        assert not any(row["track_id"] == 99000 for row in _feldera_rows(backend, "track_catalog"))

        _rollback_cross_table_write(engine)
        _commit_rollback_barrier(engine)
        rolled_back = _await_convergence(engine, backend)
        record_property("rollback_stability", json.dumps(asdict(rolled_back)))
        assert any(row["customer_id"] == 9003 for row in _feldera_rows(backend, "customer_sales"))
        assert any(row["invoice_id"] == 9003 for row in _feldera_rows(backend, "invoice_totals"))
        assert not any(
            row["customer_id"] == 9001 for row in _feldera_rows(backend, "customer_sales")
        )
        assert not any(
            row["invoice_id"] == 9001 for row in _feldera_rows(backend, "invoice_totals")
        )

        paused = await prepared.pause(wait=True, timeout_s=180)
        assert paused.state is PipelineState.PAUSED
        _write_while_paused(engine)
        assert not any(
            row["invoice_id"] == 9010 for row in _feldera_rows(backend, "invoice_totals")
        )
        resumed_action = await prepared.resume(wait=True, timeout_s=180)
        assert resumed_action.state is PipelineState.RUNNING
        resumed = _await_convergence(engine, backend)
        record_property("pause_resume_convergence", json.dumps(asdict(resumed)))
        assert any(row["invoice_id"] == 9010 for row in _feldera_rows(backend, "invoice_totals"))
        assert (await prepared.status()).state is PipelineState.RUNNING
        direct_snapshot = await prepared.service.snapshot(
            "source_cardinality",
            limit=100,
        )
        assert direct_snapshot.row_count == len(SOURCE_TABLES)

        app = FastAPI()
        app.include_router(
            create_router(
                prepared.service,
                async_inspection_provider=prepared.inspect,
                allow_unauthenticated=True,
            )
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://pgviewkit.test",
        ) as client:
            deployment_response = await client.get("/pgviewkit/deployment")
            assert deployment_response.status_code == 200
            assert deployment_response.json()["disposition"] == "noop"
            assert deployment_response.json()["authoritative"] is False

            views_response = await client.get("/pgviewkit/views")
            assert views_response.status_code == 200
            assert set(views_response.json()["views"]) == set(BASE_VIEW_NAMES)

            first_page = await client.get(
                "/pgviewkit/views/playlist_tracks",
                params={"limit": 2},
            )
            assert first_page.status_code == 200
            first_payload = first_page.json()
            assert len(first_payload["rows"]) == 2
            assert first_payload["next_cursor"]
            second_page = await client.get(
                "/pgviewkit/views/playlist_tracks",
                params={"limit": 2, "cursor": first_payload["next_cursor"]},
            )
            assert second_page.status_code == 200
            first_keys = {(row["playlist_id"], row["track_id"]) for row in first_payload["rows"]}
            second_keys = {
                (row["playlist_id"], row["track_id"]) for row in second_page.json()["rows"]
            }
            assert first_keys.isdisjoint(second_keys)

            customer_snapshot = await client.get(
                "/pgviewkit/views/customer_support",
                params={"limit": 100},
            )
            assert customer_snapshot.status_code == 200
            customer_payload = customer_snapshot.json()
            expected_customer_support = _postgres_rows(engine, "customer_support")
            assert len(expected_customer_support) == 6
            assert customer_payload["row_count"] == len(expected_customer_support)
            assert (
                _normalize_rows(
                    customer_payload["rows"],
                    key=VIEW_KEYS["customer_support"],
                )
                == expected_customer_support
            )
            events = await client.get(
                "/pgviewkit/views/customer_sales/events",
                params={
                    "include_snapshot": False,
                    "timeout_s": 5,
                    "max_batches": 1,
                },
            )
            assert events.status_code == 200
            assert events.headers["content-type"].startswith("text/event-stream")
            assert "event: resync_required" in events.text
            assert '"kind":"resync_required"' in events.text

        async def first_best_effort_batch() -> Any:
            stream = prepared.service.subscribe(
                "customer_sales",
                include_snapshot=False,
                reliable=False,
                timeout_s=5,
                max_batches=1,
            )
            try:
                return await anext(stream)
            finally:
                await stream.aclose()

        first_batch = await first_best_effort_batch()
        assert first_batch.kind is SubscriptionMessageKind.RESYNC_REQUIRED

        stopped = await prepared.shutdown(
            # Feldera Community 0.324 rejects graceful stop as an
            # enterprise-only feature. A forced stop loses DBSP storage while
            # native ETL cursor state remains in PostgreSQL.
            force=True,
            wait=True,
            timeout_s=180,
        )
        assert stopped.state is PipelineState.STOPPED
        with pytest.raises(
            ControllerCompatibilityError,
            match="verified full PostgreSQL CDC resnapshot",
        ):
            await prepared.start(
                resnapshot_acknowledged=True,
                wait=True,
                timeout_s=30,
            )

        upgraded_pipeline = _pipeline(sources, include_upgrade_view=True)
        generation_two = await upgraded_pipeline.prepare_async(
            backend,
            AsyncPostgresAdvisoryLock(async_engine),
            ledger,
            generation=2,
            runtime_identity=runtime_identity,
            sdk_version=SDK_VERSION,
            alpha_accepted=True,
            resnapshot_acknowledged=True,
            postgres_connection_resolver=resolve_source,
            readable_ledger=AsyncPostgresDeploymentLedgerReader(async_engine),
            cursor_signing_key=E2E_CURSOR_SIGNING_KEY,
            deployment_identity_key=E2E_DEPLOYMENT_IDENTITY_KEY,
            execution_pool=execution_pool,
            streaming_worker_ownership=StreamingWorkerOwnership.dedicated_process(
                "chinook-e2e-stream-worker"
            ),
        )
        transition_token = await generation_two.reset_for_resnapshot(
            prior=prepared,
            destructive_acknowledged=True,
        )
        assert all(
            [
                await postgres_cdc_state_is_reset_async(
                    async_engine,
                    (binding.config,),
                )
                for binding in sources
            ]
        )
        advanced = await generation_two.apply(resnapshot_token=transition_token)
        assert advanced.applied is True
        assert advanced.generation == 2
        restarted = await generation_two.start(
            resnapshot_acknowledged=True,
            resnapshot_token=transition_token,
            wait=True,
            timeout_s=180,
        )
        assert restarted.state is PipelineState.RUNNING
        upgraded = _await_convergence(
            engine,
            backend,
            view_names=UPGRADE_VIEW_NAMES,
            timeout_seconds=180,
        )
        record_property("generation_two_full_resnapshot", json.dumps(asdict(upgraded)))
        for view_name in UPGRADE_VIEW_NAMES:
            assert _feldera_rows(backend, view_name) == _postgres_rows(
                engine,
                view_name,
            )
        assert len(_feldera_rows(backend, "album_track_summary")) == EXPECTED_SOURCE_COUNTS["album"]

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://pgviewkit.test",
        ) as old_client:
            assert (await old_client.get("/pgviewkit/health")).status_code == 503

        upgraded_app = FastAPI()
        upgraded_app.include_router(
            create_router(
                generation_two.service,
                async_inspection_provider=generation_two.inspect,
                allow_unauthenticated=True,
            )
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=upgraded_app),
            base_url="http://pgviewkit.test",
        ) as upgraded_client:
            response = await upgraded_client.get("/pgviewkit/views")
            assert response.status_code == 200
            assert set(response.json()["views"]) == set(UPGRADE_VIEW_NAMES)
            summary = await upgraded_client.get(
                "/pgviewkit/views/album_track_summary",
                params={"limit": 100},
            )
            assert summary.status_code == 200
            assert summary.json()["row_count"] == EXPECTED_SOURCE_COUNTS["album"]

        terminal = await generation_two.shutdown(
            force=True,
            wait=True,
            timeout_s=180,
        )
        assert terminal.state is PipelineState.STOPPED
        deleted = await generation_two.decommission(
            destructive_acknowledged=True,
        )
        assert deleted.existed is True
        with engine.connect() as connection:
            tombstone = connection.execute(
                text(
                    f"SELECT generation, decommissioned "
                    f"FROM {ledger.qualified_table} "
                    "WHERE pipeline_name = :pipeline_name"
                ),
                {"pipeline_name": PIPELINE_NAME},
            ).one()
            ownership_count = int(
                connection.execute(
                    text(
                        f"SELECT COUNT(*) FROM {ledger.qualified_ownership_table} "
                        "WHERE pipeline_name = :pipeline_name"
                    ),
                    {"pipeline_name": PIPELINE_NAME},
                ).scalar_one()
            )
        assert tombstone == (2, True)
        assert ownership_count == 0
    finally:
        try:
            if generation_two is not None:
                await generation_two.aclose()
            if prepared is not None:
                await prepared.aclose()
        finally:
            try:
                await execution_pool.aclose()
            finally:
                try:
                    if owns_pipeline_name:
                        _delete_pipeline(backend)
                finally:
                    try:
                        await async_engine.dispose()
                    finally:
                        engine.dispose()
