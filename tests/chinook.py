"""SQLAlchemy schema and deterministic loader for the Chinook micro fixture."""

from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
)
from sqlalchemy.engine import Connection, Engine

DATA_PATH = Path(__file__).parent / "data" / "chinook-v1.4.5-micro.json"


def chinook_metadata() -> MetaData:
    metadata = MetaData()

    genre = Table(
        "genre",
        metadata,
        Column("genre_id", Integer, primary_key=True),
        Column("name", String(120)),
    )
    media_type = Table(
        "media_type",
        metadata,
        Column("media_type_id", Integer, primary_key=True),
        Column("name", String(120)),
    )
    artist = Table(
        "artist",
        metadata,
        Column("artist_id", Integer, primary_key=True),
        Column("name", String(120)),
    )
    album = Table(
        "album",
        metadata,
        Column("album_id", Integer, primary_key=True),
        Column("title", String(160), nullable=False),
        Column("artist_id", ForeignKey(artist.c.artist_id), nullable=False),
    )
    track = Table(
        "track",
        metadata,
        Column("track_id", Integer, primary_key=True),
        Column("name", String(200), nullable=False),
        Column("album_id", ForeignKey(album.c.album_id)),
        Column("media_type_id", ForeignKey(media_type.c.media_type_id), nullable=False),
        Column("genre_id", ForeignKey(genre.c.genre_id)),
        Column("composer", String(220)),
        Column("milliseconds", Integer, nullable=False),
        Column("bytes", BigInteger),
        Column("unit_price", Numeric(10, 2), nullable=False),
    )
    employee = Table(
        "employee",
        metadata,
        Column("employee_id", Integer, primary_key=True),
        Column("last_name", String(20), nullable=False),
        Column("first_name", String(20), nullable=False),
        Column("title", String(30)),
        Column("reports_to", ForeignKey("employee.employee_id")),
        Column("birth_date", DateTime),
        Column("hire_date", DateTime),
        Column("address", String(70)),
        Column("city", String(40)),
        Column("state", String(40)),
        Column("country", String(40)),
        Column("postal_code", String(10)),
        Column("phone", String(24)),
        Column("fax", String(24)),
        Column("email", String(60)),
    )
    customer = Table(
        "customer",
        metadata,
        Column("customer_id", Integer, primary_key=True),
        Column("first_name", String(40), nullable=False),
        Column("last_name", String(20), nullable=False),
        Column("company", String(80)),
        Column("address", String(70)),
        Column("city", String(40)),
        Column("state", String(40)),
        Column("country", String(40)),
        Column("postal_code", String(10)),
        Column("phone", String(24)),
        Column("fax", String(24)),
        Column("email", String(60), nullable=False),
        Column("support_rep_id", ForeignKey(employee.c.employee_id)),
    )
    invoice = Table(
        "invoice",
        metadata,
        Column("invoice_id", Integer, primary_key=True),
        Column("customer_id", ForeignKey(customer.c.customer_id), nullable=False),
        Column("invoice_date", DateTime, nullable=False),
        Column("billing_address", String(70)),
        Column("billing_city", String(40)),
        Column("billing_state", String(40)),
        Column("billing_country", String(40)),
        Column("billing_postal_code", String(10)),
        Column("total", Numeric(10, 2), nullable=False),
    )
    Table(
        "invoice_line",
        metadata,
        Column("invoice_line_id", Integer, primary_key=True),
        Column("invoice_id", ForeignKey(invoice.c.invoice_id), nullable=False),
        Column("track_id", ForeignKey(track.c.track_id), nullable=False),
        Column("unit_price", Numeric(10, 2), nullable=False),
        Column("quantity", Integer, nullable=False),
    )
    playlist = Table(
        "playlist",
        metadata,
        Column("playlist_id", Integer, primary_key=True),
        Column("name", String(120)),
    )
    Table(
        "playlist_track",
        metadata,
        Column("playlist_id", ForeignKey(playlist.c.playlist_id), primary_key=True),
        Column("track_id", ForeignKey(track.c.track_id), primary_key=True),
    )
    return metadata


TABLE_NAME_MAP = {
    "Genre": "genre",
    "MediaType": "media_type",
    "Artist": "artist",
    "Album": "album",
    "Track": "track",
    "Employee": "employee",
    "Customer": "customer",
    "Invoice": "invoice",
    "InvoiceLine": "invoice_line",
    "Playlist": "playlist",
    "PlaylistTrack": "playlist_track",
}

COLUMN_NAME_MAP = {
    "GenreId": "genre_id",
    "MediaTypeId": "media_type_id",
    "ArtistId": "artist_id",
    "AlbumId": "album_id",
    "TrackId": "track_id",
    "EmployeeId": "employee_id",
    "CustomerId": "customer_id",
    "InvoiceId": "invoice_id",
    "InvoiceLineId": "invoice_line_id",
    "PlaylistId": "playlist_id",
    "FirstName": "first_name",
    "LastName": "last_name",
    "ReportsTo": "reports_to",
    "BirthDate": "birth_date",
    "HireDate": "hire_date",
    "PostalCode": "postal_code",
    "SupportRepId": "support_rep_id",
    "Milliseconds": "milliseconds",
    "UnitPrice": "unit_price",
    "InvoiceDate": "invoice_date",
    "BillingAddress": "billing_address",
    "BillingCity": "billing_city",
    "BillingState": "billing_state",
    "BillingCountry": "billing_country",
    "BillingPostalCode": "billing_postal_code",
}

DATETIME_COLUMNS = {"birth_date", "hire_date", "invoice_date"}
DECIMAL_COLUMNS = {"unit_price", "total"}


def _snake_name(name: str) -> str:
    return COLUMN_NAME_MAP.get(name, name.lower())


def _convert_row(row: dict[str, Any]) -> dict[str, Any]:
    converted = {_snake_name(name): value for name, value in row.items()}
    for name in DATETIME_COLUMNS & converted.keys():
        value = converted[name]
        if value:
            converted[name] = datetime.fromisoformat(value)
        else:
            converted[name] = None
    for name in DECIMAL_COLUMNS & converted.keys():
        converted[name] = Decimal(converted[name])
    return converted


def load_chinook(connection_or_engine: Connection | Engine) -> None:
    fixture = json.loads(DATA_PATH.read_text(encoding="utf-8"))
    metadata = chinook_metadata()
    owns_connection = isinstance(connection_or_engine, Engine)
    connection = connection_or_engine.connect() if owns_connection else connection_or_engine
    transaction = connection.begin() if owns_connection else None
    try:
        metadata.create_all(connection)
        for fixture_name, rows in fixture.items():
            if rows:
                connection.execute(
                    metadata.tables[TABLE_NAME_MAP[fixture_name]].insert(),
                    [_convert_row(row) for row in rows],
                )
        if transaction is not None:
            transaction.commit()
    except BaseException:
        if transaction is not None:
            transaction.rollback()
        raise
    finally:
        if owns_connection:
            connection.close()
