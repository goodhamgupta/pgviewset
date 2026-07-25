#!/usr/bin/env python3
"""Build the deterministic, foreign-key-closed Chinook micro fixture.

The input is the unmodified ``ChinookData.json`` asset from Chinook v1.4.5.
The script intentionally does not download data: callers must supply the pinned
asset, whose SHA-256 is verified before any output is written.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

SOURCE_SHA256 = "2998161de437518e3447e779c7ce7418f081895e388081bff315f3c258752d8c"
SOURCE_URL = "https://github.com/lerocha/chinook-database/releases/download/v1.4.5/ChinookData.json"
SELECTED_INVOICE_IDS = frozenset({1, 12, 13, 14, 88, 98})
PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "Genre": ("GenreId",),
    "MediaType": ("MediaTypeId",),
    "Artist": ("ArtistId",),
    "Album": ("AlbumId",),
    "Track": ("TrackId",),
    "Employee": ("EmployeeId",),
    "Customer": ("CustomerId",),
    "Invoice": ("InvoiceId",),
    "InvoiceLine": ("InvoiceLineId",),
    "Playlist": ("PlaylistId",),
    "PlaylistTrack": ("PlaylistId", "TrackId"),
}
MONEY_FIELDS = {
    ("Track", "UnitPrice"),
    ("Invoice", "Total"),
    ("InvoiceLine", "UnitPrice"),
}


def _ids(rows: list[dict[str, Any]], field: str) -> set[int]:
    return {int(row[field]) for row in rows if row.get(field) is not None}


def _selected(
    rows: list[dict[str, Any]], field: str, values: set[int] | frozenset[int]
) -> list[dict[str, Any]]:
    return [row for row in rows if row.get(field) in values]


def _normalize_money(table: str, rows: list[dict[str, Any]]) -> None:
    for row in rows:
        for field, value in tuple(row.items()):
            if (table, field) in MONEY_FIELDS:
                row[field] = format(Decimal(str(value)), ".2f")


def _validate_keys(fixture: dict[str, list[dict[str, Any]]]) -> None:
    for table, rows in fixture.items():
        key_fields = PRIMARY_KEYS[table]
        keys = [tuple(row[field] for field in key_fields) for row in rows]
        if len(keys) != len(set(keys)):
            raise ValueError(f"{table} contains duplicate primary keys")


def build_fixture(source: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, Any]]]:
    invoices = _selected(source["Invoice"], "InvoiceId", SELECTED_INVOICE_IDS)
    invoice_lines = _selected(source["InvoiceLine"], "InvoiceId", SELECTED_INVOICE_IDS)

    customer_ids = _ids(invoices, "CustomerId")
    customers = _selected(source["Customer"], "CustomerId", customer_ids)

    employee_ids = _ids(customers, "SupportRepId")
    employees: list[dict[str, Any]] = []
    unseen = set(employee_ids)
    while unseen:
        new_rows = _selected(source["Employee"], "EmployeeId", unseen)
        employees.extend(new_rows)
        known = _ids(employees, "EmployeeId")
        unseen = _ids(new_rows, "ReportsTo") - known

    track_ids = _ids(invoice_lines, "TrackId")
    tracks = _selected(source["Track"], "TrackId", track_ids)
    album_ids = _ids(tracks, "AlbumId")
    albums = _selected(source["Album"], "AlbumId", album_ids)
    artist_ids = _ids(albums, "ArtistId")
    artists = _selected(source["Artist"], "ArtistId", artist_ids)
    genre_ids = _ids(tracks, "GenreId")
    genres = _selected(source["Genre"], "GenreId", genre_ids)
    media_type_ids = _ids(tracks, "MediaTypeId")
    media_types = _selected(source["MediaType"], "MediaTypeId", media_type_ids)

    playlist_tracks = _selected(source["PlaylistTrack"], "TrackId", track_ids)
    playlist_ids = _ids(playlist_tracks, "PlaylistId")
    playlists = _selected(source["Playlist"], "PlaylistId", playlist_ids)

    fixture = {
        "Genre": genres,
        "MediaType": media_types,
        "Artist": artists,
        "Album": albums,
        "Track": tracks,
        "Employee": employees,
        "Customer": customers,
        "Invoice": invoices,
        "InvoiceLine": invoice_lines,
        "Playlist": playlists,
        "PlaylistTrack": playlist_tracks,
    }

    # Deep-copy, normalize exact monetary values, and sort deterministically.
    fixture = json.loads(json.dumps(fixture, ensure_ascii=False))
    for table, rows in fixture.items():
        _normalize_money(table, rows)
        fields = PRIMARY_KEYS[table]
        rows.sort(key=lambda row, fields=fields: tuple(row[field] for field in fields))

    _validate_keys(fixture)
    return fixture


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("tests/data/chinook-v1.4.5-micro.json"),
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=Path("tests/data/SOURCE.json"),
    )
    args = parser.parse_args()

    source_bytes = args.source.read_bytes()
    actual_source_hash = hashlib.sha256(source_bytes).hexdigest()
    if actual_source_hash != SOURCE_SHA256:
        raise SystemExit(
            f"source SHA-256 mismatch: expected {SOURCE_SHA256}, got {actual_source_hash}"
        )

    source = json.loads(source_bytes)
    fixture = build_fixture(source)
    output_bytes = (
        json.dumps(fixture, ensure_ascii=False, indent=2, sort_keys=False) + "\n"
    ).encode()
    output_hash = hashlib.sha256(output_bytes).hexdigest()

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(output_bytes)
    manifest = {
        "dataset": "Chinook",
        "version": "1.4.5",
        "license": "MIT",
        "source_url": SOURCE_URL,
        "source_sha256": SOURCE_SHA256,
        "selected_invoice_ids": sorted(SELECTED_INVOICE_IDS),
        "foreign_key_closure": True,
        "includes_playlist_extension": True,
        "row_counts": {table: len(rows) for table, rows in fixture.items()},
        "total_rows": sum(map(len, fixture.values())),
        "fixture_sha256": output_hash,
        "money_encoding": "decimal strings",
        "generator": "scripts/build_chinook_fixture.py",
    }
    args.manifest.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )

    print(f"wrote {args.output} ({manifest['total_rows']} rows, sha256={output_hash})")
    print(f"wrote {args.manifest}")


if __name__ == "__main__":
    main()
