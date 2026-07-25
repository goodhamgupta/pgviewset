from __future__ import annotations

import hashlib
import json

from tests.chinook import DATA_PATH, chinook_metadata


def test_fixture_matches_provenance_manifest() -> None:
    manifest_path = DATA_PATH.parent / "SOURCE.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    fixture_bytes = DATA_PATH.read_bytes()
    fixture = json.loads(fixture_bytes)

    assert hashlib.sha256(fixture_bytes).hexdigest() == manifest["fixture_sha256"]
    assert sum(len(rows) for rows in fixture.values()) == manifest["total_rows"] == 198
    assert {table: len(rows) for table, rows in fixture.items()} == manifest["row_counts"]
    assert manifest["source_sha256"] == (
        "2998161de437518e3447e779c7ce7418f081895e388081bff315f3c258752d8c"
    )


def test_fixture_schema_has_join_and_composite_key_coverage() -> None:
    metadata = chinook_metadata()

    assert len(metadata.tables) == 11
    assert [column.name for column in metadata.tables["playlist_track"].primary_key] == [
        "playlist_id",
        "track_id",
    ]
    assert len(metadata.tables["invoice_line"].foreign_keys) == 2
    assert len(metadata.tables["track"].foreign_keys) == 3
