"""Build the exact compact vaccination fixture used by the DBSP tutorial.

Run this script through uv:

    uv run python scripts/build_dbsp_vaccinations_fixture.py \
      /path/to/pinned/vaccinations.csv \
      examples/dbsp_tutorial/data/vaccinations.csv

The input is the full OWID file at the pinned commit recorded below.  The
output keeps only fields consumed by DBSP tutorial examples 1 through 9.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
from collections import Counter
from pathlib import Path

SOURCE_SHA256 = "a685fa127b9c3b07191641f6346563e11ed7b2745fd5837d3ca7a5a39c2a4a13"
FIXTURE_SHA256 = "9e51e2117960f6da0e890d92d178084e563d77ef48221f25bb7cf795b984cc73"
SOURCE_HEADER = (
    "location",
    "iso_code",
    "date",
    "total_vaccinations",
    "people_vaccinated",
    "people_fully_vaccinated",
    "total_boosters",
    "daily_vaccinations_raw",
    "daily_vaccinations",
    "total_vaccinations_per_hundred",
    "people_vaccinated_per_hundred",
    "people_fully_vaccinated_per_hundred",
    "total_boosters_per_hundred",
    "daily_vaccinations_per_million",
    "daily_people_vaccinated",
    "daily_people_vaccinated_per_hundred",
)
FIXTURE_HEADER = ("location", "date", "daily_vaccinations")
LOCATIONS = (
    "England",
    "Northern Ireland",
    "Scotland",
    "United States",
    "Wales",
)
EXCLUDED_KEY = ("England", "2023-04-03")
EXPECTED_LOCATION_COUNTS = {
    "England": 813,
    "Northern Ireland": 851,
    "Scotland": 610,
    "United States": 878,
    "Wales": 809,
}
EXPECTED_SOURCE_ROWS = 169_304
EXPECTED_FIXTURE_ROWS = 3_961
EXPECTED_NULL_DAILY_VACCINATIONS = 12
EXPECTED_FIXTURE_BYTES = 110_492


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _read_source(path: Path) -> list[dict[str, str]]:
    source_bytes = path.read_bytes()
    observed_hash = _sha256(source_bytes)
    if observed_hash != SOURCE_SHA256:
        raise ValueError(
            f"source SHA-256 mismatch: expected {SOURCE_SHA256}, got {observed_hash}"
        )
    if not source_bytes.endswith(b"\n") or b"\r" in source_bytes:
        raise ValueError("source must use LF line endings and end with LF")

    with path.open(encoding="utf-8", newline="") as source:
        reader = csv.DictReader(source)
        if tuple(reader.fieldnames or ()) != SOURCE_HEADER:
            raise ValueError("source CSV header does not match the pinned schema")
        rows = list(reader)
    if len(rows) != EXPECTED_SOURCE_ROWS:
        raise ValueError(
            f"source row count mismatch: expected {EXPECTED_SOURCE_ROWS}, got {len(rows)}"
        )
    return rows


def _project(rows: list[dict[str, str]]) -> list[tuple[str, str, str]]:
    selected: list[tuple[str, str, str]] = []
    seen: set[tuple[str, str]] = set()
    for row in rows:
        location = row["location"]
        date = row["date"]
        if location not in LOCATIONS or (location, date) == EXCLUDED_KEY:
            continue
        key = (location, date)
        if key in seen:
            raise ValueError(f"duplicate fixture key: {key!r}")
        seen.add(key)
        selected.append((location, date, row["daily_vaccinations"]))

    if len(selected) != EXPECTED_FIXTURE_ROWS:
        raise ValueError(
            f"fixture row count mismatch: expected {EXPECTED_FIXTURE_ROWS}, got {len(selected)}"
        )
    counts = Counter(location for location, _, _ in selected)
    if dict(counts) != EXPECTED_LOCATION_COUNTS:
        raise ValueError(
            f"fixture location counts mismatch: expected {EXPECTED_LOCATION_COUNTS}, got {counts}"
        )
    nulls = sum(not daily for _, _, daily in selected)
    if nulls != EXPECTED_NULL_DAILY_VACCINATIONS:
        raise ValueError(
            "fixture null daily_vaccinations mismatch: "
            f"expected {EXPECTED_NULL_DAILY_VACCINATIONS}, got {nulls}"
        )
    return selected


def build_fixture(source: Path, output: Path) -> None:
    rows = _project(_read_source(source))
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8", newline="") as destination:
        writer = csv.writer(destination, lineterminator="\n")
        writer.writerow(FIXTURE_HEADER)
        writer.writerows(rows)

    fixture_bytes = output.read_bytes()
    if len(fixture_bytes) != EXPECTED_FIXTURE_BYTES:
        raise ValueError(
            "fixture byte count mismatch: "
            f"expected {EXPECTED_FIXTURE_BYTES}, got {len(fixture_bytes)}"
        )
    observed_hash = _sha256(fixture_bytes)
    if observed_hash != FIXTURE_SHA256:
        raise ValueError(
            f"fixture SHA-256 mismatch: expected {FIXTURE_SHA256}, got {observed_hash}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="full pinned OWID vaccinations.csv")
    parser.add_argument("output", type=Path, help="path for the compact fixture")
    args = parser.parse_args()
    build_fixture(args.source, args.output)


if __name__ == "__main__":
    main()
