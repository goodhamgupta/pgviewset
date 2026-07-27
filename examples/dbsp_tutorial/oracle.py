"""Independent, from-scratch reference results for tutorials 1 through 9.

This module intentionally imports neither PgViewKit nor SQLAlchemy.  E2E tests
compare Feldera snapshots with these ordinary Python computations so a shared
SQL/compiler mistake cannot make both sides agree.
"""

from __future__ import annotations

import csv
import hashlib
import json
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from .constants import (
    BATCH_SIZE,
    DEFAULT_FIXTURE_PATH,
    DEFAULT_SOURCE_METADATA_PATH,
    FIXTURE_BYTES,
    FIXTURE_MONTHLY_GROUPS,
    FIXTURE_NULL_DAILY_VACCINATIONS,
    FIXTURE_ROWS,
    FIXTURE_SHA256,
    FIXTURE_UK_ROWS,
    POPULATION_VALUES,
    UK_LOCATIONS,
)
from .domain import (
    CountResult,
    IncrementalStep,
    InputRecord,
    MonthlyTotal,
    MonthlyWithAverage,
    Population,
    RollingAverage,
    SignedTopMonth,
    TopMonth,
    Vaccination,
    VaccinationRate,
)

_CSV_HEADER = ("location", "date", "daily_vaccinations")
_EPOCH = date(1970, 1, 1)


@dataclass(frozen=True, slots=True)
class FixtureVerification:
    sha256: str
    byte_count: int
    row_count: int
    null_daily_vaccinations: int
    uk_row_count: int
    monthly_group_count: int


def read_vaccinations_csv(path: Path = DEFAULT_FIXTURE_PATH) -> tuple[Vaccination, ...]:
    """Parse the pinned fixture and enforce its source contracts."""

    rows: list[Vaccination] = []
    natural_keys: set[tuple[str, date]] = set()
    with path.open("r", encoding="utf-8", newline="") as input_file:
        reader = csv.DictReader(input_file)
        if tuple(reader.fieldnames or ()) != _CSV_HEADER:
            raise ValueError(
                f"unexpected vaccination CSV header: {tuple(reader.fieldnames or ())!r}"
            )
        for source_ordinal, raw in enumerate(reader, start=1):
            location = raw["location"].strip()
            if not location:
                raise ValueError(f"row {source_ordinal} has an empty location")
            try:
                report_date = date.fromisoformat(raw["date"])
            except ValueError as error:
                raise ValueError(f"row {source_ordinal} has an invalid date") from error
            raw_daily = raw["daily_vaccinations"].strip()
            daily_vaccinations = int(raw_daily) if raw_daily else None
            if daily_vaccinations is not None and daily_vaccinations < 0:
                raise ValueError(f"row {source_ordinal} has a negative daily vaccination count")
            key = location, report_date
            if key in natural_keys:
                raise ValueError(f"duplicate vaccination source key at row {source_ordinal}")
            natural_keys.add(key)
            rows.append(
                Vaccination(
                    location=location,
                    report_date=report_date,
                    source_ordinal=source_ordinal,
                    daily_vaccinations=daily_vaccinations,
                )
            )
    return tuple(rows)


def default_populations() -> tuple[Population, ...]:
    return tuple(Population(location, population) for location, population in POPULATION_VALUES)


def tutorial_1(rows: Sequence[Vaccination]) -> tuple[InputRecord, ...]:
    """Return the first five CSV-ordered records with DBSP epoch days."""

    return tuple(
        InputRecord(
            source_ordinal=row.source_ordinal,
            location=row.location,
            report_date=row.report_date,
            epoch_day=(row.report_date - _EPOCH).days,
            daily_vaccinations=row.daily_vaccinations,
        )
        for row in sorted(rows, key=lambda item: item.source_ordinal)[:5]
    )


def tutorial_2(rows: Sequence[Vaccination]) -> CountResult:
    return CountResult(metric_id=1, record_count=len(rows))


def tutorial_3(rows: Sequence[Vaccination]) -> tuple[Vaccination, ...]:
    selected = frozenset(UK_LOCATIONS)
    return tuple(row for row in rows if row.location in selected)


def tutorial_4(rows: Sequence[Vaccination]) -> tuple[MonthlyTotal, ...]:
    totals: defaultdict[tuple[str, int, int], int] = defaultdict(int)
    for row in tutorial_3(rows):
        totals[(row.location, row.report_date.year, row.report_date.month)] += (
            row.daily_vaccinations or 0
        )
    return tuple(
        MonthlyTotal(location, year, month, total)
        for (location, year, month), total in sorted(totals.items())
    )


def tutorial_5(rows: Sequence[Vaccination]) -> tuple[RollingAverage, ...]:
    """Compute a RANGE window over month ordinals, truncating toward zero."""

    monthly = tutorial_4(rows)
    by_location: defaultdict[str, dict[int, MonthlyTotal]] = defaultdict(dict)
    for item in monthly:
        by_location[item.location][item.month_ordinal] = item

    output: list[RollingAverage] = []
    for location in sorted(by_location):
        by_ordinal = by_location[location]
        for ordinal in sorted(by_ordinal):
            window = tuple(
                by_ordinal[candidate].monthly_total
                for candidate in range(ordinal - 2, ordinal + 1)
                if candidate in by_ordinal
            )
            current = by_ordinal[ordinal]
            output.append(
                RollingAverage(
                    location=current.location,
                    report_year=current.report_year,
                    report_month=current.report_month,
                    rolling_average=sum(window) // len(window),
                )
            )
    return tuple(output)


def tutorial_6(rows: Sequence[Vaccination]) -> tuple[MonthlyWithAverage, ...]:
    averages = {item.key: item.rolling_average for item in tutorial_5(rows)}
    return tuple(
        MonthlyWithAverage(
            location=item.location,
            report_year=item.report_year,
            report_month=item.report_month,
            monthly_total=item.monthly_total,
            rolling_average=averages[item.key],
        )
        for item in tutorial_4(rows)
    )


def tutorial_7(rows: Sequence[Vaccination]) -> tuple[TopMonth, ...]:
    """Return deterministic Top-3 rows for each location.

    The upstream Rust value orders by count, year, then month.  ``topk_desc``
    therefore chooses later year/month when counts tie.
    """

    grouped: defaultdict[str, list[MonthlyTotal]] = defaultdict(list)
    for item in tutorial_4(rows):
        grouped[item.location].append(item)

    output: list[TopMonth] = []
    for location in sorted(grouped):
        ranked = sorted(
            grouped[location],
            key=lambda item: (
                item.monthly_total,
                item.report_year,
                item.report_month,
            ),
            reverse=True,
        )
        output.extend(
            TopMonth(
                location=item.location,
                report_year=item.report_year,
                report_month=item.report_month,
                monthly_total=item.monthly_total,
                top_rank=rank,
            )
            for rank, item in enumerate(ranked[:3], start=1)
        )
    return tuple(output)


def tutorial_8(
    rows: Sequence[Vaccination],
    populations: Sequence[Population] | None = None,
) -> tuple[VaccinationRate, ...]:
    population_by_location = {
        item.location: item.population
        for item in (default_populations() if populations is None else populations)
    }
    cumulative: defaultdict[str, int] = defaultdict(int)
    output: list[VaccinationRate] = []
    for item in tutorial_4(rows):
        population = population_by_location.get(item.location)
        if population is None:
            continue
        cumulative[item.location] += item.monthly_total
        output.append(
            VaccinationRate(
                location=item.location,
                report_year=item.report_year,
                report_month=item.report_month,
                cumulative_vaccinations=cumulative[item.location],
                population=population,
            )
        )
    return tuple(output)


def batches(
    rows: Sequence[Vaccination],
    *,
    batch_size: int = BATCH_SIZE,
) -> Iterator[tuple[Vaccination, ...]]:
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    ordered = sorted(rows, key=lambda item: item.source_ordinal)
    for offset in range(0, len(ordered), batch_size):
        yield tuple(ordered[offset : offset + batch_size])


def signed_top_three_diff(
    previous: Sequence[TopMonth],
    current: Sequence[TopMonth],
) -> tuple[SignedTopMonth, ...]:
    """Subtract two Top-3 snapshots and return their consolidated Z-set delta."""

    old = Counter(item.identity for item in previous)
    new = Counter(item.identity for item in current)
    changes: list[SignedTopMonth] = []
    identities = sorted(
        old.keys() | new.keys(),
        key=lambda item: (item[0], item[3], item[1], item[2]),
    )
    for identity in identities:
        weight = new[identity] - old[identity]
        if weight:
            changes.append(SignedTopMonth(*identity, weight=weight))
    return tuple(changes)


def tutorial_9(
    rows: Sequence[Vaccination],
    *,
    batch_size: int = BATCH_SIZE,
) -> tuple[IncrementalStep, ...]:
    """Run tutorial 7 over growing prefixes and expose signed snapshot deltas."""

    accumulated: list[Vaccination] = []
    previous: tuple[TopMonth, ...] = ()
    output: list[IncrementalStep] = []
    for step, batch in enumerate(batches(rows, batch_size=batch_size), start=1):
        accumulated.extend(batch)
        current = tutorial_7(accumulated)
        output.append(
            IncrementalStep(
                step=step,
                input_count=len(batch),
                changes=signed_top_three_diff(previous, current),
            )
        )
        previous = current
    return tuple(output)


def verify_fixture(
    fixture_path: Path = DEFAULT_FIXTURE_PATH,
    metadata_path: Path = DEFAULT_SOURCE_METADATA_PATH,
) -> FixtureVerification:
    """Verify bytes, provenance metadata, source contracts, and tutorial totals."""

    fixture_bytes = fixture_path.read_bytes()
    digest = hashlib.sha256(fixture_bytes).hexdigest()
    rows = read_vaccinations_csv(fixture_path)
    uk_rows = tutorial_3(rows)
    monthly = tutorial_4(rows)
    verification = FixtureVerification(
        sha256=digest,
        byte_count=len(fixture_bytes),
        row_count=len(rows),
        null_daily_vaccinations=sum(row.daily_vaccinations is None for row in rows),
        uk_row_count=len(uk_rows),
        monthly_group_count=len(monthly),
    )
    expected = FixtureVerification(
        sha256=FIXTURE_SHA256,
        byte_count=FIXTURE_BYTES,
        row_count=FIXTURE_ROWS,
        null_daily_vaccinations=FIXTURE_NULL_DAILY_VACCINATIONS,
        uk_row_count=FIXTURE_UK_ROWS,
        monthly_group_count=FIXTURE_MONTHLY_GROUPS,
    )
    if verification != expected:
        raise ValueError(f"fixture verification mismatch: {verification!r}")

    metadata: Any = json.loads(metadata_path.read_text(encoding="utf-8"))
    if not isinstance(metadata, dict) or metadata.get("fixture", {}).get("sha256") != digest:
        raise ValueError("SOURCE.json does not identify the verified fixture")
    if metadata["fixture"].get("data_rows") != len(rows):
        raise ValueError("SOURCE.json fixture row count does not match the CSV")
    return verification


def top_month_identities(items: Iterable[TopMonth]) -> frozenset[tuple[str, int, int, int]]:
    """Normalize Top-3 snapshots for E2E equality checks."""

    return frozenset(item.identity for item in items)


__all__ = [
    "FixtureVerification",
    "batches",
    "default_populations",
    "read_vaccinations_csv",
    "signed_top_three_diff",
    "top_month_identities",
    "tutorial_1",
    "tutorial_2",
    "tutorial_3",
    "tutorial_4",
    "tutorial_5",
    "tutorial_6",
    "tutorial_7",
    "tutorial_8",
    "tutorial_9",
    "verify_fixture",
]
