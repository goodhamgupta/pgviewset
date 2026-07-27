"""Immutable values used by the loader and reference implementation."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal


@dataclass(frozen=True, order=True, slots=True)
class Vaccination:
    """One source row.

    ``source_ordinal`` preserves CSV order for tutorial 1 and batching for
    tutorial 9.  The row's identity is ``(location, report_date)``; the ordinal
    is independently unique but is not used as the source primary key.
    """

    location: str
    report_date: date
    source_ordinal: int
    daily_vaccinations: int | None

    @property
    def key(self) -> tuple[str, date]:
        return self.location, self.report_date

    def as_insert_values(self) -> dict[str, object]:
        return {
            "location": self.location,
            "report_date": self.report_date,
            "source_ordinal": self.source_ordinal,
            "daily_vaccinations": self.daily_vaccinations,
        }


@dataclass(frozen=True, order=True, slots=True)
class Population:
    location: str
    population: int

    def as_insert_values(self) -> dict[str, object]:
        return {
            "location": self.location,
            "population": self.population,
        }


@dataclass(frozen=True, order=True, slots=True)
class InputRecord:
    source_ordinal: int
    location: str
    report_date: date
    epoch_day: int
    daily_vaccinations: int | None


@dataclass(frozen=True, order=True, slots=True)
class CountResult:
    metric_id: int
    record_count: int


@dataclass(frozen=True, order=True, slots=True)
class MonthlyTotal:
    location: str
    report_year: int
    report_month: int
    monthly_total: int

    @property
    def key(self) -> tuple[str, int, int]:
        return self.location, self.report_year, self.report_month

    @property
    def month_ordinal(self) -> int:
        return self.report_year * 12 + (self.report_month - 1)


@dataclass(frozen=True, order=True, slots=True)
class RollingAverage:
    location: str
    report_year: int
    report_month: int
    rolling_average: int

    @property
    def key(self) -> tuple[str, int, int]:
        return self.location, self.report_year, self.report_month


@dataclass(frozen=True, order=True, slots=True)
class MonthlyWithAverage:
    location: str
    report_year: int
    report_month: int
    monthly_total: int
    rolling_average: int


@dataclass(frozen=True, order=True, slots=True)
class TopMonth:
    location: str
    report_year: int
    report_month: int
    monthly_total: int
    top_rank: int

    @property
    def identity(self) -> tuple[str, int, int, int]:
        return (
            self.location,
            self.report_year,
            self.report_month,
            self.monthly_total,
        )


@dataclass(frozen=True, order=True, slots=True)
class VaccinationRate:
    location: str
    report_year: int
    report_month: int
    cumulative_vaccinations: int
    population: int

    @property
    def percent(self) -> Decimal:
        return Decimal(self.cumulative_vaccinations) * Decimal(100) / Decimal(self.population)


@dataclass(frozen=True, order=True, slots=True)
class SignedTopMonth:
    location: str
    report_year: int
    report_month: int
    monthly_total: int
    weight: int


@dataclass(frozen=True, slots=True)
class IncrementalStep:
    step: int
    input_count: int
    changes: tuple[SignedTopMonth, ...]
