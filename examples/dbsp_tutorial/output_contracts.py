"""Compiler-authenticated output contracts for the composed tutorial pipeline."""

from __future__ import annotations

from pgviewkit.schema import FelderaField, FelderaSqlType, FelderaType, OutputSchema


def _field(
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


def _location() -> FelderaField:
    return _field(
        "location",
        FelderaSqlType.VARCHAR,
        nullable=False,
        precision=-1,
    )


def _report_year() -> FelderaField:
    return _field("report_year", FelderaSqlType.INTEGER, nullable=False)


def _report_month() -> FelderaField:
    return _field("report_month", FelderaSqlType.INTEGER, nullable=False)


def _monthly_total() -> FelderaField:
    return _field("monthly_total", FelderaSqlType.BIGINT, nullable=False)


T01_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        _field("source_ordinal", FelderaSqlType.BIGINT, nullable=False),
        _location(),
        _field("report_date", FelderaSqlType.DATE, nullable=False),
        _field("epoch_day", FelderaSqlType.INTEGER, nullable=False),
        _field("daily_vaccinations", FelderaSqlType.BIGINT, nullable=True),
    )
)

T02_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        _field("metric_id", FelderaSqlType.INTEGER, nullable=False),
        _field("record_count", FelderaSqlType.BIGINT, nullable=False),
    )
)

T03_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        _location(),
        _field("report_date", FelderaSqlType.DATE, nullable=False),
        _field("daily_vaccinations", FelderaSqlType.BIGINT, nullable=True),
        _field("source_ordinal", FelderaSqlType.BIGINT, nullable=False),
    )
)

T04_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        _location(),
        _report_year(),
        _report_month(),
        _monthly_total(),
    )
)

T05_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        _location(),
        _report_year(),
        _report_month(),
        _field("rolling_average", FelderaSqlType.BIGINT, nullable=True),
    )
)

T06_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        _location(),
        _report_year(),
        _report_month(),
        _monthly_total(),
        _field("rolling_average", FelderaSqlType.BIGINT, nullable=True),
    )
)

T07_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        _location(),
        _report_year(),
        _report_month(),
        _monthly_total(),
    )
)

T08_OUTPUT_SCHEMA = OutputSchema(
    columns=(
        _location(),
        _report_year(),
        _report_month(),
        _field("cumulative_vaccinations", FelderaSqlType.BIGINT, nullable=False),
        _field("population", FelderaSqlType.BIGINT, nullable=False),
    )
)


__all__ = [
    "T01_OUTPUT_SCHEMA",
    "T02_OUTPUT_SCHEMA",
    "T03_OUTPUT_SCHEMA",
    "T04_OUTPUT_SCHEMA",
    "T05_OUTPUT_SCHEMA",
    "T06_OUTPUT_SCHEMA",
    "T07_OUTPUT_SCHEMA",
    "T08_OUTPUT_SCHEMA",
]
