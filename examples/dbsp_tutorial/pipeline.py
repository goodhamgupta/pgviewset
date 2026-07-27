"""One composed native-PostgreSQL PgViewKit program for tutorials 1-9."""

from __future__ import annotations

import sqlalchemy as sa

from pgviewkit import (
    CompilationProfile,
    NativePostgresPipeline,
    NativePostgresSourceBinding,
    PostgresCDCConfig,
    format_postgres_relation,
    normalize_postgres_relation,
)

from .constants import (
    DEFAULT_POPULATIONS_PUBLICATION,
    DEFAULT_VACCINATIONS_PUBLICATION,
    POPULATIONS_SOURCE_NAME,
    POPULATIONS_TABLE_NAME,
    SOURCE_SCHEMA,
    VACCINATIONS_SOURCE_NAME,
    VACCINATIONS_TABLE_NAME,
)
from .schema import populations, vaccinations
from .t01_input import VIEW as T01_VIEW
from .t02_execution import VIEW as T02_VIEW
from .t03_filter import VIEW as T03_VIEW
from .t04_aggregation import VIEW as T04_VIEW
from .t05_rolling_average import VIEW as T05_VIEW
from .t06_join import VIEW as T06_VIEW
from .t07_topk import VIEW as T07_VIEW
from .t08_population_join import VIEW as T08_VIEW

DEFAULT_PIPELINE_NAME = "pgviewkit_dbsp_tutorial"

TUTORIAL_VIEWS = (
    T01_VIEW,
    T02_VIEW,
    T03_VIEW,
    T04_VIEW,
    T05_VIEW,
    T06_VIEW,
    T07_VIEW,
    T08_VIEW,
)


def build_source_bindings(
    source_uri: str,
    *,
    source_schema: str = SOURCE_SCHEMA,
    vaccinations_publication: str = DEFAULT_VACCINATIONS_PUBLICATION,
    populations_publication: str = DEFAULT_POPULATIONS_PUBLICATION,
) -> tuple[NativePostgresSourceBinding, NativePostgresSourceBinding]:
    """Bind the declared SQLAlchemy tables to independent CDC connectors.

    ``source_schema`` remaps both declared tables and CDC relations for an
    isolated deployment; it defaults to ``public``.
    """

    vaccination_relation = format_postgres_relation(f"{source_schema}.{VACCINATIONS_TABLE_NAME}")
    population_relation = format_postgres_relation(f"{source_schema}.{POPULATIONS_TABLE_NAME}")
    normalized_schema, _ = normalize_postgres_relation(vaccination_relation)
    population_schema, _ = normalize_postgres_relation(population_relation)
    if population_schema != normalized_schema:
        raise ValueError("tutorial source relations must use one PostgreSQL schema")
    if normalized_schema == SOURCE_SCHEMA:
        declared_vaccinations = vaccinations
        declared_populations = populations
    else:
        source_metadata = sa.MetaData()
        declared_vaccinations = vaccinations.to_metadata(
            source_metadata,
            schema=normalized_schema,
        )
        declared_populations = populations.to_metadata(
            source_metadata,
            schema=normalized_schema,
        )

    vaccination_config = PostgresCDCConfig(
        uri=source_uri,
        publication=vaccinations_publication,
        source_table=vaccination_relation,
    )
    population_config = PostgresCDCConfig(
        uri=source_uri,
        publication=populations_publication,
        source_table=population_relation,
    )
    return (
        NativePostgresSourceBinding.from_table(
            declared_vaccinations,
            vaccination_config,
            source_name=VACCINATIONS_SOURCE_NAME,
            connector_name="dbsp_tutorial_vaccinations_cdc",
        ),
        NativePostgresSourceBinding.from_table(
            declared_populations,
            population_config,
            source_name=POPULATIONS_SOURCE_NAME,
            connector_name="dbsp_tutorial_populations_cdc",
        ),
    )


def build_pipeline(
    source_uri: str,
    *,
    name: str = DEFAULT_PIPELINE_NAME,
    source_schema: str = SOURCE_SCHEMA,
    vaccinations_publication: str = DEFAULT_VACCINATIONS_PUBLICATION,
    populations_publication: str = DEFAULT_POPULATIONS_PUBLICATION,
    compilation_profile: CompilationProfile = CompilationProfile.OPTIMIZED,
) -> NativePostgresPipeline:
    """Create the reusable program; use ``plan_async``/``prepare_async`` to deploy.

    ``source_schema`` remaps both declared tables and CDC relations for an
    isolated deployment; it defaults to ``public``.
    """

    return NativePostgresPipeline(
        name=name,
        sources=build_source_bindings(
            source_uri,
            source_schema=source_schema,
            vaccinations_publication=vaccinations_publication,
            populations_publication=populations_publication,
        ),
        views=TUTORIAL_VIEWS,
        description=(
            "DBSP developer tutorials 1-9 over native PostgreSQL CDC; "
            "tutorial 9 incrementally reads the tutorial 7 view"
        ),
        compilation_profile=compilation_profile,
    )


__all__ = [
    "DEFAULT_PIPELINE_NAME",
    "TUTORIAL_VIEWS",
    "build_pipeline",
    "build_source_bindings",
]
