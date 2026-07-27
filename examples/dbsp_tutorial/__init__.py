"""PgViewKit implementation of the DBSP developer tutorial.

The public entry points are async-first.  The synchronous helpers in
``oracle`` are deliberately independent of PgViewKit and exist to validate
the incremental results produced by Feldera.
"""

from .domain import Population, Vaccination
from .pipeline import (
    DEFAULT_PIPELINE_NAME,
    TUTORIAL_VIEWS,
    build_pipeline,
    build_source_bindings,
)
from .source import (
    DEFAULT_FIXTURE_PATH,
    create_source_tables_async,
    insert_population_rows_async,
    insert_vaccination_rows_async,
    load_fixture_async,
    read_fixture_async,
)

__all__ = [
    "DEFAULT_FIXTURE_PATH",
    "DEFAULT_PIPELINE_NAME",
    "TUTORIAL_VIEWS",
    "Population",
    "Vaccination",
    "build_pipeline",
    "build_source_bindings",
    "create_source_tables_async",
    "insert_population_rows_async",
    "insert_vaccination_rows_async",
    "load_fixture_async",
    "read_fixture_async",
]
