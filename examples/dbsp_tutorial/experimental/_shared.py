"""Shared construction helpers for the experimental recursive examples."""

from __future__ import annotations

from collections.abc import Sequence

from pgviewkit import (
    ColumnSpec,
    PostgresCDCConfig,
    SourceTable,
    normalize_postgres_relation,
)

CONTROLLER_ADMISSION_WARNING = (
    "mode=experimental-low-level controller_admission=none safety_contract=not-applied"
)

CONTROLLER_ADMISSION_EXPLANATION = (
    "This recursive program uses PipelineSpec.prelude_sql, which DeploymentController "
    "v1 intentionally does not admit. Compile it explicitly and deploy the "
    "CompiledProgram through FelderaBackend only after performing the PostgreSQL CDC "
    "preflight and ownership checks outside the controller."
)


def structured_cdc_source(
    *,
    name: str,
    cdc: PostgresCDCConfig,
    columns: Sequence[ColumnSpec],
) -> SourceTable:
    """Build one inspectable PostgreSQL-bound source."""

    schema, table = normalize_postgres_relation(cdc.source_table)
    return SourceTable(
        name=name,
        columns=tuple(columns),
        connectors=(cdc.to_connector_config(name=f"{name}_cdc"),),
        postgres_source_schema=schema,
        postgres_source_table=table,
        description=(
            "Structured native PostgreSQL CDC source for a fixed DBSP tutorial translation."
        ),
    )
