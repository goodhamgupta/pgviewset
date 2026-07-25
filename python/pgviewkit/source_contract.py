"""Secret-free, explainable contracts for native PostgreSQL source schemas.

The compiler's ``program_hash`` intentionally describes executable behavior.
This module retains a second, operator-facing representation that can explain
why a reflected source no longer matches the source used for compilation
without retaining connector URIs, credentials, TLS material, or raw defaults.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, computed_field, model_validator

from .models import SourceTable, thaw_json
from .postgres import (
    PostgresCDCConfig,
    PostgresConfigurationError,
    normalize_postgres_relation,
)


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _fingerprint(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


class ContractCompatibility(StrEnum):
    """Minimum operator action required after a source-contract change."""

    IDENTICAL = "identical"
    RECOMPILE = "recompile"
    REBUILD_RESNAPSHOT = "rebuild_resnapshot"


class SourceChangeKind(StrEnum):
    """Stable structural change codes; rename is intentionally absent."""

    SOURCE_ADDED = "source_added"
    SOURCE_REMOVED = "source_removed"
    SOURCE_NAME_CHANGED = "source_name_changed"
    CONNECTOR_NAME_CHANGED = "connector_name_changed"
    ENDPOINT_CHANGED = "endpoint_changed"
    DATABASE_CHANGED = "database_changed"
    SCHEMA_CHANGED = "schema_changed"
    TABLE_CHANGED = "table_changed"
    PUBLICATION_CHANGED = "publication_changed"
    MATERIALIZATION_CHANGED = "materialization_changed"
    COLUMN_ADDED = "column_added"
    COLUMN_REMOVED = "column_removed"
    COLUMN_REORDERED = "column_reordered"
    COLUMN_TYPE_CHANGED = "column_type_changed"
    COLUMN_NULLABILITY_CHANGED = "column_nullability_changed"
    COLUMN_DEFAULT_CHANGED = "column_default_changed"
    COLUMN_KEY_CHANGED = "column_key_changed"
    PRIMARY_KEY_ORDER_CHANGED = "primary_key_order_changed"


class ContractColumn(BaseModel):
    """One ordered source column without raw or guessable default contents."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1, max_length=256)
    sql_type: str = Field(min_length=1, max_length=1_024)
    nullable: bool
    primary_key_position: int | None = Field(default=None, ge=0)
    has_default: bool

    @model_validator(mode="after")
    def _default_shape(self) -> ContractColumn:
        if self.primary_key_position is not None and self.nullable:
            raise ValueError("a contract primary-key column cannot be nullable")
        return self


class CompiledSourceContract(BaseModel):
    """Normalized native PostgreSQL binding with no executable configuration."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_name: str = Field(min_length=1, max_length=256)
    connector_name: str = Field(min_length=1, max_length=256)
    endpoint_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    database: str = Field(min_length=1, max_length=256)
    schema_name: str = Field(
        min_length=1,
        max_length=256,
        serialization_alias="schema",
    )
    table: str = Field(min_length=1, max_length=256)
    publication: str = Field(min_length=1, max_length=256)
    materialized: bool
    columns: tuple[ContractColumn, ...]

    @model_validator(mode="after")
    def _column_shape(self) -> CompiledSourceContract:
        if not self.columns:
            raise ValueError("a source contract needs at least one column")
        folded = [column.name.casefold() for column in self.columns]
        if len(set(folded)) != len(folded):
            raise ValueError("contract column names must be unique ignoring case")
        positions = sorted(
            column.primary_key_position
            for column in self.columns
            if column.primary_key_position is not None
        )
        if positions != list(range(len(positions))):
            raise ValueError("contract primary-key positions must be unique and contiguous")
        return self

    @computed_field  # type: ignore[prop-decorator]
    @property
    def fingerprint(self) -> str:
        """Deterministic digest of the complete secret-free contract."""

        return _fingerprint(
            self.model_dump(
                mode="json",
                exclude={"fingerprint"},
                round_trip=True,
            )
        )

    @classmethod
    def from_source(cls, source: SourceTable) -> CompiledSourceContract:
        """Build a contract from one structured native PostgreSQL source.

        A contract is meaningful only when exactly one native PostgreSQL CDC
        connector owns the source. Opaque DDL, connector-less sources, and
        mixed transports fail closed.
        """

        if source.ddl is not None or not source.columns:
            raise ValueError("source contracts require a structured source table")
        if source.postgres_source_schema is None or source.postgres_source_table is None:
            raise ValueError("source contract is missing its PostgreSQL relation identity")
        if len(source.connectors) != 1:
            raise ValueError("source contracts require exactly one native PostgreSQL CDC connector")
        connector = source.connectors[0]
        if connector.transport != "postgres_cdc_input":
            raise ValueError("source contract supports native PostgreSQL CDC only")
        if connector.name is None:
            raise ValueError("native PostgreSQL CDC connector must have an explicit name")

        payload = thaw_json(connector.config)
        if not isinstance(payload, dict):
            raise ValueError("native PostgreSQL CDC connector config is invalid")
        try:
            config = PostgresCDCConfig(
                uri=payload["uri"],
                publication=payload["publication"],
                source_table=payload["source_table"],
                ssl_ca_pem=payload.get("ssl_ca_pem"),
                ssl_ca_location=payload.get("ssl_ca_location"),
            )
        except (KeyError, TypeError, PostgresConfigurationError):
            raise ValueError(
                "native PostgreSQL CDC connector identity is invalid (details redacted)"
            ) from None

        schema, table = normalize_postgres_relation(config.source_table)
        if (schema, table) != (
            source.postgres_source_schema,
            source.postgres_source_table,
        ):
            raise ValueError("registered source relation differs from the connector relation")

        key_positions = {name.casefold(): index for index, name in enumerate(source.primary_key)}
        columns = tuple(
            ContractColumn(
                name=column.name,
                sql_type=column.sql_type,
                nullable=column.nullable,
                primary_key_position=key_positions.get(column.name.casefold()),
                has_default=column.default_sql is not None,
            )
            for column in source.columns
        )
        return cls(
            source_name=source.name,
            connector_name=connector.name,
            endpoint_fingerprint=config.endpoint_fingerprint,
            database=config.expected_database,
            schema_name=schema,
            table=table,
            publication=config.publication,
            materialized=source.materialized,
            columns=columns,
        )


class SourceContractChange(BaseModel):
    """One bounded, secret-free explanation of a contract difference."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_name: str = Field(min_length=1, max_length=256)
    kind: SourceChangeKind
    path: str = Field(min_length=1, max_length=512)
    before: str | int | bool | None = None
    after: str | int | bool | None = None
    compatibility: ContractCompatibility


class SourceContractDiff(BaseModel):
    """Deterministically ordered changes between two source-contract sets."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    before_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    after_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    changes: tuple[SourceContractChange, ...] = ()

    @computed_field  # type: ignore[prop-decorator]
    @property
    def compatibility(self) -> ContractCompatibility:
        if any(
            change.compatibility is ContractCompatibility.REBUILD_RESNAPSHOT
            for change in self.changes
        ):
            return ContractCompatibility.REBUILD_RESNAPSHOT
        if self.changes:
            return ContractCompatibility.RECOMPILE
        return ContractCompatibility.IDENTICAL

    @computed_field  # type: ignore[prop-decorator]
    @property
    def requires_new_generation(self) -> bool:
        return bool(self.changes)


def source_contract_fingerprint(
    contracts: Sequence[CompiledSourceContract],
) -> str:
    """Hash contracts in deterministic source-name order."""

    ordered = sorted(contracts, key=lambda item: (item.source_name.casefold(), item.source_name))
    return _fingerprint(
        [
            contract.model_dump(
                mode="json",
                exclude={"fingerprint"},
                round_trip=True,
            )
            for contract in ordered
        ]
    )


def compile_source_contracts(
    sources: Sequence[SourceTable],
) -> tuple[CompiledSourceContract, ...]:
    """Compile and deterministically order native source contracts."""

    contracts = tuple(CompiledSourceContract.from_source(source) for source in sources)
    folded = [contract.source_name.casefold() for contract in contracts]
    if len(set(folded)) != len(folded):
        raise ValueError("source contract names must be unique ignoring case")
    return tuple(
        sorted(contracts, key=lambda item: (item.source_name.casefold(), item.source_name))
    )


def _scalar_change(
    changes: list[SourceContractChange],
    *,
    source_name: str,
    kind: SourceChangeKind,
    path: str,
    before: str | int | bool | None,
    after: str | int | bool | None,
    destructive: bool = False,
) -> None:
    if before == after:
        return
    changes.append(
        SourceContractChange(
            source_name=source_name,
            kind=kind,
            path=path,
            before=before,
            after=after,
            compatibility=(
                ContractCompatibility.REBUILD_RESNAPSHOT
                if destructive
                else ContractCompatibility.RECOMPILE
            ),
        )
    )


def _diff_columns(
    before: CompiledSourceContract,
    after: CompiledSourceContract,
) -> list[SourceContractChange]:
    changes: list[SourceContractChange] = []
    before_columns = {column.name.casefold(): column for column in before.columns}
    after_columns = {column.name.casefold(): column for column in after.columns}
    all_names = sorted(set(before_columns) | set(after_columns))
    source_name = after.source_name

    for folded in all_names:
        old = before_columns.get(folded)
        new = after_columns.get(folded)
        if old is None and new is not None:
            changes.append(
                SourceContractChange(
                    source_name=source_name,
                    kind=SourceChangeKind.COLUMN_ADDED,
                    path=f"columns.{new.name}",
                    after=new.name,
                    compatibility=(
                        ContractCompatibility.REBUILD_RESNAPSHOT
                        if new.primary_key_position is not None
                        else ContractCompatibility.RECOMPILE
                    ),
                )
            )
            continue
        if old is not None and new is None:
            changes.append(
                SourceContractChange(
                    source_name=source_name,
                    kind=SourceChangeKind.COLUMN_REMOVED,
                    path=f"columns.{old.name}",
                    before=old.name,
                    compatibility=ContractCompatibility.REBUILD_RESNAPSHOT,
                )
            )
            continue
        assert old is not None and new is not None
        # Case-only changes are name changes, never inferred renames.
        if old.name != new.name:
            changes.append(
                SourceContractChange(
                    source_name=source_name,
                    kind=SourceChangeKind.COLUMN_REMOVED,
                    path=f"columns.{old.name}",
                    before=old.name,
                    compatibility=ContractCompatibility.REBUILD_RESNAPSHOT,
                )
            )
            changes.append(
                SourceContractChange(
                    source_name=source_name,
                    kind=SourceChangeKind.COLUMN_ADDED,
                    path=f"columns.{new.name}",
                    after=new.name,
                    compatibility=ContractCompatibility.RECOMPILE,
                )
            )
            continue
        base = f"columns.{new.name}"
        _scalar_change(
            changes,
            source_name=source_name,
            kind=SourceChangeKind.COLUMN_TYPE_CHANGED,
            path=f"{base}.sql_type",
            before=old.sql_type,
            after=new.sql_type,
            destructive=True,
        )
        _scalar_change(
            changes,
            source_name=source_name,
            kind=SourceChangeKind.COLUMN_NULLABILITY_CHANGED,
            path=f"{base}.nullable",
            before=old.nullable,
            after=new.nullable,
            destructive=True,
        )
        _scalar_change(
            changes,
            source_name=source_name,
            kind=SourceChangeKind.COLUMN_DEFAULT_CHANGED,
            path=f"{base}.has_default",
            before=old.has_default,
            after=new.has_default,
        )
        _scalar_change(
            changes,
            source_name=source_name,
            kind=SourceChangeKind.COLUMN_KEY_CHANGED,
            path=f"{base}.primary_key_position",
            before=old.primary_key_position,
            after=new.primary_key_position,
            destructive=True,
        )

    old_order = tuple(column.name for column in before.columns)
    new_order = tuple(column.name for column in after.columns)
    shared_old = tuple(name for name in old_order if name.casefold() in after_columns)
    shared_new = tuple(name for name in new_order if name.casefold() in before_columns)
    if tuple(name.casefold() for name in shared_old) != tuple(
        name.casefold() for name in shared_new
    ):
        changes.append(
            SourceContractChange(
                source_name=source_name,
                kind=SourceChangeKind.COLUMN_REORDERED,
                path="columns",
                before=_fingerprint(list(old_order)),
                after=_fingerprint(list(new_order)),
                compatibility=ContractCompatibility.REBUILD_RESNAPSHOT,
            )
        )
    old_key = tuple(
        column.name
        for column in sorted(
            (item for item in before.columns if item.primary_key_position is not None),
            key=lambda item: (
                item.primary_key_position if item.primary_key_position is not None else 0
            ),
        )
    )
    new_key = tuple(
        column.name
        for column in sorted(
            (item for item in after.columns if item.primary_key_position is not None),
            key=lambda item: (
                item.primary_key_position if item.primary_key_position is not None else 0
            ),
        )
    )
    if old_key != new_key and set(old_key) == set(new_key):
        changes.append(
            SourceContractChange(
                source_name=source_name,
                kind=SourceChangeKind.PRIMARY_KEY_ORDER_CHANGED,
                path="primary_key",
                before=_fingerprint(list(old_key)),
                after=_fingerprint(list(new_key)),
                compatibility=ContractCompatibility.REBUILD_RESNAPSHOT,
            )
        )
    return changes


def diff_source_contracts(
    before: Sequence[CompiledSourceContract],
    after: Sequence[CompiledSourceContract],
) -> SourceContractDiff:
    """Explain all structural changes without guessing column/source renames."""

    before_fingerprint = source_contract_fingerprint(before)
    after_fingerprint = source_contract_fingerprint(after)
    old_by_name = {contract.source_name.casefold(): contract for contract in before}
    new_by_name = {contract.source_name.casefold(): contract for contract in after}
    if len(old_by_name) != len(before) or len(new_by_name) != len(after):
        raise ValueError("source contract names must be unique ignoring case")

    changes: list[SourceContractChange] = []
    for folded in sorted(set(old_by_name) | set(new_by_name)):
        old = old_by_name.get(folded)
        new = new_by_name.get(folded)
        if old is None and new is not None:
            changes.append(
                SourceContractChange(
                    source_name=new.source_name,
                    kind=SourceChangeKind.SOURCE_ADDED,
                    path="source",
                    after=new.source_name,
                    compatibility=ContractCompatibility.RECOMPILE,
                )
            )
            continue
        if old is not None and new is None:
            changes.append(
                SourceContractChange(
                    source_name=old.source_name,
                    kind=SourceChangeKind.SOURCE_REMOVED,
                    path="source",
                    before=old.source_name,
                    compatibility=ContractCompatibility.REBUILD_RESNAPSHOT,
                )
            )
            continue
        assert old is not None and new is not None
        _scalar_change(
            changes,
            source_name=new.source_name,
            kind=SourceChangeKind.SOURCE_NAME_CHANGED,
            path="source_name",
            before=old.source_name,
            after=new.source_name,
            destructive=True,
        )
        for kind, path, old_value, new_value, destructive in (
            (
                SourceChangeKind.CONNECTOR_NAME_CHANGED,
                "connector_name",
                old.connector_name,
                new.connector_name,
                True,
            ),
            (
                SourceChangeKind.ENDPOINT_CHANGED,
                "endpoint_fingerprint",
                old.endpoint_fingerprint,
                new.endpoint_fingerprint,
                True,
            ),
            (
                SourceChangeKind.DATABASE_CHANGED,
                "database",
                old.database,
                new.database,
                True,
            ),
            (
                SourceChangeKind.SCHEMA_CHANGED,
                "schema",
                old.schema_name,
                new.schema_name,
                True,
            ),
            (SourceChangeKind.TABLE_CHANGED, "table", old.table, new.table, True),
            (
                SourceChangeKind.PUBLICATION_CHANGED,
                "publication",
                old.publication,
                new.publication,
                True,
            ),
            (
                SourceChangeKind.MATERIALIZATION_CHANGED,
                "materialized",
                old.materialized,
                new.materialized,
                True,
            ),
        ):
            _scalar_change(
                changes,
                source_name=new.source_name,
                kind=kind,
                path=path,
                before=old_value,
                after=new_value,
                destructive=destructive,
            )
        changes.extend(_diff_columns(old, new))

    ordered = tuple(
        sorted(
            changes,
            key=lambda item: (
                item.source_name.casefold(),
                item.path,
                item.kind.value,
            ),
        )
    )
    return SourceContractDiff(
        before_fingerprint=before_fingerprint,
        after_fingerprint=after_fingerprint,
        changes=ordered,
    )


__all__ = [
    "CompiledSourceContract",
    "ContractColumn",
    "ContractCompatibility",
    "SourceChangeKind",
    "SourceContractChange",
    "SourceContractDiff",
    "compile_source_contracts",
    "diff_source_contracts",
    "source_contract_fingerprint",
]
