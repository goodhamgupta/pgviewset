"""Deterministic compilation of validated models into Feldera SQL."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Sequence
from typing import Any

from .errors import CompilationError
from .models import (
    CompiledConnector,
    CompiledProgram,
    CompiledSourceProvenance,
    CompiledView,
    ConnectorConfig,
    IndexSpec,
    MaterializedView,
    PipelineSpec,
    RelationKind,
    SourceTable,
    thaw_json,
)
from .postgres import (
    PostgresCDCConfig,
    PostgresConfigurationError,
    postgres_cdc_source_identity,
)

__all__ = [
    "PipelineCompiler",
    "canonical_json",
    "compile_pipeline",
    "quote_identifier",
    "quote_sql_string",
    "sha256_json",
    "source_schema_fingerprint",
]

_CREATE_TABLE = re.compile(r"^CREATE\s+TABLE\b", re.IGNORECASE | re.DOTALL)
_CREATE_MATERIALIZED_VIEW = re.compile(
    r"^CREATE\s+MATERIALIZED\s+VIEW\b",
    re.IGNORECASE | re.DOTALL,
)
_DOLLAR_QUOTE_START = re.compile(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$")


def canonical_json(value: Any) -> str:
    """Serialize finite JSON data with a stable byte representation."""

    try:
        return json.dumps(
            thaw_json(value),
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
    except (TypeError, ValueError) as exc:
        raise CompilationError("compiler input contains a non-JSON value") from exc


def sha256_json(value: Any) -> str:
    """Hash the UTF-8 canonical JSON representation of ``value``."""

    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _postgres_source_identities(source: SourceTable) -> list[dict[str, str | None]]:
    identities: list[dict[str, str | None]] = []
    for connector in source.connectors:
        if connector.transport != "postgres_cdc_input":
            continue
        config = thaw_json(connector.config)
        if not isinstance(config, dict):  # pragma: no cover - model invariant
            raise CompilationError(f"source {source.name!r} PostgreSQL CDC config is not an object")
        uri = config.get("uri")
        publication = config.get("publication")
        source_table = config.get("source_table")
        if (
            not isinstance(uri, str)
            or not isinstance(publication, str)
            or not isinstance(source_table, str)
        ):
            raise CompilationError(
                f"source {source.name!r} PostgreSQL CDC identity is incomplete (details redacted)"
            )
        try:
            cdc = PostgresCDCConfig(
                uri=uri,
                publication=publication,
                source_table=source_table,
            )
            identity = postgres_cdc_source_identity(
                cdc,
                source_name=source.name,
                connector_name=connector.name,
            )
        except (PostgresConfigurationError, TypeError):
            raise CompilationError(
                f"source {source.name!r} PostgreSQL CDC identity is invalid (details redacted)"
            ) from None
        if source.postgres_source_schema is None or source.postgres_source_table is None:
            raise CompilationError(
                f"source {source.name!r} native PostgreSQL CDC requires an "
                "independently registered schema/table identity"
            )
        if (
            source.postgres_source_schema != identity.schema
            or source.postgres_source_table != identity.table
        ):
            raise CompilationError(
                f"source {source.name!r} registered PostgreSQL relation does not "
                "match its CDC connector identity"
            )
        # A schema fingerprint is intentionally credential-free. The strict
        # deployment preflight separately binds and revalidates role and
        # publication. These fields prevent reflection of an identically shaped
        # table in another database/schema/table from matching accidentally.
        identities.append(
            {
                "source_name": identity.source_name,
                "connector_name": identity.connector_name,
                "endpoint_fingerprint": identity.endpoint_fingerprint,
                "database": identity.database,
                "schema": source.postgres_source_schema,
                "table": source.postgres_source_table,
            }
        )
    return sorted(identities, key=canonical_json)


def source_schema_fingerprint(sources: Sequence[SourceTable]) -> str:
    """Fingerprint normalized source relations without connector secrets.

    Structured sources include the Feldera source name, PostgreSQL
    database/schema/table binding for native CDC, ordered columns, keys, defaults,
    and materialization behavior. Complete-DDL escape hatches are necessarily
    fingerprinted as their normalized SQL because their schema cannot be separated
    safely from the caller-authored statement.
    """

    payload: list[dict[str, Any]] = []
    for source in sorted(sources, key=lambda item: item.name.casefold()):
        if source.ddl is not None:
            payload.append(
                {
                    "name": source.name,
                    "ddl": _normalize_statement(source.ddl),
                }
            )
            continue
        payload.append(
            {
                "name": source.name,
                "columns": [
                    column.model_dump(mode="json", round_trip=True) for column in source.columns
                ],
                "primary_key": list(source.primary_key),
                "materialized": source.materialized,
                "postgres_sources": _postgres_source_identities(source),
            }
        )
    return sha256_json(payload)


def quote_identifier(identifier: str) -> str:
    """Quote one Feldera SQL identifier.

    Dots are intentionally not treated as qualification separators.  Structured
    relation names are Feldera objects, and a source PostgreSQL qualified name
    belongs inside the connector configuration instead.
    """

    if "\x00" in identifier:
        raise CompilationError("SQL identifiers cannot contain NUL")
    return f'"{identifier.replace(chr(34), chr(34) * 2)}"'


def quote_sql_string(value: str) -> str:
    """Quote a SQL string literal without relying on backslash semantics."""

    if "\x00" in value:
        raise CompilationError("SQL string literals cannot contain NUL")
    return "'" + value.replace("'", "''") + "'"


def _assert_single_statement(statement: str) -> None:
    """Reject statement separators outside SQL strings, identifiers, and comments."""

    index = 0
    quote: str | None = None
    dollar_quote: str | None = None
    block_comment_depth = 0
    line_comment = False
    while index < len(statement):
        current = statement[index]
        following = statement[index + 1] if index + 1 < len(statement) else ""

        if line_comment:
            if current in "\r\n":
                line_comment = False
            index += 1
            continue
        if block_comment_depth:
            if current == "/" and following == "*":
                block_comment_depth += 1
                index += 2
            elif current == "*" and following == "/":
                block_comment_depth -= 1
                index += 2
            else:
                index += 1
            continue
        if dollar_quote is not None:
            if statement.startswith(dollar_quote, index):
                index += len(dollar_quote)
                dollar_quote = None
            else:
                index += 1
            continue
        if quote is not None:
            if current == quote:
                if following == quote:
                    index += 2
                    continue
                quote = None
            index += 1
            continue

        if current == "-" and following == "-":
            line_comment = True
            index += 2
            continue
        if current == "/" and following == "*":
            block_comment_depth = 1
            index += 2
            continue
        if current in {"'", '"'}:
            quote = current
            index += 1
            continue
        if current == "$":
            match = _DOLLAR_QUOTE_START.match(statement, index)
            if match is not None:
                dollar_quote = match.group(0)
                index = match.end()
                continue
        if current == ";":
            raise CompilationError("SQL input must contain exactly one statement")
        index += 1

    if quote is not None or dollar_quote is not None or block_comment_depth:
        raise CompilationError("SQL input contains an unterminated quote or block comment")


def _normalize_statement(statement: str) -> str:
    normalized = statement.replace("\r\n", "\n").replace("\r", "\n").strip()
    while normalized.endswith(";"):
        normalized = normalized[:-1].rstrip()
    if not normalized:
        raise CompilationError("empty SQL statement")
    _assert_single_statement(normalized)
    return normalized + ";"


def _render_connectors(
    *,
    relation_name: str,
    relation_kind: RelationKind,
    connectors: Sequence[ConnectorConfig],
) -> tuple[str, tuple[CompiledConnector, ...]]:
    payloads: list[dict[str, Any]] = []
    compiled: list[CompiledConnector] = []
    for connector in connectors:
        payload = connector.to_feldera_dict()
        encoded = canonical_json(payload)
        payloads.append(payload)
        compiled.append(
            CompiledConnector(
                relation_name=relation_name,
                relation_kind=relation_kind,
                config=payload,
                canonical_json=encoded,
            )
        )
    return canonical_json(payloads), tuple(compiled)


def _render_source(source: SourceTable) -> tuple[list[str], tuple[CompiledConnector, ...]]:
    if source.ddl is not None:
        normalized = _normalize_statement(source.ddl)
        if not _CREATE_TABLE.match(normalized):
            raise CompilationError(f"source {source.name!r} ddl must be one CREATE TABLE statement")
        return [normalized], ()

    columns: list[str] = []
    for column in source.columns:
        declaration = f"  {quote_identifier(column.name)} {column.sql_type}"
        declaration += " NULL" if column.nullable else " NOT NULL"
        if column.default_sql is not None:
            declaration += f" DEFAULT {column.default_sql}"
        columns.append(declaration)
    if source.primary_key:
        key = ", ".join(quote_identifier(column) for column in source.primary_key)
        columns.append(f"  PRIMARY KEY ({key})")

    ddl = [f"CREATE TABLE {quote_identifier(source.name)} ("]
    ddl.append(",\n".join(columns))
    ddl.append(")")

    properties = [f"  'materialized' = {quote_sql_string(str(source.materialized).lower())}"]
    connectors: tuple[CompiledConnector, ...] = ()
    if source.connectors:
        encoded, connectors = _render_connectors(
            relation_name=source.name,
            relation_kind=RelationKind.SOURCE,
            connectors=source.connectors,
        )
        properties.append(f"  'connectors' = {quote_sql_string(encoded)}")
    ddl.append("WITH (\n" + ",\n".join(properties) + "\n)")
    return [_normalize_statement("\n".join(ddl))], connectors


def _synthesized_index(view: MaterializedView) -> IndexSpec | None:
    if not view.primary_key:
        return None
    digest = hashlib.sha256(
        canonical_json({"name": view.name, "columns": view.primary_key}).encode("utf-8")
    ).hexdigest()[:10]
    prefix = re.sub(r"[^A-Za-z0-9_]", "_", view.name)[:220]
    return IndexSpec(name=f"{prefix}__pgviewkit_key_{digest}", columns=view.primary_key)


def _render_index(view_name: str, index: IndexSpec) -> str:
    columns = ", ".join(quote_identifier(column) for column in index.columns)
    return _normalize_statement(
        f"CREATE INDEX {quote_identifier(index.name)} ON {quote_identifier(view_name)} ({columns})"
    )


def _render_view(view: MaterializedView) -> tuple[list[str], tuple[CompiledConnector, ...]]:
    if view.ddl is not None:
        normalized = _normalize_statement(view.ddl)
        if not _CREATE_MATERIALIZED_VIEW.match(normalized):
            raise CompilationError(
                f"view {view.name!r} ddl must be one CREATE MATERIALIZED VIEW statement"
            )
        return [normalized], ()

    synthesized = _synthesized_index(view)
    indexes = ((synthesized,) if synthesized is not None else ()) + view.indexes
    ddl = [f"CREATE MATERIALIZED VIEW {quote_identifier(view.name)}"]
    connectors: tuple[CompiledConnector, ...] = ()
    if view.connectors:
        encoded, connectors = _render_connectors(
            relation_name=view.name,
            relation_kind=RelationKind.VIEW,
            connectors=view.connectors,
        )
        ddl.append("WITH (")
        ddl.append(f"  'connectors' = {quote_sql_string(encoded)}")
        ddl.append(")")
    ddl.append("AS")
    if view.query is None:  # pragma: no cover - guaranteed by model validation
        raise CompilationError(f"view {view.name!r} has no query")
    ddl.append(view.query)

    statements = [_normalize_statement("\n".join(ddl))]
    statements.extend(_render_index(view.name, index) for index in indexes)
    return statements, connectors


class PipelineCompiler:
    """Stateless deterministic Feldera SQL compiler."""

    def compile(self, spec: PipelineSpec) -> CompiledProgram:
        """Compile ``spec``.

        ``spec_hash`` fingerprints the complete declarative model, including its
        name and documentation fields.  ``program_hash`` fingerprints only data
        that changes a deployed program's behavior, making it suitable for
        deployment idempotence checks.
        """

        if not isinstance(spec, PipelineSpec):
            raise CompilationError("compiler input must be a validated PipelineSpec")
        try:
            # Pydantic exposes deliberately unchecked construction APIs.  The
            # compiler is the trust boundary at which nested SQL dialect types
            # must be validated again before any statement is rendered.
            spec = PipelineSpec.model_validate(spec.model_dump(mode="python", round_trip=True))
        except Exception:
            candidate_name = getattr(spec, "name", None)
            raise CompilationError(
                "pipeline specification failed full compiler-boundary validation",
                pipeline_name=(candidate_name if isinstance(candidate_name, str) else None),
            ) from None

        statements = [_normalize_statement(item) for item in spec.prelude_sql]
        connectors: list[CompiledConnector] = []
        index_names: set[str] = set()

        for source in spec.sources:
            rendered, source_connectors = _render_source(source)
            statements.extend(rendered)
            connectors.extend(source_connectors)

        for view in spec.views:
            synthesized = _synthesized_index(view)
            for index in ((synthesized,) if synthesized is not None else ()) + view.indexes:
                folded = index.name.casefold()
                if folded in index_names:
                    raise CompilationError(
                        f"duplicate index name {index.name!r}",
                        pipeline_name=spec.name,
                    )
                index_names.add(folded)
            rendered, view_connectors = _render_view(view)
            statements.extend(rendered)
            connectors.extend(view_connectors)

        statements.extend(_normalize_statement(item) for item in spec.epilogue_sql)
        sql = "\n\n".join(statements) + "\n"

        return CompiledProgram.from_compiler(
            name=spec.name,
            sql=sql,
            source_schema_fingerprint=source_schema_fingerprint(spec.sources),
            source_schema_inspectable=all(source.ddl is None for source in spec.sources),
            sources=tuple(
                CompiledSourceProvenance(
                    name=source.name,
                    structured=source.ddl is None,
                    postgres_source_schema=source.postgres_source_schema,
                    postgres_source_table=source.postgres_source_table,
                    description=source.description,
                )
                for source in spec.sources
            ),
            connectors=tuple(connectors),
            views=tuple(
                CompiledView(
                    name=view.name,
                    primary_key=view.primary_key,
                    key=view.key,
                    output_schema=view.output_schema,
                    structured=view.ddl is None,
                    description=view.description,
                )
                for view in spec.views
            ),
            prelude_statement_count=len(spec.prelude_sql),
            epilogue_statement_count=len(spec.epilogue_sql),
            description=spec.description,
            compilation_profile=spec.compilation_profile,
            runtime_config=spec.runtime_config,
            udf_rust=spec.udf_rust,
            udf_toml=spec.udf_toml,
        )


def compile_pipeline(spec: PipelineSpec) -> CompiledProgram:
    """Compile a pipeline using the default deterministic compiler."""

    return PipelineCompiler().compile(spec)
