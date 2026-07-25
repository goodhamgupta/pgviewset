"""Per-table PostgreSQL CDC integration for Feldera.

The module contains configuration and read-only validation helpers.  It never
creates publications, changes replica identity, or grants privileges by itself.
Instead :func:`generate_postgres_setup` returns explicit SQL for an operator to
review and execute with an appropriately privileged PostgreSQL role.

PostgreSQL output is intentionally not part of the v1 public API.  Feldera's
per-table CDC resume position does not establish a global transaction cursor
across source tables; v1 promises quiescent equivalence after committed changes
have drained, not cross-table atomic observation.
"""

from __future__ import annotations

import copy
import hashlib
import inspect
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal, NoReturn, cast
from urllib.parse import parse_qs, unquote, urlsplit

CheckSeverity = Literal["warning", "error"]

_SIMPLE_POSTGRES_IDENTIFIER = frozenset("abcdefghijklmnopqrstuvwxyz_0123456789$")
_SENSITIVE_KEY_PARTS = ("password", "passwd", "secret", "token", "private", "pem", "key")
_SENSITIVE_EXACT_KEYS = frozenset(
    {
        "authorization",
        "connection_string",
        "cookie",
        "credentials",
        "dsn",
        "proxy_authorization",
        "set_cookie",
    }
)
_EMBEDDED_POSTGRES_URI_RE = re.compile(
    r"(?i)\bpostgres(?:ql)?(?:\+[a-z0-9_.-]+)?://[^\s\"'<>]+",
)
_POSTGRES_URI_SCHEME_RE = re.compile(
    r"(?i)\Apostgres(?:ql)?(?:\+[a-z0-9_.-]+)?\Z",
)
_AUTHORIZATION_HEADER_RE = re.compile(
    r"(?im)\b(?P<name>(?:proxy[-_ ]?)?authorization)\s*[:=]\s*[^\r\n]*"
)
_BEARER_TOKEN_RE = re.compile(
    r"""(?ix)
    \bbearer\s+
    (?:
        '(?:\\.|[^'\\])*'
        | "(?:\\.|[^"\\])*"
        | [^\s,;]+
    )
    """
)
_SENSITIVE_ASSIGNMENT_RE = re.compile(
    r"""(?ix)
    (?<![A-Za-z0-9_])
    (?P<name>
        password
        | passwd
        | passfile
        | sslpassword
        | sslkey
        | ssl[_-]?ca[_-]?pem
        | private[_-]?key
        | client[_-]?secret
        | api[_-]?key
        | access[_-]?token
        | refresh[_-]?token
        | credentials?
        | secret
        | token
    )
    \s*=\s*
    (?:
        '(?:\\.|[^'\\])*'
        | "(?:\\.|[^"\\])*"
        | (?:\\.|[^\s;])+
    )
    """
)


class PostgresConfigurationError(ValueError):
    """A PostgreSQL connector configuration is invalid."""


class ReplicationValidationError(RuntimeError):
    """Logical replication validation could not be completed."""


class ReplicationPreconditionError(ReplicationValidationError):
    """One or more required PostgreSQL logical-replication checks failed."""

    def __init__(self, report: ReplicationValidationReport) -> None:
        self.report = report
        codes = ", ".join(check.code for check in report.errors)
        super().__init__(f"PostgreSQL logical replication preconditions failed: {codes}")


def _is_simple_identifier(value: str) -> bool:
    return (
        bool(value)
        and value[0] in "abcdefghijklmnopqrstuvwxyz_"
        and all(character in _SIMPLE_POSTGRES_IDENTIFIER for character in value)
    )


def quote_postgres_identifier(identifier: str) -> str:
    """Safely quote one PostgreSQL identifier."""

    if not isinstance(identifier, str) or not identifier or "\x00" in identifier:
        raise PostgresConfigurationError(
            "PostgreSQL identifiers must be non-empty and contain no NUL"
        )
    if len(identifier.encode("utf-8")) > 63:
        raise PostgresConfigurationError(
            f"PostgreSQL identifier {identifier!r} exceeds the 63-byte limit"
        )
    return '"' + identifier.replace('"', '""') + '"'


def _quote_postgres_literal(value: str) -> str:
    if "\x00" in value:
        raise PostgresConfigurationError("PostgreSQL string values may not contain NUL")
    return "'" + value.replace("'", "''") + "'"


def _split_qualified_identifier(value: str) -> tuple[str, ...]:
    """Parse one- or two-part PostgreSQL SQL identifiers.

    Unquoted parts are folded to lower case.  Quoted parts support PostgreSQL's
    doubled-quote escape.  This parser is intentionally smaller than the full SQL
    grammar so setup SQL cannot accidentally contain expressions.
    """

    if not isinstance(value, str) or not value or "\x00" in value:
        raise PostgresConfigurationError("A PostgreSQL relation name is required")
    parts: list[str] = []
    index = 0
    length = len(value)
    while index < length:
        while index < length and value[index].isspace():
            index += 1
        if index >= length:
            break
        if value[index] == '"':
            index += 1
            buffer: list[str] = []
            while index < length:
                character = value[index]
                if character == '"':
                    if index + 1 < length and value[index + 1] == '"':
                        buffer.append('"')
                        index += 2
                        continue
                    index += 1
                    break
                buffer.append(character)
                index += 1
            else:
                raise PostgresConfigurationError(
                    f"Unterminated quoted identifier in relation {value!r}"
                )
            part = "".join(buffer)
        else:
            start = index
            while index < length and value[index] not in ". \t\r\n":
                index += 1
            raw = value[start:index]
            if (
                not raw
                or raw[0] not in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_"
                or not all(character.isalnum() or character in "_$" for character in raw)
            ):
                raise PostgresConfigurationError(f"Invalid unquoted PostgreSQL identifier {raw!r}")
            part = raw.lower()
        quote_postgres_identifier(part)
        parts.append(part)
        while index < length and value[index].isspace():
            index += 1
        if index >= length:
            break
        if value[index] != ".":
            raise PostgresConfigurationError(f"Unexpected text in PostgreSQL relation {value!r}")
        index += 1
        if not value[index:].strip():
            raise PostgresConfigurationError(
                f"PostgreSQL relation {value!r} ends with an empty identifier"
            )
        if len(parts) >= 2:
            raise PostgresConfigurationError(
                "PostgreSQL source relations must be table or schema.table"
            )
    if not 1 <= len(parts) <= 2:
        raise PostgresConfigurationError(
            "PostgreSQL source relations must be table or schema.table"
        )
    return tuple(parts)


def normalize_postgres_relation(
    relation: str,
    *,
    default_schema: str = "public",
) -> tuple[str, str]:
    """Return the actual ``(schema, table)`` names for a relation."""

    parts = _split_qualified_identifier(relation)
    if len(parts) == 1:
        quote_postgres_identifier(default_schema)
        return default_schema, parts[0]
    return parts[0], parts[1]


def format_postgres_relation(relation: str) -> str:
    """Return a canonical schema-qualified name for connector configuration."""

    schema, table = normalize_postgres_relation(relation)

    def render(identifier: str) -> str:
        if _is_simple_identifier(identifier):
            return identifier
        return quote_postgres_identifier(identifier)

    return f"{render(schema)}.{render(table)}"


def _postgres_uri_identity(uri: str) -> tuple[str, str]:
    """Return the unambiguous effective ``(user, database)`` from a URI."""

    parsed = urlsplit(uri)
    query = parse_qs(parsed.query, keep_blank_values=True)
    authority_user = unquote(parsed.username or "")
    path_database = unquote(parsed.path[1:] if parsed.path.startswith("/") else parsed.path)
    query_user = query.get("user", [authority_user])[0]
    query_database = query.get("dbname", [path_database])[0]
    return query_user, query_database


def _validate_postgres_uri(uri: str) -> None:
    if not isinstance(uri, str) or not uri:
        raise PostgresConfigurationError("A PostgreSQL URI is required")
    try:
        parsed = urlsplit(uri)
        port = parsed.port
    except ValueError:
        raise PostgresConfigurationError("Invalid PostgreSQL URI (credentials redacted)") from None
    if parsed.scheme not in {"postgres", "postgresql"}:
        raise PostgresConfigurationError("PostgreSQL URI scheme must be postgres or postgresql")
    query = parse_qs(parsed.query, keep_blank_values=True)
    query_host = query.get("host", [""])[0]
    if not parsed.hostname and not query_host:
        raise PostgresConfigurationError("PostgreSQL URI must include a host")
    if not parsed.username:
        raise PostgresConfigurationError("PostgreSQL URI must include a username")
    if not parsed.path or parsed.path == "/":
        raise PostgresConfigurationError("PostgreSQL URI must include a database name")
    if parsed.fragment:
        raise PostgresConfigurationError("PostgreSQL URI must not contain a fragment")
    if port is not None and not 1 <= port <= 65535:
        raise PostgresConfigurationError("PostgreSQL URI port must be in the range 1..65535")
    for query_key in ("host", "dbname", "user"):
        values = query.get(query_key)
        if values is not None and (len(values) != 1 or not values[0]):
            raise PostgresConfigurationError(
                f"PostgreSQL URI query parameter {query_key!r} must have one non-empty value"
            )
    authority_user = unquote(parsed.username or "")
    path_database = unquote(parsed.path[1:])
    if "user" in query and query["user"][0] != authority_user:
        raise PostgresConfigurationError(
            "PostgreSQL URI user query parameter conflicts with authority username"
        )
    if "dbname" in query and query["dbname"][0] != path_database:
        raise PostgresConfigurationError(
            "PostgreSQL URI dbname query parameter conflicts with path database"
        )
    query_port = query.get("port", [None])[0]
    if query_port is not None:
        try:
            parsed_query_port = int(query_port)
        except ValueError:
            raise PostgresConfigurationError(
                "PostgreSQL URI query port must be an integer"
            ) from None
        if not 1 <= parsed_query_port <= 65535:
            raise PostgresConfigurationError(
                "PostgreSQL URI query port must be in the range 1..65535"
            )


def redact_postgres_uri(uri: str) -> str:
    """Return a display-safe URI with userinfo and query parameters removed."""

    try:
        parsed = urlsplit(uri)
        host = parsed.hostname or "<host>"
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port = f":{parsed.port}" if parsed.port is not None else ""
        database = parsed.path or "/<database>"
        scheme = parsed.scheme if _POSTGRES_URI_SCHEME_RE.fullmatch(parsed.scheme) else "postgresql"
        return f"{scheme}://***@{host}{port}{database}"
    except (TypeError, ValueError):
        return "<redacted-postgres-uri>"


def _redact_secret_text(value: str) -> str:
    """Scrub credentials embedded in an otherwise ordinary diagnostic string."""

    redacted = _AUTHORIZATION_HEADER_RE.sub(
        lambda match: f"{match.group('name')}: <redacted>",
        value,
    )
    redacted = _EMBEDDED_POSTGRES_URI_RE.sub("<redacted-postgres-uri>", redacted)
    redacted = _SENSITIVE_ASSIGNMENT_RE.sub(
        lambda match: f"{match.group('name')}=<redacted>",
        redacted,
    )
    return _BEARER_TOKEN_RE.sub("Bearer <redacted>", redacted)


_REDACTION_MAX_DEPTH = 64
_REDACTION_MAX_NODES = 100_000
_REDACTION_CYCLE_MARKER = "<redacted-cyclic-reference>"
_REDACTION_LIMIT_MARKER = "<redacted-container-limit>"
_REDACTION_VALUE_MARKER = "<redacted-unrepresentable-value>"


def _redact_connector_value(
    value: Any,
    *,
    active_containers: set[int],
    remaining_nodes: list[int],
    depth: int,
) -> Any:
    if depth > _REDACTION_MAX_DEPTH or remaining_nodes[0] <= 0:
        return _REDACTION_LIMIT_MARKER
    remaining_nodes[0] -= 1

    if isinstance(value, Mapping):
        identity = id(value)
        if identity in active_containers:
            return _REDACTION_CYCLE_MARKER
        active_containers.add(identity)
        try:
            redacted: dict[Any, Any] = {}
            for key, item in value.items():
                normalized_key = str(key).casefold().replace("-", "_")
                if isinstance(key, str):
                    output_key: Any = _redact_secret_text(key)
                else:
                    try:
                        output_key = copy.deepcopy(key)
                        hash(output_key)
                    except Exception:
                        output_key = "<redacted-key>"
                if normalized_key in _SENSITIVE_EXACT_KEYS:
                    redacted[output_key] = "<redacted>"
                elif (
                    normalized_key in {"uri", "url"} or normalized_key.endswith(("_uri", "_url"))
                ) and isinstance(item, str):
                    scheme, separator, _remainder = item.partition("://")
                    if separator and scheme.casefold() in {"postgres", "postgresql"}:
                        redacted[output_key] = redact_postgres_uri(item)
                    else:
                        redacted[output_key] = "<redacted>"
                elif any(part in normalized_key for part in _SENSITIVE_KEY_PARTS):
                    redacted[output_key] = "<redacted>"
                else:
                    redacted[output_key] = _redact_connector_value(
                        item,
                        active_containers=active_containers,
                        remaining_nodes=remaining_nodes,
                        depth=depth + 1,
                    )
            return redacted
        finally:
            active_containers.remove(identity)

    if isinstance(value, (list, tuple)):
        identity = id(value)
        if identity in active_containers:
            return _REDACTION_CYCLE_MARKER
        active_containers.add(identity)
        try:
            items = [
                _redact_connector_value(
                    item,
                    active_containers=active_containers,
                    remaining_nodes=remaining_nodes,
                    depth=depth + 1,
                )
                for item in value
            ]
            return tuple(items) if isinstance(value, tuple) else items
        finally:
            active_containers.remove(identity)

    if isinstance(value, str):
        return _redact_secret_text(value)
    try:
        return copy.deepcopy(value)
    except Exception:
        return _REDACTION_VALUE_MARKER


def redact_connector_secrets(value: Any) -> Any:
    """Deep-copy data while redacting credentials, key material, and embedded DSNs.

    String values and mapping keys are scanned even when their enclosing key is
    innocuous.  This covers SDK diagnostics that embed PostgreSQL URI or libpq
    keyword DSNs, ``Authorization`` headers, or standalone bearer credentials.
    """

    try:
        return _redact_connector_value(
            value,
            active_containers=set(),
            remaining_nodes=[_REDACTION_MAX_NODES],
            depth=0,
        )
    except Exception:
        # Redaction is an exception-path safety boundary. Custom mappings,
        # deepcopy hooks, and pathological containers must never replace the
        # original backend failure with another potentially secret-bearing one.
        return _REDACTION_VALUE_MARKER


def _validate_publication(publication: str) -> None:
    # The connector field is a catalog name, not a SQL expression.  Preserve its
    # case exactly and quote it only when generating setup SQL.
    quote_postgres_identifier(publication)


@dataclass(frozen=True, slots=True)
class PostgresCDCConfig:
    """Configuration for one Feldera ``postgres_cdc_input`` source table.

    Resume state belongs to this connector identity.  It is not a transaction
    cursor shared with any other ``PostgresCDCConfig``.
    """

    uri: str = field(repr=False)
    publication: str
    source_table: str
    ssl_ca_pem: str | None = field(default=None, repr=False)
    ssl_ca_location: str | None = None

    def __post_init__(self) -> None:
        _validate_postgres_uri(self.uri)
        _validate_publication(self.publication)
        normalize_postgres_relation(self.source_table)
        if self.ssl_ca_pem is not None and not self.ssl_ca_pem.strip():
            raise PostgresConfigurationError("ssl_ca_pem cannot be empty")
        if self.ssl_ca_location is not None and not self.ssl_ca_location.strip():
            raise PostgresConfigurationError("ssl_ca_location cannot be empty")

    @property
    def normalized_source_table(self) -> str:
        return format_postgres_relation(self.source_table)

    @property
    def expected_user(self) -> str:
        """Connector login expected by the read-only preflight."""

        return _postgres_uri_identity(self.uri)[0]

    @property
    def expected_database(self) -> str:
        """Connector database expected by the read-only preflight."""

        return _postgres_uri_identity(self.uri)[1]

    def transport_config(self) -> dict[str, Any]:
        """Return the exact Feldera transport configuration (contains secrets)."""

        config: dict[str, Any] = {
            "uri": self.uri,
            "publication": self.publication,
            "source_table": self.normalized_source_table,
        }
        if self.ssl_ca_pem is not None:
            config["ssl_ca_pem"] = self.ssl_ca_pem
        if self.ssl_ca_location is not None:
            config["ssl_ca_location"] = self.ssl_ca_location
        return config

    def to_connector_dict(self, *, name: str | None = None) -> dict[str, Any]:
        connector: dict[str, Any] = {
            "transport": {
                "name": "postgres_cdc_input",
                "config": self.transport_config(),
            }
        }
        if name is not None:
            connector["name"] = name
        return connector

    def to_connector_config(self, *, name: str) -> Any:
        """Convert to pgviewkit's core ``ConnectorConfig`` model lazily."""

        from .models import ConnectorConfig, FrozenJSONMap

        return ConnectorConfig(
            name=name,
            transport="postgres_cdc_input",
            config=FrozenJSONMap(self.transport_config(), label="PostgreSQL CDC config"),
        )


@dataclass(frozen=True, slots=True)
class PostgresCDCSourceIdentity:
    """Secret-free identity of one PostgreSQL CDC source binding."""

    source_name: str
    connector_name: str | None
    role: str
    database: str
    schema: str
    table: str
    publication: str

    def as_dict(self) -> dict[str, str | None]:
        """Return the canonical JSON-compatible identity payload."""

        return {
            "source_name": self.source_name,
            "connector_name": self.connector_name,
            "role": self.role,
            "database": self.database,
            "schema": self.schema,
            "table": self.table,
            "publication": self.publication,
        }


def postgres_cdc_source_identity(
    config: PostgresCDCConfig,
    *,
    source_name: str,
    connector_name: str | None = None,
) -> PostgresCDCSourceIdentity:
    """Derive a secret-free identity from a validated CDC configuration."""

    if not isinstance(source_name, str) or not source_name.strip() or "\x00" in source_name:
        raise PostgresConfigurationError("A non-empty source_name without NUL is required")
    if connector_name is not None and (
        not isinstance(connector_name, str)
        or not connector_name.strip()
        or "\x00" in connector_name
    ):
        raise PostgresConfigurationError(
            "connector_name must be a non-empty string without NUL when provided"
        )
    schema, table = normalize_postgres_relation(config.source_table)
    return PostgresCDCSourceIdentity(
        source_name=source_name,
        connector_name=connector_name,
        role=config.expected_user,
        database=config.expected_database,
        schema=schema,
        table=table,
        publication=config.publication,
    )


def build_postgres_cdc_connector(
    config: PostgresCDCConfig,
    *,
    name: str | None = None,
) -> dict[str, Any]:
    """Build a Feldera connector dictionary.

    The returned executable configuration contains the PostgreSQL URI and must
    be handled as a secret.
    """

    return config.to_connector_dict(name=name)


@dataclass(frozen=True, slots=True)
class ReplicationCheck:
    """One logical-replication preflight assertion."""

    code: str
    passed: bool
    severity: CheckSeverity
    message: str
    hint: str | None = None


@dataclass(frozen=True, slots=True)
class ReplicationValidationReport:
    """Secret-free result of PostgreSQL logical-replication validation."""

    source_table: str
    publication: str
    server_version_num: int
    wal_level: str
    checks: tuple[ReplicationCheck, ...]

    @property
    def ok(self) -> bool:
        return not self.errors

    @property
    def errors(self) -> tuple[ReplicationCheck, ...]:
        return tuple(
            check for check in self.checks if not check.passed and check.severity == "error"
        )

    @property
    def warnings(self) -> tuple[ReplicationCheck, ...]:
        return tuple(
            check for check in self.checks if not check.passed and check.severity == "warning"
        )

    def raise_for_errors(self) -> None:
        if not self.ok:
            raise ReplicationPreconditionError(self)


def _validation_query(config: PostgresCDCConfig) -> str:
    schema, table = normalize_postgres_relation(config.source_table)
    schema_literal = _quote_postgres_literal(schema)
    table_literal = _quote_postgres_literal(table)
    publication_literal = _quote_postgres_literal(config.publication)
    expected_user_literal = _quote_postgres_literal(config.expected_user)
    expected_database_literal = _quote_postgres_literal(config.expected_database)
    return f"""
WITH source_relation AS (
    SELECT
        c.oid,
        c.relowner,
        c.relkind,
        c.relreplident,
        c.relrowsecurity,
        c.relforcerowsecurity,
        EXISTS (
            SELECT 1
            FROM pg_catalog.pg_index i
            WHERE i.indrelid = c.oid AND i.indisprimary
        ) AS has_primary_key
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = {schema_literal}
      AND c.relname = {table_literal}
),
role_info AS (
    SELECT
        r.oid,
        r.rolsuper,
        (r.rolreplication OR r.rolsuper) AS has_replication,
        (r.rolbypassrls OR r.rolsuper) AS bypasses_rls
    FROM pg_catalog.pg_roles r
    WHERE r.rolname = current_user
),
etl_schema AS (
    SELECT n.oid, n.nspowner
    FROM pg_catalog.pg_namespace n
    WHERE n.nspname = 'etl'
),
publication_info AS (
    SELECT
        p.puballtables,
        p.pubinsert,
        p.pubupdate,
        p.pubdelete
    FROM pg_catalog.pg_publication p
    WHERE p.pubname = {publication_literal}
),
publication_relation AS (
    SELECT
        (pg_catalog.to_jsonb(pr) ->> 'prqual') IS NOT NULL AS has_row_filter,
        (pg_catalog.to_jsonb(pr) ->> 'prattrs') IS NOT NULL AS has_column_list
    FROM pg_catalog.pg_publication_rel pr
    JOIN pg_catalog.pg_publication p ON p.oid = pr.prpubid
    JOIN source_relation s ON s.oid = pr.prrelid
    WHERE p.pubname = {publication_literal}
)
SELECT
    current_user = {expected_user_literal} AS session_user_matches,
    current_database() = {expected_database_literal} AS session_database_matches,
    current_setting('server_version_num')::integer AS server_version_num,
    current_setting('wal_level') AS wal_level,
    current_setting('max_replication_slots')::integer AS max_replication_slots,
    current_setting('max_wal_senders')::integer AS max_wal_senders,
    GREATEST(
        current_setting('max_replication_slots')::integer
            - (SELECT count(*)::integer FROM pg_catalog.pg_replication_slots),
        0
    ) AS free_replication_slots,
    GREATEST(
        current_setting('max_wal_senders')::integer
            - (SELECT count(*)::integer FROM pg_catalog.pg_stat_replication),
        0
    ) AS free_wal_senders,
    COALESCE((SELECT has_replication FROM role_info), FALSE) AS has_replication,
    COALESCE(
        (
            SELECT
                CASE
                    WHEN r.rolsuper THEN TRUE
                    ELSE
                        has_database_privilege(
                            current_user,
                            current_database(),
                            'CREATE'
                        )
                        AND (
                            e.oid IS NULL
                            OR (
                                has_schema_privilege(
                                    current_user,
                                    e.oid,
                                    'USAGE'
                                )
                                AND has_schema_privilege(
                                    current_user,
                                    e.oid,
                                    'CREATE'
                                )
                                AND NOT EXISTS (
                                    SELECT 1
                                    FROM pg_catalog.pg_class state_relation
                                    WHERE state_relation.relnamespace = e.oid
                                      AND NOT pg_has_role(
                                          current_user,
                                          state_relation.relowner,
                                          'USAGE'
                                      )
                                )
                                AND NOT EXISTS (
                                    SELECT 1
                                    FROM pg_catalog.pg_type state_type
                                    WHERE state_type.typnamespace = e.oid
                                      AND NOT pg_has_role(
                                          current_user,
                                          state_type.typowner,
                                          'USAGE'
                                      )
                                )
                            )
                        )
                END
            FROM role_info r
            LEFT JOIN etl_schema e ON TRUE
        ),
        FALSE
    ) AS state_store_ddl_ready,
    EXISTS (SELECT 1 FROM source_relation) AS source_exists,
    COALESCE((SELECT relkind = 'r' FROM source_relation), FALSE)
        AS source_is_table,
    COALESCE((SELECT has_primary_key FROM source_relation), FALSE) AS has_primary_key,
    COALESCE((SELECT relreplident FROM source_relation), 'n') AS replica_identity,
    COALESCE(
        (
            SELECT has_schema_privilege(current_user, n.oid, 'USAGE')
            FROM pg_catalog.pg_namespace n
            WHERE n.nspname = {schema_literal}
        ),
        FALSE
    ) AS has_schema_usage,
    COALESCE(
        (SELECT has_table_privilege(current_user, oid, 'SELECT') FROM source_relation),
        FALSE
    ) AS has_table_select,
    COALESCE(
        (
            SELECT
                NOT s.relrowsecurity
                OR r.bypasses_rls
                OR (s.relowner = r.oid AND NOT s.relforcerowsecurity)
            FROM source_relation s
            CROSS JOIN role_info r
        ),
        FALSE
    ) AS row_security_safe,
    EXISTS (SELECT 1 FROM publication_info) AS publication_exists,
    EXISTS (
        SELECT 1
        FROM pg_catalog.pg_publication_tables pt
        WHERE pt.pubname = {publication_literal}
          AND pt.schemaname = {schema_literal}
          AND pt.tablename = {table_literal}
    ) AS publication_has_table,
    COALESCE(
        (SELECT NOT has_row_filter FROM publication_relation),
        TRUE
    ) AS publication_has_no_row_filter,
    COALESCE(
        (SELECT NOT has_column_list FROM publication_relation),
        TRUE
    ) AS publication_includes_all_columns,
    COALESCE((SELECT puballtables FROM publication_info), FALSE)
        AS publication_all_tables,
    (
        SELECT count(*)::integer
        FROM pg_catalog.pg_publication_tables pt
        WHERE pt.pubname = {publication_literal}
    ) AS publication_table_count,
    COALESCE((SELECT pubinsert FROM publication_info), FALSE) AS publishes_insert,
    COALESCE((SELECT pubupdate FROM publication_info), FALSE) AS publishes_update,
    COALESCE((SELECT pubdelete FROM publication_info), FALSE) AS publishes_delete
""".strip()


def _mapping_from_result(result: Any) -> Mapping[str, Any]:
    if isinstance(result, Mapping):
        return result
    mappings = getattr(result, "mappings", None)
    if callable(mappings):
        mapping_result = mappings()
        first = mapping_result.first()
        if first is None:
            raise ReplicationValidationError("PostgreSQL validation query returned no row")
        return cast(Mapping[str, Any], first)
    first_method = getattr(result, "first", None)
    if callable(first_method):
        first = first_method()
        if first is None:
            raise ReplicationValidationError("PostgreSQL validation query returned no row")
        mapping = getattr(first, "_mapping", None)
        if mapping is not None:
            return cast(Mapping[str, Any], mapping)
    raise ReplicationValidationError("PostgreSQL validation result does not expose a row mapping")


def _raise_detached_validation_error(error: ReplicationValidationError) -> NoReturn:
    """Raise a public validation error without retaining a driver exception."""

    error = error.with_traceback(None)
    try:
        raise error from None
    except ReplicationValidationError as public_error:
        public_error.__cause__ = None
        public_error.__context__ = None
        public_error.__suppress_context__ = True
        raise


def _execute_dbapi_readonly(connection: Any, sql: str) -> Mapping[str, Any]:
    cursor = connection.cursor()
    try:
        cursor.execute(sql)
        row = cursor.fetchone()
        if row is None:
            raise ReplicationValidationError("PostgreSQL validation query returned no row")
        if isinstance(row, Mapping):
            return row
        description = cursor.description
        if description is None:
            raise ReplicationValidationError("PostgreSQL validation query did not return columns")
        names = (str(getattr(item, "name", item[0])) for item in description)
        return dict(zip(names, row, strict=True))
    finally:
        close = getattr(cursor, "close", None)
        if callable(close):
            close()


def _execute_readonly(connection: Any, sql: str) -> Mapping[str, Any]:
    if hasattr(connection, "exec_driver_sql"):
        result = connection.exec_driver_sql(sql)
        if inspect.isawaitable(result):
            raise TypeError(
                "An async PostgreSQL connection was passed to the synchronous validator; "
                "use validate_logical_replication_async"
            )
        return _mapping_from_result(result)
    if hasattr(connection, "cursor"):
        return _execute_dbapi_readonly(connection, sql)
    if hasattr(connection, "connect"):
        with connection.connect() as child:
            return _execute_readonly(child, sql)
    if hasattr(connection, "execute"):
        result = connection.execute(sql)
        if inspect.isawaitable(result):
            raise TypeError(
                "An async PostgreSQL connection was passed to the synchronous validator; "
                "use validate_logical_replication_async"
            )
        return _mapping_from_result(result)
    raise TypeError("Expected a SQLAlchemy Engine/Connection or PostgreSQL DB-API connection")


async def _execute_async_dbapi_readonly(
    connection: Any,
    sql: str,
) -> Mapping[str, Any]:
    cursor_context = connection.cursor()
    async with cursor_context as cursor:
        executed = cursor.execute(sql)
        if inspect.isawaitable(executed):
            await executed
        row = cursor.fetchone()
        if inspect.isawaitable(row):
            row = await row
        if row is None:
            raise ReplicationValidationError("PostgreSQL validation query returned no row")
        if isinstance(row, Mapping):
            return row
        description = cursor.description
        if description is None:
            raise ReplicationValidationError("PostgreSQL validation query did not return columns")
        names = (str(getattr(item, "name", item[0])) for item in description)
        return dict(zip(names, row, strict=True))


async def _execute_readonly_async(connection: Any, sql: str) -> Mapping[str, Any]:
    if hasattr(connection, "fetchrow"):
        row = await connection.fetchrow(sql)
        if row is None:
            raise ReplicationValidationError("PostgreSQL validation query returned no row")
        return cast(Mapping[str, Any], row)
    if hasattr(connection, "exec_driver_sql"):
        result = connection.exec_driver_sql(sql)
        if inspect.isawaitable(result):
            result = await result
        return _mapping_from_result(result)
    if hasattr(connection, "cursor"):
        return await _execute_async_dbapi_readonly(connection, sql)
    if hasattr(connection, "connect"):
        async with connection.connect() as child:
            return await _execute_readonly_async(child, sql)
    if hasattr(connection, "execute"):
        result = connection.execute(sql)
        if inspect.isawaitable(result):
            result = await result
        return _mapping_from_result(result)
    raise TypeError("Expected SQLAlchemy AsyncEngine/AsyncConnection or asyncpg connection")


def _bool(row: Mapping[str, Any], key: str) -> bool:
    return bool(row.get(key, False))


def _report_from_row(
    config: PostgresCDCConfig,
    row: Mapping[str, Any],
) -> ReplicationValidationReport:
    checks: list[ReplicationCheck] = []

    def add(
        code: str,
        passed: bool,
        message: str,
        *,
        severity: CheckSeverity = "error",
        hint: str | None = None,
    ) -> None:
        checks.append(
            ReplicationCheck(
                code=code,
                passed=passed,
                severity=severity,
                message=message,
                hint=hint,
            )
        )

    server_version_num = int(row.get("server_version_num", 0))
    wal_level = str(row.get("wal_level", "unknown"))
    add(
        "session_user_matches_uri",
        _bool(row, "session_user_matches"),
        "Validation session role matches the connector URI role",
        hint="Run preflight through the same PostgreSQL role configured for the connector.",
    )
    add(
        "session_database_matches_uri",
        _bool(row, "session_database_matches"),
        "Validation session database matches the connector URI database",
        hint="Run preflight against the same database configured for the connector.",
    )
    add(
        "postgres_version",
        server_version_num >= 100000,
        "PostgreSQL server supports built-in logical publications",
        hint="Use PostgreSQL 10 or later.",
    )
    add(
        "wal_level_logical",
        wal_level.lower() == "logical",
        "wal_level is logical",
        hint="Set wal_level=logical and restart PostgreSQL.",
    )
    add(
        "replication_slots_available",
        int(row.get("max_replication_slots", 0)) > 0,
        "At least one logical replication slot can be created",
        hint="Set max_replication_slots to a positive value and restart PostgreSQL.",
    )
    add(
        "wal_senders_available",
        int(row.get("max_wal_senders", 0)) > 0,
        "At least one WAL sender is configured",
        hint="Set max_wal_senders to a positive value and restart PostgreSQL.",
    )
    add(
        "replication_slot_capacity",
        int(row.get("free_replication_slots", row.get("max_replication_slots", 0))) > 0,
        "An unused logical replication slot is currently available",
        severity="warning",
        hint=(
            "Free a replication slot or increase max_replication_slots. A connector "
            "resuming its existing managed slot does not require a new slot."
        ),
    )
    add(
        "wal_sender_capacity",
        int(row.get("free_wal_senders", row.get("max_wal_senders", 0))) > 0,
        "An unused WAL sender is currently available",
        severity="warning",
        hint="Free a WAL sender or increase max_wal_senders before first startup.",
    )
    add(
        "role_has_replication",
        _bool(row, "has_replication"),
        "Current PostgreSQL role has REPLICATION (or superuser) privilege",
        hint="Grant REPLICATION to the dedicated Feldera login role.",
    )
    add(
        "state_store_ddl",
        _bool(row, "state_store_ddl_ready"),
        "Current role can create or migrate Feldera's connector-owned etl state store",
        hint=(
            "Use a dedicated Feldera role with database CREATE. If etl already "
            "exists, it also needs USAGE/CREATE there and ownership of every "
            "state-store object. The upstream migration executes CREATE SCHEMA "
            "IF NOT EXISTS before its table migrations."
        ),
    )
    source_exists = _bool(row, "source_exists")
    add(
        "source_table_exists",
        source_exists,
        "CDC source relation exists",
        hint="Create the source table or correct source_table.",
    )
    add(
        "source_is_table",
        _bool(row, "source_is_table"),
        "CDC source is an ordinary, non-partitioned PostgreSQL table",
        hint=(
            "Use a relkind='r' table. PgViewKit alpha does not model partition "
            "leaf identities or publication-via-root behavior."
        ),
    )
    add(
        "schema_usage",
        _bool(row, "has_schema_usage"),
        "Current role has USAGE on the source schema",
        hint="Grant USAGE on the source schema.",
    )
    add(
        "table_select",
        _bool(row, "has_table_select"),
        "Current role has SELECT on the source table",
        hint="Grant SELECT on the source table.",
    )
    add(
        "row_security_safe",
        _bool(row, "row_security_safe"),
        "Row-level security cannot make the snapshot diverge from WAL changes",
        hint=(
            "Disable/avoid forced RLS for this source, or use a dedicated role with "
            "BYPASSRLS after a security review."
        ),
    )
    has_primary_key = _bool(row, "has_primary_key")
    add(
        "source_primary_key",
        has_primary_key,
        "CDC source table has a primary key",
        hint="Add a stable primary key required for UPDATE and DELETE capture.",
    )

    replica_identity = str(row.get("replica_identity", "n"))
    replica_full = replica_identity == "f"
    add(
        "replica_identity_full",
        replica_full,
        "Source table uses REPLICA IDENTITY FULL",
        hint=(
            "Run ALTER TABLE ... REPLICA IDENTITY FULL so updates/deletes include "
            "old row values needed for retractions."
        ),
    )

    publication_exists = _bool(row, "publication_exists")
    add(
        "publication_exists",
        publication_exists,
        "Configured publication exists",
        hint="Review and run SQL from generate_postgres_setup().",
    )
    add(
        "publication_has_table",
        _bool(row, "publication_has_table"),
        "Configured publication contains the source table",
        hint="Add the source table to the configured publication.",
    )
    add(
        "publication_no_row_filter",
        _bool(row, "publication_has_no_row_filter"),
        "Publication includes every row from the source table",
        hint=(
            "Remove the publication row filter. PgViewKit alpha models the full "
            "source relation, not a filtered subset."
        ),
    )
    add(
        "publication_all_columns",
        _bool(row, "publication_includes_all_columns"),
        "Publication includes every source-table column",
        hint=(
            "Remove the publication column list. PgViewKit alpha requires the "
            "complete reflected source row."
        ),
    )
    add(
        "publication_is_dedicated",
        not _bool(row, "publication_all_tables")
        and int(row.get("publication_table_count", 0)) == 1,
        "Configured publication is dedicated to exactly this source table",
        hint=(
            "Use one publication per source table. Shared/all-table publications "
            "expand WAL work and connector data exposure beyond the declared source."
        ),
    )
    add(
        "publication_insert",
        _bool(row, "publishes_insert"),
        "Publication emits INSERT operations",
        hint="Include insert in the publication publish option.",
    )
    add(
        "publication_update",
        _bool(row, "publishes_update"),
        "Publication emits UPDATE operations",
        hint="Include update in the publication publish option.",
    )
    add(
        "publication_delete",
        _bool(row, "publishes_delete"),
        "Publication emits DELETE operations",
        hint="Include delete in the publication publish option.",
    )
    return ReplicationValidationReport(
        source_table=config.normalized_source_table,
        publication=config.publication,
        server_version_num=server_version_num,
        wal_level=wal_level,
        checks=tuple(checks),
    )


def validate_logical_replication(
    connection: Any,
    config: PostgresCDCConfig,
    *,
    raise_on_error: bool = False,
) -> ReplicationValidationReport:
    """Run one read-only catalog query validating CDC preconditions.

    ``connection`` may be a SQLAlchemy sync Engine/Connection or a PostgreSQL
    DB-API connection.  No DDL, grants, slot creation, or session mutation is
    performed.
    """

    try:
        row = _execute_readonly(connection, _validation_query(config))
    except (TypeError, ReplicationValidationError):
        raise
    except Exception:
        # Driver exceptions can contain DSNs.  Do not incorporate or chain them
        # into a public error that may be returned by a FastAPI handler.
        _raise_detached_validation_error(
            ReplicationValidationError(
                "PostgreSQL logical replication validation query failed (details redacted)"
            )
        )
    report = _report_from_row(config, row)
    if raise_on_error:
        report.raise_for_errors()
    return report


async def validate_logical_replication_async(
    connection: Any,
    config: PostgresCDCConfig,
    *,
    raise_on_error: bool = False,
) -> ReplicationValidationReport:
    """Async counterpart for SQLAlchemy async and asyncpg connections."""

    try:
        row = await _execute_readonly_async(connection, _validation_query(config))
    except (TypeError, ReplicationValidationError):
        raise
    except Exception:
        _raise_detached_validation_error(
            ReplicationValidationError(
                "PostgreSQL logical replication validation query failed (details redacted)"
            )
        )
    report = _report_from_row(config, row)
    if raise_on_error:
        report.raise_for_errors()
    return report


@dataclass(frozen=True, slots=True)
class PostgresSetupPlan:
    """Reviewable, non-secret PostgreSQL DDL that is never auto-executed."""

    publication: str
    source_table: str
    statements: tuple[str, ...]
    notes: tuple[str, ...] = ()

    @property
    def sql(self) -> str:
        return "\n\n".join(self.statements) + ("\n" if self.statements else "")


@dataclass(frozen=True, slots=True)
class PostgresStateStoreSetupPlan:
    """Reviewable DDL for Feldera's connector-owned PostgreSQL state store."""

    schema: str
    statements: tuple[str, ...]
    notes: tuple[str, ...] = ()

    @property
    def sql(self) -> str:
        return "\n\n".join(self.statements) + ("\n" if self.statements else "")


def generate_postgres_state_store_setup() -> PostgresStateStoreSetupPlan:
    """Generate idempotent, race-safe setup SQL for Feldera's ``etl`` schema.

    Feldera 0.324 PostgreSQL CDC connectors migrate a shared state store in the
    source database.  Starting multiple connectors against an absent schema can
    race inside PostgreSQL's namespace catalog.  Operators must execute this
    plan once, as the connector login, before starting any of those connectors.

    The transaction-scoped advisory lock serializes concurrent executions of
    this plan.  An existing schema is accepted only when the connector login
    independently has both ``USAGE`` and ``CREATE``; the regular replication
    preflight remains responsible for validating connector-owned state objects.
    """

    statement = """DO $pgviewkit$
DECLARE
    state_schema_oid oid;
BEGIN
    PERFORM pg_catalog.pg_advisory_xact_lock(
        pg_catalog.hashtextextended('pgviewkit:feldera:etl-state-store', 0)
    );

    SELECT n.oid
    INTO state_schema_oid
    FROM pg_catalog.pg_namespace n
    WHERE n.nspname = 'etl';

    IF state_schema_oid IS NULL THEN
        EXECUTE
            'CREATE SCHEMA etl AUTHORIZATION '
            || pg_catalog.quote_ident(current_user);
    END IF;

    IF NOT pg_catalog.has_schema_privilege(current_user, 'etl', 'USAGE')
        OR NOT pg_catalog.has_schema_privilege(current_user, 'etl', 'CREATE')
    THEN
        RAISE EXCEPTION
            'Feldera connector login requires USAGE and CREATE on schema etl'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
END
$pgviewkit$;"""
    return PostgresStateStoreSetupPlan(
        schema="etl",
        statements=(statement,),
        notes=(
            "Review and execute once as the exact Feldera PostgreSQL connector login "
            "before starting any CDC connector.",
            "The advisory lock makes concurrent executions safe and the statement is idempotent.",
            "Treat schema etl and its connector-owned objects as Feldera-managed state.",
            "Run validate_logical_replication() for every source after setup.",
        ),
    )


def _ordinary_table_setup_guard(config: PostgresCDCConfig) -> str:
    schema, table = normalize_postgres_relation(config.source_table)
    schema_literal = _quote_postgres_literal(schema)
    table_literal = _quote_postgres_literal(table)
    body = f"""DECLARE
    source_kind "char";
BEGIN
    SELECT c.relkind
    INTO source_kind
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = {schema_literal}
      AND c.relname = {table_literal};

    IF source_kind IS NULL THEN
        RAISE EXCEPTION 'pgviewkit CDC source relation does not exist'
            USING ERRCODE = 'undefined_table';
    END IF;

    IF source_kind <> 'r' THEN
        RAISE EXCEPTION
            'pgviewkit alpha requires an ordinary non-partitioned source table'
            USING ERRCODE = 'wrong_object_type';
    END IF;
END"""
    counter = 0
    tag = "$pgviewkit$"
    while tag in body:
        counter += 1
        tag = f"$pgviewkit_{counter}$"
    return f"DO {tag}\n{body}\n{tag};"


def _publication_setup_statement(config: PostgresCDCConfig) -> str:
    schema, table = normalize_postgres_relation(config.source_table)
    qualified_table = f"{quote_postgres_identifier(schema)}.{quote_postgres_identifier(table)}"
    publication_identifier = quote_postgres_identifier(config.publication)
    publication_literal = _quote_postgres_literal(config.publication)
    schema_literal = _quote_postgres_literal(schema)
    table_literal = _quote_postgres_literal(table)
    create_sql_literal = _quote_postgres_literal(
        f"CREATE PUBLICATION {publication_identifier} FOR TABLE {qualified_table}"
    )
    add_sql_literal = _quote_postgres_literal(
        f"ALTER PUBLICATION {publication_identifier} ADD TABLE {qualified_table}"
    )
    body = f"""BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_publication
        WHERE pubname = {publication_literal}
    ) THEN
        BEGIN
            EXECUTE {create_sql_literal};
        EXCEPTION WHEN duplicate_object THEN
            NULL;
        END;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_publication_tables
        WHERE pubname = {publication_literal}
          AND schemaname = {schema_literal}
          AND tablename = {table_literal}
    ) THEN
        BEGIN
            EXECUTE {add_sql_literal};
        EXCEPTION WHEN duplicate_object THEN
            NULL;
        END;
    END IF;
END"""
    counter = 0
    tag = "$pgviewkit$"
    while tag in body:
        counter += 1
        tag = f"$pgviewkit_{counter}$"
    return f"DO {tag}\n{body}\n{tag};"


def generate_postgres_truncate_guard(config: PostgresCDCConfig) -> str:
    """Generate an idempotent table-level guard for the no-TRUNCATE contract.

    Feldera 0.324's native CDC adapter ignores PostgreSQL TRUNCATE events.
    A regular ``BEFORE TRUNCATE`` trigger (not an event trigger) is therefore
    the correct optional database-side enforcement mechanism.
    """

    schema, table = normalize_postgres_relation(config.source_table)
    qualified_table = f"{quote_postgres_identifier(schema)}.{quote_postgres_identifier(table)}"
    digest = hashlib.sha256(f"{schema}\0{table}".encode()).hexdigest()[:12]
    function_name = f"pgviewkit_forbid_truncate_{digest}"
    trigger_name = f"pgviewkit_no_truncate_{digest}"
    qualified_function = (
        f"{quote_postgres_identifier(schema)}.{quote_postgres_identifier(function_name)}"
    )
    trigger_identifier = quote_postgres_identifier(trigger_name)
    function_sql = f"""CREATE OR REPLACE FUNCTION {qualified_function}()
RETURNS trigger
LANGUAGE plpgsql
AS $pgviewkit$
BEGIN
    RAISE EXCEPTION 'TRUNCATE is forbidden for a pgviewkit CDC source'
        USING ERRCODE = 'object_not_in_prerequisite_state';
END
$pgviewkit$;"""
    create_trigger = (
        f"CREATE TRIGGER {trigger_identifier} BEFORE TRUNCATE ON {qualified_table} "
        f"FOR EACH STATEMENT EXECUTE FUNCTION {qualified_function}()"
    )
    create_trigger_literal = _quote_postgres_literal(create_trigger)
    trigger_literal = _quote_postgres_literal(trigger_name)
    relation_literal = _quote_postgres_literal(qualified_table)
    function_regprocedure_literal = _quote_postgres_literal(f"{qualified_function}()")
    trigger_sql = f"""DO $pgviewkit$
DECLARE
    existing_tgisinternal boolean;
    existing_tgfoid oid;
    existing_tgtype smallint;
    existing_tgenabled "char";
BEGIN
    SELECT t.tgisinternal, t.tgfoid, t.tgtype, t.tgenabled
    INTO
        existing_tgisinternal,
        existing_tgfoid,
        existing_tgtype,
        existing_tgenabled
    FROM pg_catalog.pg_trigger t
    WHERE t.tgrelid = {relation_literal}::regclass
      AND t.tgname = {trigger_literal};

    IF FOUND THEN
        IF existing_tgisinternal
            OR existing_tgfoid
                <> {function_regprocedure_literal}::pg_catalog.regprocedure
            OR existing_tgtype <> 34
            OR existing_tgenabled NOT IN ('O', 'A')
        THEN
            RAISE EXCEPTION
                'existing pgviewkit truncate trigger does not enforce the expected contract'
                USING ERRCODE = 'object_not_in_prerequisite_state';
        END IF;
    ELSE
        EXECUTE {create_trigger_literal};
    END IF;
END
$pgviewkit$;"""
    return f"{function_sql}\n\n{trigger_sql}"


def generate_postgres_setup(
    config: PostgresCDCConfig,
    *,
    include_replica_identity: bool = True,
    include_truncate_guard: bool = False,
) -> PostgresSetupPlan:
    """Generate idempotent publication membership and replica-identity SQL.

    The plan contains no connection URI or credentials.  It is not executed.
    Publication creation is scoped to exactly one source table; an existing
    publication is preserved and only missing membership is added.  The
    ``REPLICA IDENTITY FULL`` statement is itself idempotent.
    """

    schema, table = normalize_postgres_relation(config.source_table)
    qualified_table = f"{quote_postgres_identifier(schema)}.{quote_postgres_identifier(table)}"
    statements: list[str] = [_ordinary_table_setup_guard(config)]
    if include_replica_identity:
        statements.append(f"ALTER TABLE ONLY {qualified_table} REPLICA IDENTITY FULL;")
    statements.append(_publication_setup_statement(config))
    if include_truncate_guard:
        statements.append(generate_postgres_truncate_guard(config))
    return PostgresSetupPlan(
        publication=config.publication,
        source_table=config.normalized_source_table,
        statements=tuple(statements),
        notes=(
            "Review and execute with a role that owns the source table/publication.",
            "PgViewKit alpha accepts only ordinary, non-partitioned source tables.",
            "Grant the connector login CONNECT, schema USAGE, table SELECT, "
            "and REPLICATION separately.",
            "Source tables MUST NOT be truncated after the initial snapshot. "
            "Use DELETE or enable the optional table-level truncate guard.",
            "Run validate_logical_replication() after applying the reviewed SQL.",
        ),
    )


__all__ = [
    "PostgresCDCConfig",
    "PostgresCDCSourceIdentity",
    "PostgresConfigurationError",
    "PostgresSetupPlan",
    "PostgresStateStoreSetupPlan",
    "ReplicationCheck",
    "ReplicationPreconditionError",
    "ReplicationValidationError",
    "ReplicationValidationReport",
    "build_postgres_cdc_connector",
    "format_postgres_relation",
    "generate_postgres_setup",
    "generate_postgres_state_store_setup",
    "generate_postgres_truncate_guard",
    "normalize_postgres_relation",
    "postgres_cdc_source_identity",
    "quote_postgres_identifier",
    "redact_connector_secrets",
    "redact_postgres_uri",
    "validate_logical_replication",
    "validate_logical_replication_async",
]
