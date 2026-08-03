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
import importlib
import inspect
import json
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, nullcontext, suppress
from dataclasses import dataclass, field
from typing import Any, Literal, NoReturn, cast
from urllib.parse import unquote, urlsplit

from ._async import complete_async_call, run_async_call_with_deadline

CheckSeverity = Literal["warning", "error"]

_DEFAULT_ASYNC_POSTGRES_TIMEOUT_S = 30.0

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
_CANONICAL_CDC_HOST_RE = re.compile(r"\A[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?\Z")
_CANONICAL_CDC_DATABASE_RE = re.compile(r"\A[A-Za-z0-9._~-]+\Z")
_CANONICAL_CDC_USERNAME_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9._~-]*\Z")
_CANONICAL_CDC_PASSWORD_RE = re.compile(r"\A[A-Za-z0-9._~-]+\Z")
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


def _raise_detached_postgres_error(error: Exception) -> NoReturn:
    """Raise a public PostgreSQL error without retaining driver diagnostics."""

    error = error.with_traceback(None)
    try:
        raise error from None
    except Exception as public_error:
        public_error.__cause__ = None
        public_error.__context__ = None
        public_error.__suppress_context__ = True
        raise


async def _run_async_postgres_with_deadline(
    function: Callable[[], Awaitable[Any]],
    *,
    timeout_s: float,
    operation: str,
) -> Any:
    return await run_async_call_with_deadline(
        function,
        timeout_s=timeout_s,
        operation=operation,
    )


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


_TRUNCATE_GUARD_FUNCTION_BODY = """BEGIN
    RAISE EXCEPTION 'TRUNCATE is forbidden for a pgviewkit CDC source'
        USING ERRCODE = 'object_not_in_prerequisite_state';
END"""
_TRUNCATE_GUARD_FUNCTION_CONFIG = ("search_path=pg_catalog",)


def _postgres_truncate_guard_names(config: PostgresCDCConfig) -> tuple[str, str]:
    """Return the deterministic function and trigger names for one source."""

    schema, table = normalize_postgres_relation(config.source_table)
    digest = hashlib.sha256(f"{schema}\0{table}".encode()).hexdigest()[:12]
    return (
        f"pgviewkit_forbid_truncate_{digest}",
        f"pgviewkit_no_truncate_{digest}",
    )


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
    authority_user = unquote(parsed.username or "")
    path_database = unquote(parsed.path[1:] if parsed.path.startswith("/") else parsed.path)
    return authority_user, path_database


def _postgres_uri_pipeline_components(uri: str) -> tuple[str, int, str]:
    """Return the exact URL components hashed by pinned Supabase ETL.

    ``PostgresCDCConfig`` admits only a deliberately small canonical URI
    subset. Within that subset Python's spelling is byte-identical to
    ``url::Url::{host_str,port,path}`` in the Rust dependency pinned by
    Feldera 0.324. This is a safety boundary: guessing URL canonicalization
    could inspect or delete a different connector's state.
    """

    parsed = urlsplit(uri)
    authority = parsed.netloc.rsplit("@", 1)[-1]
    raw_host = authority.rsplit(":", 1)[0] if ":" in authority else authority
    return raw_host, parsed.port or 5432, parsed.path[1:]


def _postgres_uri_endpoint_fingerprint(uri: str) -> str:
    """Hash the effective host and port without retaining endpoint text.

    The pinned Feldera connector parses the URI authority and ignores URI query
    options. Host names are case-insensitive and normalized to lower case.
    User information and passwords are deliberately excluded.
    """

    normalized_host, port_value, _database_path = _postgres_uri_pipeline_components(uri)
    payload = json.dumps(
        {"host": normalized_host, "port": port_value},
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _validate_postgres_uri(uri: str) -> None:
    if not isinstance(uri, str) or not uri:
        raise PostgresConfigurationError("A PostgreSQL URI is required")
    try:
        parsed = urlsplit(uri)
        port = parsed.port
    except ValueError:
        raise PostgresConfigurationError("Invalid PostgreSQL URI (credentials redacted)") from None
    raw_scheme, separator, _remainder = uri.partition("://")
    if separator != "://" or raw_scheme not in {"postgres", "postgresql"}:
        raise PostgresConfigurationError("PostgreSQL URI scheme must be postgres or postgresql")
    if not parsed.hostname:
        raise PostgresConfigurationError("PostgreSQL URI must include a host")
    if not parsed.username:
        raise PostgresConfigurationError("PostgreSQL URI must include a username")
    if not parsed.path or parsed.path == "/":
        raise PostgresConfigurationError("PostgreSQL URI must include a database name")
    if parsed.fragment:
        raise PostgresConfigurationError("PostgreSQL URI must not contain a fragment")
    if parsed.query:
        raise PostgresConfigurationError(
            "PostgreSQL URI query parameters are unsupported by the pinned Feldera "
            "connector; use explicit connector fields such as ssl_ca_pem"
        )
    if port is not None and not 1 <= port <= 65535:
        raise PostgresConfigurationError("PostgreSQL URI port must be in the range 1..65535")
    raw_userinfo = parsed.netloc.rsplit("@", 1)[0]
    raw_username, password_separator, raw_password = raw_userinfo.partition(":")
    if _CANONICAL_CDC_USERNAME_RE.fullmatch(raw_username) is None or (
        password_separator and _CANONICAL_CDC_PASSWORD_RE.fullmatch(raw_password) is None
    ):
        raise PostgresConfigurationError(
            "PostgreSQL CDC userinfo must use canonical unescaped ASCII syntax "
            "supported identically by the pinned connector and preflight driver"
        )
    authority = parsed.netloc.rsplit("@", 1)[-1]
    if any(character in authority for character in "[]%"):
        raise PostgresConfigurationError(
            "PostgreSQL CDC host must use canonical lowercase ASCII DNS or IPv4 syntax; "
            "IPv6 and encoded hosts are unsupported"
        )
    raw_host = authority.rsplit(":", 1)[0] if ":" in authority else authority
    if (
        _CANONICAL_CDC_HOST_RE.fullmatch(raw_host) is None
        or ".." in raw_host
        or any(
            not label or len(label) > 63 or label.startswith("-") or label.endswith("-")
            for label in raw_host.split(".")
        )
        or parsed.hostname != raw_host
    ):
        raise PostgresConfigurationError(
            "PostgreSQL CDC host must use canonical lowercase ASCII DNS or IPv4 syntax"
        )
    host_labels = raw_host.split(".")
    if host_labels[-1].isdigit() and (
        len(host_labels) != 4
        or any(
            not label.isdigit() or str(int(label)) != label or int(label) > 255
            for label in host_labels
        )
    ):
        raise PostgresConfigurationError(
            "numeric PostgreSQL CDC hosts must use canonical four-part decimal IPv4 syntax"
        )
    raw_port = authority[len(raw_host) :]
    if raw_port and (
        not raw_port.startswith(":")
        or not raw_port[1:].isdigit()
        or (len(raw_port[1:]) > 1 and raw_port[1:].startswith("0"))
    ):
        raise PostgresConfigurationError(
            "PostgreSQL CDC port must use canonical unsigned decimal syntax"
        )
    database_path = parsed.path[1:]
    if (
        database_path in {".", ".."}
        or "/" in database_path
        or _CANONICAL_CDC_DATABASE_RE.fullmatch(database_path) is None
    ):
        raise PostgresConfigurationError(
            "PostgreSQL CDC database must use one canonical unescaped URL path segment"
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

    @property
    def endpoint_fingerprint(self) -> str:
        """Secret-free digest of the effective PostgreSQL host and port."""

        return _postgres_uri_endpoint_fingerprint(self.uri)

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
    endpoint_fingerprint: str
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
            "endpoint_fingerprint": self.endpoint_fingerprint,
            "role": self.role,
            "database": self.database,
            "schema": self.schema,
            "table": self.table,
            "publication": self.publication,
        }


@dataclass(frozen=True, slots=True)
class PostgresCDCObservedIdentity:
    """Physical PostgreSQL objects observed by a strict CDC preflight."""

    system_identifier: int
    timeline_id: int
    database_oid: int
    table_oid: int
    table_relfilenode: int
    table_reltablespace: int
    table_relpersistence: str
    publication_oid: int
    publication_membership_oid: int
    publication_publishes_truncate: bool
    truncate_guard_trigger_oid: int
    truncate_guard_function_oid: int
    truncate_guard_fingerprint: str

    def __post_init__(self) -> None:
        limits = {
            "system_identifier": (self.system_identifier, 1 << 64),
            "timeline_id": (self.timeline_id, 1 << 32),
            "database_oid": (self.database_oid, 1 << 32),
            "table_oid": (self.table_oid, 1 << 32),
            "table_relfilenode": (self.table_relfilenode, 1 << 32),
            "publication_oid": (self.publication_oid, 1 << 32),
            "publication_membership_oid": (self.publication_membership_oid, 1 << 32),
            "truncate_guard_trigger_oid": (self.truncate_guard_trigger_oid, 1 << 32),
            "truncate_guard_function_oid": (self.truncate_guard_function_oid, 1 << 32),
        }
        for name, (value, upper_bound) in limits.items():
            if isinstance(value, bool) or not isinstance(value, int) or not 0 < value < upper_bound:
                raise PostgresConfigurationError(
                    f"observed PostgreSQL {name} must be a positive integer"
                )
        if (
            isinstance(self.table_reltablespace, bool)
            or not isinstance(self.table_reltablespace, int)
            or not 0 <= self.table_reltablespace < (1 << 32)
        ):
            raise PostgresConfigurationError(
                "observed PostgreSQL table_reltablespace must be a non-negative integer"
            )
        if self.table_relpersistence not in {"p", "u", "t"}:
            raise PostgresConfigurationError(
                "observed PostgreSQL table_relpersistence must be p, u, or t"
            )
        if not isinstance(self.publication_publishes_truncate, bool):
            raise PostgresConfigurationError(
                "observed PostgreSQL publication_publishes_truncate must be boolean"
            )
        if not isinstance(self.truncate_guard_fingerprint, str) or not re.fullmatch(
            r"[0-9a-f]{64}", self.truncate_guard_fingerprint
        ):
            raise PostgresConfigurationError(
                "observed PostgreSQL truncate_guard_fingerprint must be a SHA-256 digest"
            )

    @property
    def publication_membership_fingerprint(self) -> str:
        """Return a secret-free digest of the exact publication-table binding."""

        payload = json.dumps(
            {
                "publication_membership_oid": self.publication_membership_oid,
                "publication_oid": self.publication_oid,
                "table_oid": self.table_oid,
            },
            allow_nan=False,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def as_dict(self) -> dict[str, int | str | bool]:
        """Return the canonical JSON-compatible physical identity payload."""

        return {
            "system_identifier": self.system_identifier,
            "timeline_id": self.timeline_id,
            "database_oid": self.database_oid,
            "table_oid": self.table_oid,
            "table_relfilenode": self.table_relfilenode,
            "table_reltablespace": self.table_reltablespace,
            "table_relpersistence": self.table_relpersistence,
            "publication_oid": self.publication_oid,
            "publication_membership_oid": self.publication_membership_oid,
            "publication_membership_fingerprint": self.publication_membership_fingerprint,
            "publication_publishes_truncate": self.publication_publishes_truncate,
            "truncate_guard_trigger_oid": self.truncate_guard_trigger_oid,
            "truncate_guard_function_oid": self.truncate_guard_function_oid,
            "truncate_guard_fingerprint": self.truncate_guard_fingerprint,
        }


def postgres_cdc_pipeline_id(config: PostgresCDCConfig) -> int:
    """Reproduce Feldera 0.324's unsigned ETL pipeline identifier exactly."""

    try:
        from xxhash import xxh3_64_intdigest
    except ImportError as exc:  # pragma: no cover - declared dependency
        raise RuntimeError("xxhash is required for PostgreSQL CDC state identity") from exc

    host, port, database_path = _postgres_uri_pipeline_components(config.uri)
    stable_identity = (
        f"{host}:{port}/{database_path}\0{config.publication}\0{config.normalized_source_table}"
    )
    return xxh3_64_intdigest(stable_identity.encode("utf-8"))


def _signed_pipeline_id(pipeline_id: int) -> int:
    return pipeline_id if pipeline_id < (1 << 63) else pipeline_id - (1 << 64)


def _table_sync_slot_pattern(pipeline_id: int) -> str:
    prefix = f"supabase_etl_table_sync_{pipeline_id}_"
    return prefix.replace("\\", "\\\\").replace("_", "\\_").replace("%", "\\%") + "%"


def _state_store_group(configs: Sequence[PostgresCDCConfig]) -> tuple[int, ...]:
    if not configs:
        raise ValueError("at least one PostgreSQL CDC configuration is required")
    identities = {
        (
            config.endpoint_fingerprint,
            config.expected_database,
            config.expected_user,
        )
        for config in configs
    }
    if len(identities) != 1:
        raise ValueError(
            "one connector-state transaction must target one endpoint, database, and role"
        )
    pipeline_ids = tuple(postgres_cdc_pipeline_id(config) for config in configs)
    if len(set(pipeline_ids)) != len(pipeline_ids):
        raise ValueError(
            "PostgreSQL CDC configurations must not share a Feldera ETL pipeline identity"
        )
    return tuple(sorted(pipeline_ids))


def _connectable_context(connectable: Any) -> Any:
    connect = getattr(connectable, "connect", None)
    return connect() if callable(connect) else nullcontext(connectable)


_ETL_STATE_RELATIONS = (
    "etl.replication_state",
    "etl.table_schemas",
    "etl.destination_tables_metadata",
    "etl.replication_progress",
)


def _state_relation_presence_sql() -> str:
    return "SELECT pg_catalog.to_regclass(:relation) IS NOT NULL"


def _state_slot_count_sql(*, active_only: bool = False) -> str:
    active_clause = " AND active" if active_only else ""
    return (
        "SELECT count(*) FROM pg_catalog.pg_replication_slots "
        "WHERE (slot_name = :apply_slot "
        "OR slot_name LIKE :table_sync_pattern ESCAPE '\\')"
        f"{active_clause}"
    )


def _state_drop_slots_sql() -> str:
    return (
        "SELECT pg_catalog.pg_drop_replication_slot(slot_name) "
        "FROM pg_catalog.pg_replication_slots "
        "WHERE slot_name = :apply_slot "
        "OR slot_name LIKE :table_sync_pattern ESCAPE '\\'"
    )


def _state_relation_sql(relation: str, *, delete: bool) -> str:
    if relation not in _ETL_STATE_RELATIONS:
        raise AssertionError("PostgreSQL CDC state relation is not allowlisted")
    operation = "DELETE" if delete else "SELECT count(*)"
    return f"{operation} FROM {relation} WHERE pipeline_id = :pipeline_id"


def _state_advisory_lock_sql() -> str:
    return "SELECT pg_catalog.pg_advisory_xact_lock(:pipeline_id)"


def postgres_cdc_state_is_reset(
    connectable: Any,
    configs: Sequence[PostgresCDCConfig],
) -> bool:
    """Verify that no pinned ETL state rows or slots remain for the connectors."""

    try:
        from sqlalchemy import text
    except ImportError as exc:  # pragma: no cover - project dependency
        raise RuntimeError("SQLAlchemy is required for PostgreSQL CDC state checks") from exc

    pipeline_ids = _state_store_group(configs)
    with _connectable_context(connectable) as connection:
        relation_presence = {
            relation: connection.execute(
                text(_state_relation_presence_sql()),
                {"relation": relation},
            ).scalar_one()
            for relation in _ETL_STATE_RELATIONS
        }
        for pipeline_id in pipeline_ids:
            signed_id = _signed_pipeline_id(pipeline_id)
            apply_slot = f"supabase_etl_apply_{pipeline_id}"
            table_sync_pattern = _table_sync_slot_pattern(pipeline_id)
            slot_count = connection.execute(
                text(_state_slot_count_sql()),
                {
                    "apply_slot": apply_slot,
                    "table_sync_pattern": table_sync_pattern,
                },
            ).scalar_one()
            if int(slot_count) != 0:
                return False
            for relation, present in relation_presence.items():
                if not present:
                    continue
                row_count = connection.execute(
                    text(_state_relation_sql(relation, delete=False)),
                    {"pipeline_id": signed_id},
                ).scalar_one()
                if int(row_count) != 0:
                    return False
    return True


def reset_postgres_cdc_state(
    connectable: Any,
    configs: Sequence[PostgresCDCConfig],
    *,
    destructive_acknowledged: Literal[True],
) -> tuple[int, ...]:
    """Delete exact Feldera 0.324 ETL state and slots to force full snapshots.

    The caller must first stop the matching Feldera pipeline. This function
    refuses active slots and verifies the final result before returning.
    PostgreSQL replication-slot deletion is not rolled back with the
    surrounding SQL transaction, so an interrupted reset can be partial; a
    stopped pipeline may safely retry the exact same reset.
    """

    if destructive_acknowledged is not True:
        raise PostgresConfigurationError(
            "connector state reset requires destructive_acknowledged=True"
        )
    try:
        from sqlalchemy import text
    except ImportError as exc:  # pragma: no cover - project dependency
        raise RuntimeError("SQLAlchemy is required for PostgreSQL CDC state reset") from exc

    pipeline_ids = _state_store_group(configs)
    try:
        with _connectable_context(connectable) as connection:
            transaction = connection.begin()
            try:
                missing = tuple(
                    relation
                    for relation in _ETL_STATE_RELATIONS
                    if not connection.execute(
                        text(_state_relation_presence_sql()),
                        {"relation": relation},
                    ).scalar_one()
                )
                if missing:
                    raise PostgresConfigurationError(
                        "Feldera connector state store is incomplete; reset refused"
                    )
                for pipeline_id in pipeline_ids:
                    signed_id = _signed_pipeline_id(pipeline_id)
                    connection.execute(
                        text(_state_advisory_lock_sql()),
                        {"pipeline_id": signed_id},
                    )
                    apply_slot = f"supabase_etl_apply_{pipeline_id}"
                    table_sync_pattern = _table_sync_slot_pattern(pipeline_id)
                    active_count = connection.execute(
                        text(_state_slot_count_sql(active_only=True)),
                        {
                            "apply_slot": apply_slot,
                            "table_sync_pattern": table_sync_pattern,
                        },
                    ).scalar_one()
                    if int(active_count) != 0:
                        raise PostgresConfigurationError(
                            "Feldera connector state reset refused while "
                            "replication slots are active"
                        )
                    connection.execute(
                        text(_state_drop_slots_sql()),
                        {
                            "apply_slot": apply_slot,
                            "table_sync_pattern": table_sync_pattern,
                        },
                    )
                    for relation in (
                        "etl.destination_tables_metadata",
                        "etl.table_schemas",
                        "etl.replication_progress",
                        "etl.replication_state",
                    ):
                        connection.execute(
                            text(_state_relation_sql(relation, delete=True)),
                            {"pipeline_id": signed_id},
                        )
                transaction.commit()
            except PostgresConfigurationError as exc:
                with suppress(BaseException):
                    transaction.rollback()
                _raise_detached_postgres_error(exc)
            except Exception:
                with suppress(BaseException):
                    transaction.rollback()
                _raise_detached_postgres_error(
                    PostgresConfigurationError(
                        "Feldera connector state reset failed and may be partial; "
                        "keep the pipeline stopped and retry the exact reset"
                    )
                )
            except BaseException:
                with suppress(BaseException):
                    transaction.rollback()
                raise
    except PostgresConfigurationError:
        raise
    except Exception:
        _raise_detached_postgres_error(
            PostgresConfigurationError(
                "Feldera connector state reset failed and may be partial; "
                "keep the pipeline stopped and retry the exact reset"
            )
        )

    try:
        reset_verified = postgres_cdc_state_is_reset(connectable, configs)
    except Exception:
        _raise_detached_postgres_error(
            PostgresConfigurationError(
                "Feldera connector state reset could not be verified (details redacted)"
            )
        )
    if not reset_verified:
        raise PostgresConfigurationError("Feldera connector state reset could not be verified")
    return pipeline_ids


def _positional_state_sql(
    sql: str,
    parameters: Mapping[str, object],
    parameter_order: Sequence[str],
) -> tuple[str, tuple[object, ...]]:
    positional_sql = sql
    for index, name in enumerate(parameter_order, start=1):
        positional_sql = positional_sql.replace(f":{name}", f"${index}")
    return positional_sql, tuple(parameters[name] for name in parameter_order)


async def _await_if_needed(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


async def _complete_async_operation(
    operation: Callable[[], Awaitable[Any]],
) -> Any:
    """Finish one cleanup operation before surfacing direct task cancellation."""

    return await complete_async_call(operation)


class _AsyncPostgresShapeError(TypeError):
    """A safe, package-authored diagnostic for unsupported async driver shapes."""


async def _async_state_scalar(
    connection: Any,
    sql: str,
    parameters: Mapping[str, object],
    *,
    parameter_order: Sequence[str],
) -> Any:
    fetchval = getattr(connection, "fetchval", None)
    if callable(fetchval):
        positional_sql, positional_parameters = _positional_state_sql(
            sql,
            parameters,
            parameter_order,
        )
        return await _await_if_needed(fetchval(positional_sql, *positional_parameters))

    execute = getattr(connection, "execute", None)
    if not callable(execute):
        raise _AsyncPostgresShapeError(
            "Expected SQLAlchemy AsyncEngine/AsyncConnection or asyncpg connection"
        )
    try:
        from sqlalchemy import text
    except ImportError as exc:  # pragma: no cover - project dependency
        raise RuntimeError("SQLAlchemy is required for PostgreSQL CDC state checks") from exc
    result = await _await_if_needed(execute(text(sql), dict(parameters)))
    scalar_one = getattr(result, "scalar_one", None)
    if not callable(scalar_one):
        raise _AsyncPostgresShapeError(
            "PostgreSQL CDC state query result does not expose scalar_one()"
        )
    return await _await_if_needed(scalar_one())


async def _async_state_execute(
    connection: Any,
    sql: str,
    parameters: Mapping[str, object],
    *,
    parameter_order: Sequence[str],
) -> None:
    fetchval = getattr(connection, "fetchval", None)
    if callable(fetchval):
        positional_sql, positional_parameters = _positional_state_sql(
            sql,
            parameters,
            parameter_order,
        )
        execute = getattr(connection, "execute", None)
        if not callable(execute):
            raise _AsyncPostgresShapeError(
                "asyncpg-like PostgreSQL connections must expose execute()"
            )
        await _await_if_needed(execute(positional_sql, *positional_parameters))
        return

    execute = getattr(connection, "execute", None)
    if not callable(execute):
        raise _AsyncPostgresShapeError(
            "Expected SQLAlchemy AsyncEngine/AsyncConnection or asyncpg connection"
        )
    try:
        from sqlalchemy import text
    except ImportError as exc:  # pragma: no cover - project dependency
        raise RuntimeError("SQLAlchemy is required for PostgreSQL CDC state reset") from exc
    await _await_if_needed(execute(text(sql), dict(parameters)))


async def _close_async_resource(resource: Any) -> None:
    close = getattr(resource, "close", None)
    if not callable(close) or not _is_native_async_method(close):
        raise _AsyncPostgresShapeError(
            "an owned async PostgreSQL checkout must expose native async close()"
        )
    await close()


def _is_native_async_method(value: Any) -> bool:
    try:
        unwrapped = inspect.unwrap(value)
    except (TypeError, ValueError):
        unwrapped = value
    if inspect.iscoroutinefunction(unwrapped):
        return True
    return any(
        inspect.iscoroutinefunction(base.__dict__.get("__call__")) for base in type(value).__mro__
    )


def _is_known_async_postgres_connection(connectable: Any) -> bool:
    try:
        from sqlalchemy.ext.asyncio import AsyncConnection
    except ImportError:  # pragma: no cover - project dependency
        pass
    else:
        if isinstance(connectable, AsyncConnection):
            return True

    try:
        from psycopg import AsyncConnection as PsycopgAsyncConnection
    except ImportError:  # pragma: no cover - optional PostgreSQL extra
        pass
    else:
        if isinstance(connectable, PsycopgAsyncConnection):
            return True

    try:
        asyncpg = importlib.import_module("asyncpg")
    except ImportError:  # pragma: no cover - optional downstream driver
        return False
    return isinstance(connectable, asyncpg.Connection)


def _is_known_async_postgres_connectable(connectable: Any) -> bool:
    if _is_known_async_postgres_connection(connectable):
        return True
    try:
        from sqlalchemy.ext.asyncio import AsyncEngine
    except ImportError:  # pragma: no cover - project dependency
        return False
    return isinstance(connectable, AsyncEngine)


def _reject_bare_psycopg_async_connection(connection: Any) -> None:
    try:
        from psycopg import AsyncConnection as PsycopgAsyncConnection
    except ImportError:  # pragma: no cover - optional PostgreSQL extra
        return
    if isinstance(connection, PsycopgAsyncConnection):
        raise _AsyncPostgresShapeError(
            "standalone async PostgreSQL helpers support SQLAlchemy "
            "AsyncConnection/AsyncEngine and asyncpg connections; bare "
            "psycopg AsyncConnection is not executed directly"
        )


def _require_async_postgres_connectable_shape(connectable: Any) -> None:
    try:
        from sqlalchemy.engine import Connection, Engine
    except ImportError:  # pragma: no cover - project dependency
        pass
    else:
        if isinstance(connectable, (Engine, Connection)):
            raise _AsyncPostgresShapeError(
                "async PostgreSQL helpers require SQLAlchemy AsyncEngine or "
                "AsyncConnection; a synchronous connectable is not executed on "
                "the event loop"
            )

    if _is_known_async_postgres_connectable(connectable):
        return

    async_methods = 0
    for name in (
        "connect",
        "fetchrow",
        "fetchval",
        "exec_driver_sql",
        "execute",
        "cursor",
    ):
        method = getattr(connectable, name, None)
        if not callable(method):
            continue
        if not _is_native_async_method(method):
            raise _AsyncPostgresShapeError(
                f"async PostgreSQL helper method {name}() must be a native async callable"
            )
        async_methods += 1
    if not async_methods:
        raise _AsyncPostgresShapeError(
            "Expected SQLAlchemy AsyncEngine/AsyncConnection or a native async "
            "PostgreSQL connection"
        )


@asynccontextmanager
async def _async_connectable_context(connectable: Any) -> AsyncIterator[Any]:
    """Borrow a caller connection or cancellation-safely own an engine connection."""

    _require_async_postgres_connectable_shape(connectable)
    if _is_known_async_postgres_connection(connectable):
        yield connectable
        return
    connect = getattr(connectable, "connect", None)
    if not callable(connect):
        yield connectable
        return

    resource = connect()
    context_exit: Any = None

    async def enter_or_resolve(value: Any) -> tuple[Any, Any | None]:
        enter_context = getattr(value, "__aenter__", None)
        exit_context = getattr(value, "__aexit__", None)
        if not callable(enter_context) and not callable(exit_context):
            if inspect.isawaitable(value):
                return await enter_or_resolve(await value)
            return value, None
        if (
            not callable(enter_context)
            or not callable(exit_context)
            or not _is_native_async_method(enter_context)
            or not _is_native_async_method(exit_context)
        ):
            raise _AsyncPostgresShapeError(
                "an async PostgreSQL checkout context must expose native async "
                "__aenter__() and __aexit__()"
            )
        return await enter_context(), exit_context

    connection, context_exit = await enter_or_resolve(resource)
    if context_exit is None:
        close = getattr(connection, "close", None)
        if not callable(close) or not _is_native_async_method(close):
            raise _AsyncPostgresShapeError(
                "an owned async PostgreSQL checkout must expose native async close()"
            )

    body_error: BaseException | None = None
    try:
        _require_async_postgres_connectable_shape(connection)
        yield connection
    except BaseException as exc:
        body_error = exc
        raise
    finally:

        async def close_owned_connection() -> None:
            try:
                if context_exit is not None:
                    exit_args = (
                        (None, None, None)
                        if body_error is None
                        else (
                            type(body_error),
                            body_error,
                            body_error.__traceback__,
                        )
                    )
                    await _await_if_needed(context_exit(*exit_args))
                else:
                    await _close_async_resource(connection)
            except BaseException:
                invalidate = getattr(connection, "invalidate", None)
                if callable(invalidate) and _is_native_async_method(invalidate):
                    with suppress(BaseException):
                        await invalidate()
                raise

        try:
            await _complete_async_operation(close_owned_connection)
        except BaseException:
            if body_error is None:
                raise


@asynccontextmanager
async def _async_read_connectable_context(connectable: Any) -> AsyncIterator[Any]:
    """Restore only an implicit transaction created by this package's reads."""

    async with _async_connectable_context(connectable) as connection:
        in_transaction = getattr(connection, "in_transaction", None)
        rollback = getattr(connection, "rollback", None)
        invalidate = getattr(connection, "invalidate", None)
        if (
            callable(rollback)
            and not _is_known_async_postgres_connection(connection)
            and not _is_native_async_method(rollback)
        ):
            raise _AsyncPostgresShapeError(
                "async PostgreSQL rollback() must be a native async callable"
            )
        transaction_probe = (
            cast(Callable[[], Any], in_transaction) if callable(in_transaction) else None
        )
        rollback_call = cast(Callable[[], Any], rollback) if callable(rollback) else None
        restore_idle = (
            transaction_probe is not None
            and rollback_call is not None
            and not bool(transaction_probe())
        )
        body_error: BaseException | None = None
        try:
            yield connection
        except BaseException as exc:
            body_error = exc
            raise
        finally:
            if (
                restore_idle
                and transaction_probe is not None
                and rollback_call is not None
                and bool(transaction_probe())
            ):
                try:
                    await _complete_async_operation(
                        lambda: _await_if_needed(rollback_call()),
                    )
                except BaseException:
                    if callable(invalidate) and (
                        _is_known_async_postgres_connection(connection)
                        or _is_native_async_method(invalidate)
                    ):
                        with suppress(BaseException):
                            await _complete_async_operation(
                                lambda: _await_if_needed(invalidate()),
                            )
                    if body_error is None:
                        raise


def _new_async_state_transaction(connection: Any) -> Any:
    begin = getattr(connection, "begin", None)
    if callable(begin):
        transaction = begin()
    else:
        transaction_factory = getattr(connection, "transaction", None)
        if not callable(transaction_factory):
            raise _AsyncPostgresShapeError(
                "SQLAlchemy AsyncConnection or asyncpg connection must expose a transaction"
            )
        transaction = transaction_factory()
    # SQLAlchemy's AsyncTransaction is intentionally awaitable because it is a
    # StartableContext, even though AsyncConnection.begin() returns the
    # transaction object synchronously.  Detect the transaction protocol rather
    # than classifying the object by awaitability; a bare coroutine still fails
    # closed here before any destructive state-store statements execute.
    missing_operations = tuple(
        operation
        for operation in ("start", "commit", "rollback")
        if not callable(getattr(transaction, operation, None))
        or not _is_native_async_method(getattr(transaction, operation))
    )
    if missing_operations:
        raise _AsyncPostgresShapeError(
            "PostgreSQL async transaction object is missing required operations: "
            + ", ".join(missing_operations)
        )
    return transaction


async def _start_async_state_transaction(transaction: Any) -> None:
    start = getattr(transaction, "start", None)
    if callable(start):
        await _await_if_needed(start())


async def _finish_async_state_transaction(transaction: Any, operation: str) -> None:
    method = getattr(transaction, operation, None)
    if not callable(method):
        raise _AsyncPostgresShapeError(
            f"PostgreSQL async transaction does not expose {operation}()"
        )
    await _await_if_needed(method())


async def _invalidate_async_state_connection(connection: Any) -> None:
    failure: BaseException | None = None
    invalidate = getattr(connection, "invalidate", None)
    if callable(invalidate) and _is_native_async_method(invalidate):
        try:
            await invalidate()
            return
        except BaseException as exc:
            failure = exc

    terminate = getattr(connection, "terminate", None)
    if callable(terminate):
        try:
            asyncpg = importlib.import_module("asyncpg")
        except ImportError:  # pragma: no cover - optional downstream driver
            is_asyncpg = False
        else:
            is_asyncpg = isinstance(connection, asyncpg.Connection)
        try:
            if is_asyncpg:
                terminate()
                return
            if _is_native_async_method(terminate):
                await terminate()
                return
        except BaseException as exc:
            failure = exc

    # Exceptional ownership rule: a borrowed connection remains caller-owned
    # on success, but after rollback failure or an uncertain commit it is safer
    # to close than return a potentially reusable poisoned session.
    close = getattr(connection, "close", None)
    if callable(close) and _is_native_async_method(close):
        try:
            await close()
            return
        except BaseException as exc:
            failure = exc
    if failure is not None:
        raise failure


def _require_async_state_poison_capability(connection: Any) -> None:
    for method_name in ("invalidate", "terminate", "close"):
        method = getattr(connection, method_name, None)
        if callable(method) and _is_native_async_method(method):
            return
    try:
        asyncpg = importlib.import_module("asyncpg")
    except ImportError:  # pragma: no cover - optional downstream driver
        pass
    else:
        terminate = getattr(connection, "terminate", None)
        if isinstance(connection, asyncpg.Connection) and callable(terminate):
            return
    raise _AsyncPostgresShapeError(
        "connector state reset requires a connection that can be poisoned "
        "through native async invalidate(), terminate(), or close()"
    )


async def _rollback_async_state_transaction(
    transaction: Any,
    connection: Any,
    *,
    invalidate_even_if_rolled_back: bool = False,
) -> None:
    async def rollback_and_maybe_invalidate() -> None:
        invalidate_connection = invalidate_even_if_rolled_back
        try:
            await _finish_async_state_transaction(transaction, "rollback")
        except BaseException:
            invalidate_connection = True
        if invalidate_connection:
            await _invalidate_async_state_connection(connection)

    # A rollback/invalidation failure must not mask the caller's primary
    # database error or cancellation, but cleanup itself remains child-owned.
    with suppress(BaseException):
        await _complete_async_operation(rollback_and_maybe_invalidate)


async def _require_idle_async_state_connection(connection: Any) -> None:
    for probe_name in ("in_transaction", "is_in_transaction"):
        probe = getattr(connection, probe_name, None)
        if not callable(probe):
            continue
        active = await _await_if_needed(probe())
        if bool(active):
            raise PostgresConfigurationError(
                "connector state reset requires an idle async PostgreSQL "
                "connection outside any caller-owned transaction"
            )
        return
    raise _AsyncPostgresShapeError(
        "connector state reset requires an async connection exposing "
        "in_transaction() or is_in_transaction()"
    )


async def _postgres_cdc_state_is_reset_async_impl(
    connectable: Any,
    configs: Sequence[PostgresCDCConfig],
) -> bool:
    """Async verification for SQLAlchemy async and asyncpg connections.

    Connections supplied by the caller are borrowed and remain open. Connections
    acquired from an async engine are always released under a cancellation shield.
    """

    pipeline_ids = _state_store_group(configs)
    _reject_bare_psycopg_async_connection(connectable)
    try:
        async with _async_read_connectable_context(connectable) as connection:
            relation_presence = {
                relation: bool(
                    await _async_state_scalar(
                        connection,
                        _state_relation_presence_sql(),
                        {"relation": relation},
                        parameter_order=("relation",),
                    )
                )
                for relation in _ETL_STATE_RELATIONS
            }
            for pipeline_id in pipeline_ids:
                signed_id = _signed_pipeline_id(pipeline_id)
                slot_parameters = {
                    "apply_slot": f"supabase_etl_apply_{pipeline_id}",
                    "table_sync_pattern": _table_sync_slot_pattern(pipeline_id),
                }
                slot_count = await _async_state_scalar(
                    connection,
                    _state_slot_count_sql(),
                    slot_parameters,
                    parameter_order=("apply_slot", "table_sync_pattern"),
                )
                if int(slot_count) != 0:
                    return False
                for relation, present in relation_presence.items():
                    if not present:
                        continue
                    row_count = await _async_state_scalar(
                        connection,
                        _state_relation_sql(relation, delete=False),
                        {"pipeline_id": signed_id},
                        parameter_order=("pipeline_id",),
                    )
                    if int(row_count) != 0:
                        return False
    except _AsyncPostgresShapeError:
        raise
    except Exception:
        _raise_detached_postgres_error(
            PostgresConfigurationError("Feldera connector state check failed (details redacted)")
        )
    return True


async def postgres_cdc_state_is_reset_async(
    connectable: Any,
    configs: Sequence[PostgresCDCConfig],
    *,
    timeout_s: float = _DEFAULT_ASYNC_POSTGRES_TIMEOUT_S,
) -> bool:
    """Verify exact connector state with a finite native-async deadline."""

    return cast(
        bool,
        await _run_async_postgres_with_deadline(
            lambda: _postgres_cdc_state_is_reset_async_impl(connectable, configs),
            timeout_s=timeout_s,
            operation="PostgreSQL connector state check",
        ),
    )


async def _reset_postgres_cdc_state_async_impl(
    connectable: Any,
    configs: Sequence[PostgresCDCConfig],
    *,
    destructive_acknowledged: Literal[True],
) -> tuple[int, ...]:
    """Asynchronously delete exact Feldera 0.324 state to force full snapshots.

    Replication-slot deletion is not transactional. Cancellation and ordinary
    failures therefore roll back SQL rows under a shield but can leave a partial
    slot reset; keep the matching pipeline stopped and retry this exact operation.
    Caller-owned connections remain open on success. An uncertain commit or
    rollback failure exceptionally invalidates, terminates, or closes the
    connection rather than returning a poisoned session to the caller.
    """

    if destructive_acknowledged is not True:
        raise PostgresConfigurationError(
            "connector state reset requires destructive_acknowledged=True"
        )
    pipeline_ids = _state_store_group(configs)
    _reject_bare_psycopg_async_connection(connectable)
    try:
        async with _async_connectable_context(connectable) as connection:
            await _require_idle_async_state_connection(connection)
            _require_async_state_poison_capability(connection)
            transaction = _new_async_state_transaction(connection)
            commit_started = False
            commit_completed = False
            try:
                await _start_async_state_transaction(transaction)
                missing_relations: list[str] = []
                for relation in _ETL_STATE_RELATIONS:
                    relation_present = await _async_state_scalar(
                        connection,
                        _state_relation_presence_sql(),
                        {"relation": relation},
                        parameter_order=("relation",),
                    )
                    if not bool(relation_present):
                        missing_relations.append(relation)
                if missing_relations:
                    raise PostgresConfigurationError(
                        "Feldera connector state store is incomplete; reset refused"
                    )
                for pipeline_id in pipeline_ids:
                    signed_id = _signed_pipeline_id(pipeline_id)
                    await _async_state_execute(
                        connection,
                        _state_advisory_lock_sql(),
                        {"pipeline_id": signed_id},
                        parameter_order=("pipeline_id",),
                    )
                    slot_parameters = {
                        "apply_slot": f"supabase_etl_apply_{pipeline_id}",
                        "table_sync_pattern": _table_sync_slot_pattern(pipeline_id),
                    }
                    active_count = await _async_state_scalar(
                        connection,
                        _state_slot_count_sql(active_only=True),
                        slot_parameters,
                        parameter_order=("apply_slot", "table_sync_pattern"),
                    )
                    if int(active_count) != 0:
                        raise PostgresConfigurationError(
                            "Feldera connector state reset refused while "
                            "replication slots are active"
                        )
                    await _async_state_execute(
                        connection,
                        _state_drop_slots_sql(),
                        slot_parameters,
                        parameter_order=("apply_slot", "table_sync_pattern"),
                    )
                    for relation in (
                        "etl.destination_tables_metadata",
                        "etl.table_schemas",
                        "etl.replication_progress",
                        "etl.replication_state",
                    ):
                        await _async_state_execute(
                            connection,
                            _state_relation_sql(relation, delete=True),
                            {"pipeline_id": signed_id},
                            parameter_order=("pipeline_id",),
                        )
                commit_started = True

                async def commit_transaction() -> None:
                    nonlocal commit_completed
                    await _finish_async_state_transaction(transaction, "commit")
                    commit_completed = True

                await _complete_async_operation(commit_transaction)
            except PostgresConfigurationError as exc:
                await _rollback_async_state_transaction(
                    transaction,
                    connection,
                    invalidate_even_if_rolled_back=commit_started and not commit_completed,
                )
                _raise_detached_postgres_error(exc)
            except Exception:
                await _rollback_async_state_transaction(
                    transaction,
                    connection,
                    invalidate_even_if_rolled_back=commit_started and not commit_completed,
                )
                _raise_detached_postgres_error(
                    PostgresConfigurationError(
                        "Feldera connector state reset failed and may be partial; "
                        "keep the pipeline stopped and retry the exact reset"
                    )
                )
            except BaseException:
                if not commit_completed:
                    await _rollback_async_state_transaction(
                        transaction,
                        connection,
                        invalidate_even_if_rolled_back=commit_started,
                    )
                raise
    except _AsyncPostgresShapeError:
        raise
    except PostgresConfigurationError:
        raise
    except Exception:
        _raise_detached_postgres_error(
            PostgresConfigurationError(
                "Feldera connector state reset failed and may be partial; "
                "keep the pipeline stopped and retry the exact reset"
            )
        )

    try:
        reset_verified = await _postgres_cdc_state_is_reset_async_impl(connectable, configs)
    except Exception:
        _raise_detached_postgres_error(
            PostgresConfigurationError(
                "Feldera connector state reset could not be verified (details redacted)"
            )
        )
    if not reset_verified:
        raise PostgresConfigurationError("Feldera connector state reset could not be verified")
    return pipeline_ids


async def reset_postgres_cdc_state_async(
    connectable: Any,
    configs: Sequence[PostgresCDCConfig],
    *,
    destructive_acknowledged: Literal[True],
    timeout_s: float = _DEFAULT_ASYNC_POSTGRES_TIMEOUT_S,
) -> tuple[int, ...]:
    """Reset exact connector state with cleanup-first timeout semantics."""

    return cast(
        tuple[int, ...],
        await _run_async_postgres_with_deadline(
            lambda: _reset_postgres_cdc_state_async_impl(
                connectable,
                configs,
                destructive_acknowledged=destructive_acknowledged,
            ),
            timeout_s=timeout_s,
            operation="PostgreSQL connector state reset",
        ),
    )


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
        endpoint_fingerprint=config.endpoint_fingerprint,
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
    observed_identity: PostgresCDCObservedIdentity | None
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


def _control_function_access_query() -> str:
    return """
SELECT
    has_function_privilege(
        current_user,
        'pg_catalog.pg_control_system()',
        'EXECUTE'
    ) AS can_read_control_system,
    has_function_privilege(
        current_user,
        'pg_catalog.pg_control_checkpoint()',
        'EXECUTE'
    ) AS can_read_control_checkpoint
""".strip()


def _validation_query(
    config: PostgresCDCConfig,
    *,
    can_read_control_system: bool,
    can_read_control_checkpoint: bool,
) -> str:
    schema, table = normalize_postgres_relation(config.source_table)
    schema_literal = _quote_postgres_literal(schema)
    table_literal = _quote_postgres_literal(table)
    publication_literal = _quote_postgres_literal(config.publication)
    guard_function_name, guard_trigger_name = _postgres_truncate_guard_names(config)
    guard_function_literal = _quote_postgres_literal(guard_function_name)
    guard_trigger_literal = _quote_postgres_literal(guard_trigger_name)
    guard_function_body_literal = _quote_postgres_literal(_TRUNCATE_GUARD_FUNCTION_BODY)
    expected_user_literal = _quote_postgres_literal(config.expected_user)
    expected_database_literal = _quote_postgres_literal(config.expected_database)
    control_system_access_sql = "TRUE" if can_read_control_system else "FALSE"
    control_checkpoint_access_sql = "TRUE" if can_read_control_checkpoint else "FALSE"
    system_identifier_sql = (
        "(pg_catalog.pg_control_system()).system_identifier"
        if can_read_control_system
        else "NULL::bigint"
    )
    timeline_id_sql = (
        "(pg_catalog.pg_control_checkpoint()).timeline_id"
        if can_read_control_checkpoint
        else "NULL::integer"
    )
    return f"""
WITH source_relation AS (
    SELECT
        c.oid,
        c.relowner,
        c.relkind,
        c.relfilenode,
        c.reltablespace,
        c.relpersistence::text AS relpersistence,
        c.relreplident::text AS relreplident,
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
        p.oid,
        p.puballtables,
        p.pubinsert,
        p.pubupdate,
        p.pubdelete,
        p.pubtruncate
    FROM pg_catalog.pg_publication p
    WHERE p.pubname = {publication_literal}
),
publication_relation AS (
    SELECT
        pr.oid AS membership_oid,
        (pg_catalog.to_jsonb(pr) ->> 'prqual') IS NOT NULL AS has_row_filter,
        (pg_catalog.to_jsonb(pr) ->> 'prattrs') IS NOT NULL AS has_column_list
    FROM pg_catalog.pg_publication_rel pr
    JOIN pg_catalog.pg_publication p ON p.oid = pr.prpubid
    JOIN source_relation s ON s.oid = pr.prrelid
    WHERE p.pubname = {publication_literal}
),
truncate_guard_function AS (
    SELECT
        guard_proc.oid,
        guard_proc.pronamespace,
        guard_proc.proowner,
        namespace.nspname AS namespace_name,
        guard_proc.proname,
        pg_catalog.pg_get_function_identity_arguments(guard_proc.oid)
            AS identity_arguments,
        pg_catalog.pg_get_function_result(guard_proc.oid) AS result_type,
        language.lanname AS language_name,
        guard_proc.prosecdef,
        guard_proc.proconfig,
        guard_proc.prosrc,
        pg_catalog.pg_get_functiondef(guard_proc.oid) AS function_definition,
        (
            guard_proc.pronargs = 0
            AND guard_proc.proowner = (SELECT relowner FROM source_relation)
            AND guard_proc.pronargdefaults = 0
            AND guard_proc.provariadic = 0
            AND guard_proc.procost = 100
            AND guard_proc.prorows = 0
            AND guard_proc.proargtypes::text = ''
            AND guard_proc.proallargtypes IS NULL
            AND guard_proc.proargmodes IS NULL
            AND guard_proc.proargnames IS NULL
            AND guard_proc.proargdefaults IS NULL
            AND guard_proc.probin IS NULL
            AND NOT guard_proc.proretset
            AND NOT guard_proc.prosecdef
            AND NOT guard_proc.proleakproof
            AND NOT guard_proc.proisstrict
            AND guard_proc.provolatile = 'v'
            AND guard_proc.proparallel = 'u'
            AND guard_proc.prorettype = 'pg_catalog.trigger'::pg_catalog.regtype
            AND language.lanname = 'plpgsql'
            AND guard_proc.proconfig = ARRAY['search_path=pg_catalog']::text[]
            AND guard_proc.prosrc = {guard_function_body_literal}
        ) AS exact_shape,
        (
            SELECT count(*)::integer
            FROM pg_catalog.pg_trigger dependent_trigger
            WHERE dependent_trigger.tgfoid = guard_proc.oid
        ) AS dependent_trigger_count,
        (
            SELECT count(*)::integer
            FROM pg_catalog.pg_proc same_name
            WHERE same_name.pronamespace = guard_proc.pronamespace
              AND same_name.proname = guard_proc.proname
        ) AS same_name_count,
        (
            SELECT count(*)::integer
            FROM pg_catalog.pg_depend extension_dependency
            WHERE extension_dependency.classid =
                    'pg_catalog.pg_proc'::pg_catalog.regclass
              AND extension_dependency.objid = guard_proc.oid
              AND extension_dependency.refclassid =
                    'pg_catalog.pg_extension'::pg_catalog.regclass
              AND extension_dependency.deptype = 'e'
        ) AS extension_dependency_count
    FROM pg_catalog.pg_proc guard_proc
    JOIN pg_catalog.pg_namespace namespace
      ON namespace.oid = guard_proc.pronamespace
    JOIN pg_catalog.pg_language language
      ON language.oid = guard_proc.prolang
    WHERE namespace.nspname = {schema_literal}
      AND guard_proc.proname = {guard_function_literal}
      AND pg_catalog.pg_get_function_identity_arguments(guard_proc.oid) = ''
),
truncate_guard_trigger AS (
    SELECT
        guard_trigger.oid,
        guard_trigger.tgrelid,
        guard_trigger.tgname,
        guard_trigger.tgfoid,
        guard_trigger.tgtype,
        guard_trigger.tgenabled::text AS tgenabled,
        guard_trigger.tgisinternal,
        guard_trigger.tgnargs,
        pg_catalog.pg_get_expr(guard_trigger.tgqual, guard_trigger.tgrelid) AS qualifier,
        pg_catalog.pg_get_triggerdef(guard_trigger.oid, FALSE) AS trigger_definition,
        (
            guard_trigger.tgrelid = source.oid
            AND guard_trigger.tgfoid = guard_proc.oid
            AND guard_trigger.tgtype = 34
            AND guard_trigger.tgenabled = 'A'
            AND NOT guard_trigger.tgisinternal
            AND guard_trigger.tgnargs = 0
            AND guard_trigger.tgattr::text = ''
            AND guard_trigger.tgqual IS NULL
            AND guard_trigger.tgargs = ''::bytea
            AND guard_trigger.tgconstraint = 0
            AND guard_trigger.tgconstrrelid = 0
            AND guard_trigger.tgconstrindid = 0
            AND NOT guard_trigger.tgdeferrable
            AND NOT guard_trigger.tginitdeferred
            AND guard_trigger.tgoldtable IS NULL
            AND guard_trigger.tgnewtable IS NULL
        ) AS exact_shape,
        (
            SELECT count(*)::integer
            FROM pg_catalog.pg_depend function_dependency
            WHERE function_dependency.classid =
                    'pg_catalog.pg_trigger'::pg_catalog.regclass
              AND function_dependency.objid = guard_trigger.oid
              AND function_dependency.refclassid =
                    'pg_catalog.pg_proc'::pg_catalog.regclass
        ) AS function_dependency_count
    FROM pg_catalog.pg_trigger guard_trigger
    JOIN source_relation source ON source.oid = guard_trigger.tgrelid
    LEFT JOIN truncate_guard_function guard_proc ON TRUE
    WHERE guard_trigger.tgname = {guard_trigger_literal}
)
SELECT
    current_user = {expected_user_literal} AS session_user_matches,
    current_database() = {expected_database_literal} AS session_database_matches,
    {control_system_access_sql} AS can_read_control_system,
    {control_checkpoint_access_sql} AS can_read_control_checkpoint,
    {system_identifier_sql} AS system_identifier,
    {timeline_id_sql} AS timeline_id,
    (
        SELECT d.oid
        FROM pg_catalog.pg_database d
        WHERE d.datname = current_database()
    ) AS database_oid,
    (SELECT oid FROM source_relation) AS source_table_oid,
    (SELECT relfilenode FROM source_relation) AS source_relfilenode,
    (SELECT reltablespace FROM source_relation) AS source_reltablespace,
    (SELECT relpersistence FROM source_relation) AS source_relpersistence,
    (SELECT oid FROM publication_info) AS publication_oid,
    (SELECT membership_oid FROM publication_relation) AS publication_membership_oid,
    (SELECT relowner FROM source_relation) AS truncate_guard_source_owner_oid,
    (SELECT oid FROM truncate_guard_trigger) AS truncate_guard_trigger_oid,
    (SELECT tgrelid FROM truncate_guard_trigger) AS truncate_guard_trigger_relid,
    (SELECT tgname FROM truncate_guard_trigger) AS truncate_guard_trigger_name,
    (SELECT tgfoid FROM truncate_guard_trigger) AS truncate_guard_trigger_function_oid,
    (SELECT tgtype FROM truncate_guard_trigger) AS truncate_guard_trigger_type,
    (SELECT tgenabled FROM truncate_guard_trigger) AS truncate_guard_trigger_enabled,
    (SELECT tgisinternal FROM truncate_guard_trigger)
        AS truncate_guard_trigger_is_internal,
    (SELECT tgnargs FROM truncate_guard_trigger)
        AS truncate_guard_trigger_argument_count,
    (SELECT qualifier FROM truncate_guard_trigger) AS truncate_guard_trigger_qualifier,
    (SELECT trigger_definition FROM truncate_guard_trigger)
        AS truncate_guard_trigger_definition,
    (SELECT exact_shape FROM truncate_guard_trigger)
        AS truncate_guard_trigger_exact_shape,
    (SELECT function_dependency_count FROM truncate_guard_trigger)
        AS truncate_guard_trigger_function_dependency_count,
    (SELECT oid FROM truncate_guard_function) AS truncate_guard_function_oid,
    (SELECT pronamespace FROM truncate_guard_function)
        AS truncate_guard_function_namespace_oid,
    (SELECT proowner FROM truncate_guard_function) AS truncate_guard_function_owner_oid,
    (SELECT namespace_name FROM truncate_guard_function)
        AS truncate_guard_function_namespace,
    (SELECT proname FROM truncate_guard_function) AS truncate_guard_function_name,
    (SELECT identity_arguments FROM truncate_guard_function)
        AS truncate_guard_function_identity_arguments,
    (SELECT result_type FROM truncate_guard_function)
        AS truncate_guard_function_result_type,
    (SELECT language_name FROM truncate_guard_function)
        AS truncate_guard_function_language,
    (SELECT prosecdef FROM truncate_guard_function)
        AS truncate_guard_function_security_definer,
    (SELECT proconfig FROM truncate_guard_function) AS truncate_guard_function_config,
    (SELECT prosrc FROM truncate_guard_function) AS truncate_guard_function_body,
    (SELECT function_definition FROM truncate_guard_function)
        AS truncate_guard_function_definition,
    (SELECT exact_shape FROM truncate_guard_function)
        AS truncate_guard_function_exact_shape,
    (SELECT dependent_trigger_count FROM truncate_guard_function)
        AS truncate_guard_function_dependent_trigger_count,
    (SELECT same_name_count FROM truncate_guard_function)
        AS truncate_guard_function_same_name_count,
    (SELECT extension_dependency_count FROM truncate_guard_function)
        AS truncate_guard_function_extension_dependency_count,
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
    (
        SELECT count(*)::integer
        FROM pg_catalog.pg_depend dependency
        JOIN publication_info p ON p.oid = dependency.refobjid
        WHERE dependency.classid = COALESCE(
                pg_catalog.to_regclass('pg_catalog.pg_publication_namespace')::oid,
                0::oid
            )
          AND dependency.refclassid =
                'pg_catalog.pg_publication'::pg_catalog.regclass
          AND dependency.deptype = 'a'
    ) AS publication_schema_count,
    COALESCE((SELECT pubinsert FROM publication_info), FALSE) AS publishes_insert,
    COALESCE((SELECT pubupdate FROM publication_info), FALSE) AS publishes_update,
    COALESCE((SELECT pubdelete FROM publication_info), FALSE) AS publishes_delete,
    COALESCE((SELECT pubtruncate FROM publication_info), FALSE) AS publishes_truncate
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

    _raise_detached_postgres_error(error)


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
    if inspect.isawaitable(cursor_context):
        cursor_context = await cursor_context
    enter_context = getattr(cursor_context, "__aenter__", None)
    exit_context = getattr(cursor_context, "__aexit__", None)
    if (
        not callable(enter_context)
        or not callable(exit_context)
        or not _is_native_async_method(enter_context)
        or not _is_native_async_method(exit_context)
    ):
        raise _AsyncPostgresShapeError(
            "async PostgreSQL cursor contexts must expose native async __aenter__() and __aexit__()"
        )
    async with cursor_context as cursor:
        execute = getattr(cursor, "execute", None)
        fetchone = getattr(cursor, "fetchone", None)
        if not callable(execute) or not _is_native_async_method(execute):
            raise _AsyncPostgresShapeError(
                "async PostgreSQL cursor execute() must be a native async callable"
            )
        if not callable(fetchone) or not _is_native_async_method(fetchone):
            raise _AsyncPostgresShapeError(
                "async PostgreSQL cursor fetchone() must be a native async callable"
            )
        await execute(sql)
        row = await fetchone()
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


def _positive_int(
    row: Mapping[str, Any],
    key: str,
    *,
    upper_bound: int,
) -> int | None:
    value = row.get(key)
    if value is None or isinstance(value, bool):
        return None
    try:
        normalized = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not 0 < normalized < upper_bound:
        return None
    return normalized


def _nonnegative_int(
    row: Mapping[str, Any],
    key: str,
    *,
    upper_bound: int,
) -> int | None:
    value = row.get(key)
    if value is None or isinstance(value, bool):
        return None
    try:
        normalized = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not 0 <= normalized < upper_bound:
        return None
    return normalized


def _strict_bool(row: Mapping[str, Any], key: str) -> bool | None:
    value = row.get(key)
    return value if isinstance(value, bool) else None


def _strict_text(row: Mapping[str, Any], key: str, *, allow_empty: bool = False) -> str | None:
    value = row.get(key)
    if not isinstance(value, str) or (not allow_empty and not value):
        return None
    return value


def _strict_text_tuple(row: Mapping[str, Any], key: str) -> tuple[str, ...] | None:
    value = row.get(key)
    if not isinstance(value, (list, tuple)) or not all(isinstance(item, str) for item in value):
        return None
    return tuple(value)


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
    system_identifier = _positive_int(
        row,
        "system_identifier",
        upper_bound=1 << 64,
    )
    timeline_id = _positive_int(row, "timeline_id", upper_bound=1 << 32)
    database_oid = _positive_int(row, "database_oid", upper_bound=1 << 32)
    table_oid = _positive_int(row, "source_table_oid", upper_bound=1 << 32)
    table_relfilenode = _positive_int(row, "source_relfilenode", upper_bound=1 << 32)
    table_reltablespace = _nonnegative_int(
        row,
        "source_reltablespace",
        upper_bound=1 << 32,
    )
    raw_table_relpersistence = row.get("source_relpersistence")
    table_relpersistence = (
        raw_table_relpersistence
        if isinstance(raw_table_relpersistence, str) and raw_table_relpersistence in {"p", "u", "t"}
        else None
    )
    publication_oid = _positive_int(row, "publication_oid", upper_bound=1 << 32)
    publication_membership_oid = _positive_int(
        row,
        "publication_membership_oid",
        upper_bound=1 << 32,
    )
    publication_publishes_truncate = _strict_bool(row, "publishes_truncate")
    truncate_guard_source_owner_oid = _positive_int(
        row, "truncate_guard_source_owner_oid", upper_bound=1 << 32
    )
    guard_function_name, guard_trigger_name = _postgres_truncate_guard_names(config)
    guard_schema, _ = normalize_postgres_relation(config.source_table)
    truncate_guard_trigger_oid = _positive_int(
        row, "truncate_guard_trigger_oid", upper_bound=1 << 32
    )
    truncate_guard_trigger_relid = _positive_int(
        row, "truncate_guard_trigger_relid", upper_bound=1 << 32
    )
    truncate_guard_trigger_name = _strict_text(row, "truncate_guard_trigger_name")
    truncate_guard_trigger_function_oid = _positive_int(
        row, "truncate_guard_trigger_function_oid", upper_bound=1 << 32
    )
    truncate_guard_trigger_type = _nonnegative_int(
        row, "truncate_guard_trigger_type", upper_bound=1 << 16
    )
    truncate_guard_trigger_enabled = _strict_text(row, "truncate_guard_trigger_enabled")
    truncate_guard_trigger_is_internal = _strict_bool(row, "truncate_guard_trigger_is_internal")
    truncate_guard_trigger_argument_count = _nonnegative_int(
        row, "truncate_guard_trigger_argument_count", upper_bound=1 << 16
    )
    raw_trigger_qualifier = row.get("truncate_guard_trigger_qualifier")
    truncate_guard_trigger_qualifier_observable = raw_trigger_qualifier is None or isinstance(
        raw_trigger_qualifier, str
    )
    truncate_guard_trigger_qualifier = (
        raw_trigger_qualifier if isinstance(raw_trigger_qualifier, str) else None
    )
    truncate_guard_trigger_definition = _strict_text(row, "truncate_guard_trigger_definition")
    truncate_guard_trigger_exact_shape = _strict_bool(row, "truncate_guard_trigger_exact_shape")
    truncate_guard_trigger_function_dependency_count = _nonnegative_int(
        row,
        "truncate_guard_trigger_function_dependency_count",
        upper_bound=1 << 31,
    )
    truncate_guard_function_oid = _positive_int(
        row, "truncate_guard_function_oid", upper_bound=1 << 32
    )
    truncate_guard_function_namespace_oid = _positive_int(
        row, "truncate_guard_function_namespace_oid", upper_bound=1 << 32
    )
    truncate_guard_function_owner_oid = _positive_int(
        row, "truncate_guard_function_owner_oid", upper_bound=1 << 32
    )
    truncate_guard_function_namespace = _strict_text(row, "truncate_guard_function_namespace")
    truncate_guard_function_name = _strict_text(row, "truncate_guard_function_name")
    truncate_guard_function_identity_arguments = _strict_text(
        row,
        "truncate_guard_function_identity_arguments",
        allow_empty=True,
    )
    truncate_guard_function_result_type = _strict_text(row, "truncate_guard_function_result_type")
    truncate_guard_function_language = _strict_text(row, "truncate_guard_function_language")
    truncate_guard_function_security_definer = _strict_bool(
        row, "truncate_guard_function_security_definer"
    )
    truncate_guard_function_config = _strict_text_tuple(row, "truncate_guard_function_config")
    truncate_guard_function_body = _strict_text(
        row, "truncate_guard_function_body", allow_empty=True
    )
    truncate_guard_function_definition = _strict_text(row, "truncate_guard_function_definition")
    truncate_guard_function_exact_shape = _strict_bool(row, "truncate_guard_function_exact_shape")
    truncate_guard_function_dependent_trigger_count = _nonnegative_int(
        row,
        "truncate_guard_function_dependent_trigger_count",
        upper_bound=1 << 31,
    )
    truncate_guard_function_same_name_count = _nonnegative_int(
        row, "truncate_guard_function_same_name_count", upper_bound=1 << 31
    )
    truncate_guard_function_extension_dependency_count = _nonnegative_int(
        row,
        "truncate_guard_function_extension_dependency_count",
        upper_bound=1 << 31,
    )
    truncate_guard_evidence_observable = (
        truncate_guard_trigger_oid is not None
        and truncate_guard_trigger_relid is not None
        and truncate_guard_trigger_name is not None
        and truncate_guard_trigger_function_oid is not None
        and truncate_guard_trigger_type is not None
        and truncate_guard_trigger_enabled is not None
        and truncate_guard_trigger_is_internal is not None
        and truncate_guard_trigger_argument_count is not None
        and truncate_guard_trigger_qualifier_observable
        and truncate_guard_trigger_definition is not None
        and truncate_guard_trigger_exact_shape is not None
        and truncate_guard_trigger_function_dependency_count is not None
        and truncate_guard_source_owner_oid is not None
        and truncate_guard_function_oid is not None
        and truncate_guard_function_namespace_oid is not None
        and truncate_guard_function_owner_oid is not None
        and truncate_guard_function_namespace is not None
        and truncate_guard_function_name is not None
        and truncate_guard_function_identity_arguments is not None
        and truncate_guard_function_result_type is not None
        and truncate_guard_function_language is not None
        and truncate_guard_function_security_definer is not None
        and truncate_guard_function_config is not None
        and truncate_guard_function_body is not None
        and truncate_guard_function_definition is not None
        and truncate_guard_function_exact_shape is not None
        and truncate_guard_function_dependent_trigger_count is not None
        and truncate_guard_function_same_name_count is not None
        and truncate_guard_function_extension_dependency_count is not None
    )
    truncate_guard_fingerprint = (
        hashlib.sha256(
            json.dumps(
                {
                    "trigger_oid": truncate_guard_trigger_oid,
                    "trigger_relid": truncate_guard_trigger_relid,
                    "trigger_name": truncate_guard_trigger_name,
                    "trigger_function_oid": truncate_guard_trigger_function_oid,
                    "trigger_type": truncate_guard_trigger_type,
                    "trigger_enabled": truncate_guard_trigger_enabled,
                    "trigger_is_internal": truncate_guard_trigger_is_internal,
                    "trigger_argument_count": truncate_guard_trigger_argument_count,
                    "trigger_qualifier": truncate_guard_trigger_qualifier,
                    "trigger_definition": truncate_guard_trigger_definition,
                    "trigger_exact_shape": truncate_guard_trigger_exact_shape,
                    "trigger_function_dependency_count": (
                        truncate_guard_trigger_function_dependency_count
                    ),
                    "function_oid": truncate_guard_function_oid,
                    "source_owner_oid": truncate_guard_source_owner_oid,
                    "function_namespace_oid": truncate_guard_function_namespace_oid,
                    "function_owner_oid": truncate_guard_function_owner_oid,
                    "function_namespace": truncate_guard_function_namespace,
                    "function_name": truncate_guard_function_name,
                    "function_identity_arguments": (truncate_guard_function_identity_arguments),
                    "function_result_type": truncate_guard_function_result_type,
                    "function_language": truncate_guard_function_language,
                    "function_security_definer": (truncate_guard_function_security_definer),
                    "function_config": truncate_guard_function_config,
                    "function_body": truncate_guard_function_body,
                    "function_definition": truncate_guard_function_definition,
                    "function_exact_shape": truncate_guard_function_exact_shape,
                    "function_dependent_trigger_count": (
                        truncate_guard_function_dependent_trigger_count
                    ),
                    "function_same_name_count": truncate_guard_function_same_name_count,
                    "function_extension_dependency_count": (
                        truncate_guard_function_extension_dependency_count
                    ),
                },
                allow_nan=False,
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            ).encode("utf-8")
        ).hexdigest()
        if truncate_guard_evidence_observable
        else None
    )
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
        "control_system_identity",
        _bool(row, "can_read_control_system") and system_identifier is not None,
        "PostgreSQL cluster system identifier is observable",
        hint=(
            "Grant EXECUTE ON FUNCTION pg_catalog.pg_control_system() to the "
            "dedicated Feldera login role."
        ),
    )
    add(
        "control_checkpoint_identity",
        _bool(row, "can_read_control_checkpoint") and timeline_id is not None,
        "PostgreSQL WAL timeline identifier is observable",
        hint=(
            "Grant EXECUTE ON FUNCTION pg_catalog.pg_control_checkpoint() to the "
            "dedicated Feldera login role."
        ),
    )
    add(
        "database_oid_identity",
        database_oid is not None,
        "Current PostgreSQL database OID is observable",
        hint="Ensure the connector database exists and is visible to the login role.",
    )
    add(
        "source_table_oid_identity",
        table_oid is not None,
        "CDC source table OID is observable",
        hint="Create the source table or correct source_table.",
    )
    add(
        "source_relfilenode_identity",
        table_relfilenode is not None,
        "CDC source storage-file identity is observable",
        hint=(
            "Use a stored ordinary table and resnapshot after any operation that "
            "rewrites its physical storage."
        ),
    )
    add(
        "source_reltablespace_identity",
        table_reltablespace is not None,
        "CDC source tablespace identity is observable",
        hint="Ensure the source table catalog row exposes a valid tablespace OID.",
    )
    add(
        "source_persistence_identity",
        table_relpersistence == "p",
        "CDC source is a permanent table with an observable persistence identity",
        hint="Use a permanent PostgreSQL table; temporary and unlogged tables are unsafe.",
    )
    add(
        "publication_oid_identity",
        publication_oid is not None,
        "Configured publication OID is observable",
        hint="Review and run SQL from generate_postgres_setup().",
    )
    add(
        "publication_membership_identity",
        publication_membership_oid is not None,
        "Exact publication-to-table membership identity is observable",
        hint="Add this exact source table directly to its dedicated publication.",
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
        and int(row.get("publication_table_count", 0)) == 1
        and int(row.get("publication_schema_count", 0)) == 0,
        "Configured publication is dedicated to exactly this source table",
        hint=(
            "Use one explicit FOR TABLE publication per source table. Shared, "
            "all-table, and FOR TABLES IN SCHEMA publications can dynamically "
            "expand WAL work and data exposure beyond the declared source."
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
    add(
        "publication_truncate_disabled",
        publication_publishes_truncate is False,
        "Publication does not emit TRUNCATE operations ignored by the pinned adapter",
        hint=(
            "Set the publication publish option to insert, update, delete and apply "
            "PgViewKit's table-level TRUNCATE guard."
        ),
    )
    truncate_guard_exact = (
        truncate_guard_trigger_oid is not None
        and truncate_guard_trigger_relid == table_oid
        and truncate_guard_trigger_name == guard_trigger_name
        and truncate_guard_trigger_function_oid is not None
        and truncate_guard_trigger_function_oid == truncate_guard_function_oid
        and truncate_guard_trigger_type == 34
        and truncate_guard_trigger_enabled == "A"
        and truncate_guard_trigger_is_internal is False
        and truncate_guard_trigger_argument_count == 0
        and truncate_guard_trigger_qualifier_observable
        and truncate_guard_trigger_qualifier is None
        and truncate_guard_trigger_definition is not None
        and truncate_guard_trigger_exact_shape is True
        and truncate_guard_trigger_function_dependency_count == 1
        and truncate_guard_function_oid is not None
        and truncate_guard_source_owner_oid is not None
        and truncate_guard_function_namespace_oid is not None
        and truncate_guard_function_owner_oid == truncate_guard_source_owner_oid
        and truncate_guard_function_namespace == guard_schema
        and truncate_guard_function_name == guard_function_name
        and truncate_guard_function_identity_arguments == ""
        and truncate_guard_function_result_type == "trigger"
        and truncate_guard_function_language == "plpgsql"
        and truncate_guard_function_security_definer is False
        and truncate_guard_function_config == _TRUNCATE_GUARD_FUNCTION_CONFIG
        and truncate_guard_function_body == _TRUNCATE_GUARD_FUNCTION_BODY
        and truncate_guard_function_definition is not None
        and truncate_guard_function_exact_shape is True
        and truncate_guard_function_dependent_trigger_count == 1
        and truncate_guard_function_same_name_count == 1
        and truncate_guard_function_extension_dependency_count == 0
    )
    add(
        "truncate_guard_exact",
        truncate_guard_exact,
        "Source table has the exact PgViewKit ENABLE ALWAYS no-TRUNCATE guard",
        hint=(
            "Review and execute generate_postgres_truncate_guard() again. Remove any "
            "same-name overload or extra trigger dependency before admission."
        ),
    )
    observed_identity = (
        PostgresCDCObservedIdentity(
            system_identifier=system_identifier,
            timeline_id=timeline_id,
            database_oid=database_oid,
            table_oid=table_oid,
            table_relfilenode=table_relfilenode,
            table_reltablespace=table_reltablespace,
            table_relpersistence=table_relpersistence,
            publication_oid=publication_oid,
            publication_membership_oid=publication_membership_oid,
            publication_publishes_truncate=publication_publishes_truncate,
            truncate_guard_trigger_oid=truncate_guard_trigger_oid,
            truncate_guard_function_oid=truncate_guard_function_oid,
            truncate_guard_fingerprint=truncate_guard_fingerprint,
        )
        if (
            system_identifier is not None
            and timeline_id is not None
            and database_oid is not None
            and table_oid is not None
            and table_relfilenode is not None
            and table_reltablespace is not None
            and table_relpersistence is not None
            and publication_oid is not None
            and publication_membership_oid is not None
            and publication_publishes_truncate is not None
            and truncate_guard_trigger_oid is not None
            and truncate_guard_function_oid is not None
            and truncate_guard_fingerprint is not None
        )
        else None
    )
    return ReplicationValidationReport(
        source_table=config.normalized_source_table,
        publication=config.publication,
        server_version_num=server_version_num,
        wal_level=wal_level,
        observed_identity=observed_identity,
        checks=tuple(checks),
    )


def validate_logical_replication(
    connection: Any,
    config: PostgresCDCConfig,
    *,
    raise_on_error: bool = False,
) -> ReplicationValidationReport:
    """Run read-only catalog queries validating CDC preconditions.

    ``connection`` may be a SQLAlchemy sync Engine/Connection or a PostgreSQL
    DB-API connection.  No DDL, grants, slot creation, or session mutation is
    performed.  A privilege probe keeps inaccessible control functions out of
    the physical-identity query; privilege changes between the two queries
    still fail closed.
    """

    try:
        access = _execute_readonly(connection, _control_function_access_query())
        row = _execute_readonly(
            connection,
            _validation_query(
                config,
                can_read_control_system=_bool(access, "can_read_control_system"),
                can_read_control_checkpoint=_bool(
                    access,
                    "can_read_control_checkpoint",
                ),
            ),
        )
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


async def _validate_logical_replication_async_impl(
    connection: Any,
    config: PostgresCDCConfig,
    *,
    raise_on_error: bool = False,
) -> ReplicationValidationReport:
    """Async counterpart for SQLAlchemy async and asyncpg connections."""

    _reject_bare_psycopg_async_connection(connection)
    try:
        # Physical identity and privilege evidence must come from one session.
        # In particular, an AsyncEngine contributes exactly one temporary
        # checkout rather than a different connection for each query.
        async with _async_read_connectable_context(connection) as session:
            access = await _execute_readonly_async(
                session,
                _control_function_access_query(),
            )
            row = await _execute_readonly_async(
                session,
                _validation_query(
                    config,
                    can_read_control_system=_bool(access, "can_read_control_system"),
                    can_read_control_checkpoint=_bool(
                        access,
                        "can_read_control_checkpoint",
                    ),
                ),
            )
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


async def validate_logical_replication_async(
    connection: Any,
    config: PostgresCDCConfig,
    *,
    raise_on_error: bool = False,
    timeout_s: float = _DEFAULT_ASYNC_POSTGRES_TIMEOUT_S,
) -> ReplicationValidationReport:
    """Validate logical replication with a finite native-async deadline."""

    return cast(
        ReplicationValidationReport,
        await _run_async_postgres_with_deadline(
            lambda: _validate_logical_replication_async_impl(
                connection,
                config,
                raise_on_error=raise_on_error,
            ),
            timeout_s=timeout_s,
            operation="PostgreSQL logical replication validation",
        ),
    )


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
        f"CREATE PUBLICATION {publication_identifier} FOR TABLE {qualified_table} "
        "WITH (publish = 'insert, update, delete')"
    )
    add_sql_literal = _quote_postgres_literal(
        f"ALTER PUBLICATION {publication_identifier} ADD TABLE {qualified_table}"
    )
    set_publish_sql_literal = _quote_postgres_literal(
        f"ALTER PUBLICATION {publication_identifier} SET (publish = 'insert, update, delete')"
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

    IF EXISTS (
        SELECT 1
        FROM pg_catalog.pg_publication p
        WHERE p.pubname = {publication_literal}
          AND p.puballtables
    ) OR EXISTS (
        SELECT 1
        FROM pg_catalog.pg_publication_tables pt
        WHERE pt.pubname = {publication_literal}
          AND (
              pt.schemaname <> {schema_literal}
              OR pt.tablename <> {table_literal}
          )
    ) OR EXISTS (
        SELECT 1
        FROM pg_catalog.pg_depend dependency
        JOIN pg_catalog.pg_publication p ON p.oid = dependency.refobjid
        WHERE p.pubname = {publication_literal}
          AND dependency.classid = COALESCE(
              pg_catalog.to_regclass('pg_catalog.pg_publication_namespace')::oid,
              0::oid
          )
          AND dependency.refclassid =
              'pg_catalog.pg_publication'::pg_catalog.regclass
          AND dependency.deptype = 'a'
    ) THEN
        RAISE EXCEPTION
            'pgviewkit requires one dedicated publication per CDC source table'
            USING ERRCODE = 'object_not_in_prerequisite_state';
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

    EXECUTE {set_publish_sql_literal};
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
    the database-side enforcement mechanism.  The trigger is enabled in
    ``ALWAYS`` mode so replication-role sessions cannot silently bypass it.
    """

    schema, table = normalize_postgres_relation(config.source_table)
    qualified_table = f"{quote_postgres_identifier(schema)}.{quote_postgres_identifier(table)}"
    function_name, trigger_name = _postgres_truncate_guard_names(config)
    qualified_function = (
        f"{quote_postgres_identifier(schema)}.{quote_postgres_identifier(function_name)}"
    )
    trigger_identifier = quote_postgres_identifier(trigger_name)
    replace_function = f"""CREATE OR REPLACE FUNCTION {qualified_function}()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $pgviewkit_function${_TRUNCATE_GUARD_FUNCTION_BODY}$pgviewkit_function$"""
    replace_function_literal = _quote_postgres_literal(replace_function)
    create_trigger = (
        f"CREATE TRIGGER {trigger_identifier} BEFORE TRUNCATE ON {qualified_table} "
        f"FOR EACH STATEMENT EXECUTE FUNCTION {qualified_function}()"
    )
    create_trigger_literal = _quote_postgres_literal(create_trigger)
    enable_trigger_literal = _quote_postgres_literal(
        f"ALTER TABLE ONLY {qualified_table} ENABLE ALWAYS TRIGGER {trigger_identifier}"
    )
    trigger_literal = _quote_postgres_literal(trigger_name)
    relation_literal = _quote_postgres_literal(qualified_table)
    function_regprocedure_literal = _quote_postgres_literal(f"{qualified_function}()")
    body = f"""DECLARE
    expected_function_oid oid;
    expected_function_owner_oid oid;
    source_owner_oid oid;
    existing_trigger_found boolean := FALSE;
    existing_tgisinternal boolean;
    existing_tgfoid oid;
    existing_tgtype smallint;
    existing_tgnargs smallint;
    existing_tgqual_is_null boolean;
    existing_tgenabled "char";
BEGIN
    SELECT
        t.tgisinternal,
        t.tgfoid,
        t.tgtype,
        t.tgnargs,
        t.tgqual IS NULL,
        t.tgenabled
    INTO
        existing_tgisinternal,
        existing_tgfoid,
        existing_tgtype,
        existing_tgnargs,
        existing_tgqual_is_null,
        existing_tgenabled
    FROM pg_catalog.pg_trigger t
    WHERE t.tgrelid = {relation_literal}::regclass
      AND t.tgname = {trigger_literal};

    existing_trigger_found := FOUND;
    SELECT source_relation.relowner
    INTO source_owner_oid
    FROM pg_catalog.pg_class source_relation
    WHERE source_relation.oid = {relation_literal}::regclass;

    expected_function_oid := pg_catalog.to_regprocedure(
        {function_regprocedure_literal}
    )::oid;

    IF expected_function_oid IS NOT NULL THEN
        SELECT guard_function.proowner
        INTO expected_function_owner_oid
        FROM pg_catalog.pg_proc guard_function
        WHERE guard_function.oid = expected_function_oid;

        IF expected_function_owner_oid <> source_owner_oid THEN
            RAISE EXCEPTION
                'existing pgviewkit truncate function owner does not match source table owner'
                USING ERRCODE = 'object_not_in_prerequisite_state';
        END IF;
    ELSIF source_owner_oid <> (
        SELECT source_role.oid
        FROM pg_catalog.pg_roles source_role
        WHERE source_role.rolname = current_user
    ) THEN
        RAISE EXCEPTION
            'pgviewkit truncate function must be created by the source table owner'
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;

    IF expected_function_oid IS NOT NULL AND EXISTS (
        SELECT 1
        FROM pg_catalog.pg_trigger dependent_trigger
        WHERE dependent_trigger.tgfoid = expected_function_oid
          AND NOT (
              dependent_trigger.tgrelid = {relation_literal}::regclass
              AND dependent_trigger.tgname = {trigger_literal}
          )
    ) THEN
        RAISE EXCEPTION
            'existing pgviewkit truncate function has unexpected trigger dependencies'
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;

    IF existing_trigger_found THEN
        IF existing_tgisinternal
            OR expected_function_oid IS NULL
            OR existing_tgfoid <> expected_function_oid
            OR existing_tgtype <> 34
            OR existing_tgnargs <> 0
            OR NOT existing_tgqual_is_null
            OR existing_tgenabled <> 'A'
        THEN
            RAISE EXCEPTION
                'existing pgviewkit truncate trigger does not enforce the expected contract'
                USING ERRCODE = 'object_not_in_prerequisite_state';
        END IF;
    END IF;

    EXECUTE {replace_function_literal};

    IF NOT existing_trigger_found THEN
        EXECUTE {create_trigger_literal};
    END IF;

    EXECUTE {enable_trigger_literal};
END"""
    counter = 0
    tag = "$pgviewkit$"
    while tag in body:
        counter += 1
        tag = f"$pgviewkit_{counter}$"
    return f"DO {tag}\n{body}\n{tag};"


def generate_postgres_setup(
    config: PostgresCDCConfig,
    *,
    include_replica_identity: bool = True,
    include_truncate_guard: bool = True,
) -> PostgresSetupPlan:
    """Generate strict idempotent PostgreSQL CDC setup SQL.

    The plan contains no connection URI or credentials.  It is not executed.
    Publication creation is scoped to exactly one source table and excludes
    TRUNCATE events, which the pinned Feldera adapter ignores.  An existing
    publication must be dedicated to the source before its membership and
    publish options are normalized.  The ``REPLICA IDENTITY FULL`` statement
    and the default table-level TRUNCATE guard are idempotent.
    """

    schema, table = normalize_postgres_relation(config.source_table)
    qualified_table = f"{quote_postgres_identifier(schema)}.{quote_postgres_identifier(table)}"
    statements: list[str] = [_ordinary_table_setup_guard(config)]
    if include_replica_identity:
        statements.append(f"ALTER TABLE ONLY {qualified_table} REPLICA IDENTITY FULL;")
    statements.append(_publication_setup_statement(config))
    if include_truncate_guard:
        statements.append(generate_postgres_truncate_guard(config))
    truncate_note = (
        "Source tables MUST NOT be truncated after the initial snapshot. "
        "This plan installs an ENABLE ALWAYS table-level guard; use DELETE."
        if include_truncate_guard
        else "WARNING: the TRUNCATE guard was explicitly omitted. Do not admit this "
        "source for stable service until equivalent enforcement is independently verified."
    )
    return PostgresSetupPlan(
        publication=config.publication,
        source_table=config.normalized_source_table,
        statements=tuple(statements),
        notes=(
            "Review and execute with a role that owns the source table/publication.",
            "PgViewKit alpha accepts only ordinary, non-partitioned source tables.",
            "Grant the connector login CONNECT, schema USAGE, table SELECT, "
            "and REPLICATION separately.",
            truncate_note,
            "Run validate_logical_replication() after applying the reviewed SQL.",
        ),
    )


__all__ = [
    "PostgresCDCConfig",
    "PostgresCDCObservedIdentity",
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
    "postgres_cdc_pipeline_id",
    "postgres_cdc_source_identity",
    "postgres_cdc_state_is_reset",
    "postgres_cdc_state_is_reset_async",
    "quote_postgres_identifier",
    "redact_connector_secrets",
    "redact_postgres_uri",
    "reset_postgres_cdc_state",
    "reset_postgres_cdc_state_async",
    "validate_logical_replication",
    "validate_logical_replication_async",
]
