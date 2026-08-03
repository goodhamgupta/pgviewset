"""High-level declarative native PostgreSQL CDC pipeline facade.

The facade composes existing PgViewKit primitives without adding a second
execution path. Preparation reflects and validates; it never executes setup
DDL, acquires the deployment lock, writes the ledger, or changes Feldera.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Literal, NoReturn

from pydantic import BaseModel, ConfigDict, Field

from ._async import AsyncExecutionPool
from .backend import Backend
from .capabilities import (
    NativePostgresCdcCapability,
    RuntimeIdentity,
    RuntimeQualificationReason,
    evaluate_native_postgres_cdc_admission,
)
from .compiler import compile_pipeline, source_schema_fingerprint
from .controller import (
    ControllerLock,
    DeploymentController,
    DeploymentLedger,
    DeploymentManifest,
    DeploymentTransition,
    PostgresDeploymentLedger,
    PostgresPreflightEvidence,
    PostgresResnapshotToken,
)
from .errors import BackendAuthenticationError
from .inspection import (
    DeploymentInspection,
    DeploymentInspector,
    PostgresDeploymentLedgerReader,
    ReadableDeploymentLedger,
)
from .models import (
    CompilationProfile,
    CompiledProgram,
    DeletionResult,
    DeploymentResult,
    LifecycleResult,
    MaterializedView,
    PipelineSpec,
    PipelineStatus,
    SourceTable,
)
from .observer import ObserverCallback, OperationAction, observe_operation
from .postgres import (
    PostgresCDCConfig,
    PostgresSetupPlan,
    PostgresStateStoreSetupPlan,
    generate_postgres_setup,
    generate_postgres_state_store_setup,
    normalize_postgres_relation,
    postgres_cdc_pipeline_id,
    validate_logical_replication,
)
from .service import PGViewService, StreamingWorkerOwnership
from .source_contract import (
    CompiledSourceContract,
    compile_source_contracts,
    source_contract_fingerprint,
)
from .sqlalchemy import SQLAlchemyTableRegistration, reflect_table, register_table

if TYPE_CHECKING:
    from .async_controller import AsyncControllerLock, AsyncDeploymentLedger
    from .async_inspection import AsyncReadableDeploymentLedger
    from .async_pipeline import (
        AsyncPostgresConnectionResolver,
        AsyncPreparedNativePostgresPipeline,
    )

PostgresConnectionResolver = Callable[[PostgresCDCConfig], Any]
_PIPELINE_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,127}$")


class PreparationBlocker(StrEnum):
    ALPHA_NOT_ACCEPTED = "ALPHA_NOT_ACCEPTED"
    DECLARED_SCHEMA_MISMATCH = "DECLARED_SCHEMA_MISMATCH"
    SOURCE_REFLECTION_FAILED = "SOURCE_REFLECTION_FAILED"
    SOURCE_REGISTRATION_FAILED = "SOURCE_REGISTRATION_FAILED"
    SOURCE_CONTRACT_FAILED = "SOURCE_CONTRACT_FAILED"
    PREFLIGHT_FAILED = "PREFLIGHT_FAILED"
    RUNTIME_AUTH_FAILED = "RUNTIME_AUTH_FAILED"
    RUNTIME_CAPABILITY_UNVERIFIED = "RUNTIME_CAPABILITY_UNVERIFIED"
    RUNTIME_IDENTITY_MISMATCH = "RUNTIME_IDENTITY_MISMATCH"
    RESNAPSHOT_ACKNOWLEDGEMENT_REQUIRED = "RESNAPSHOT_ACKNOWLEDGEMENT_REQUIRED"
    SDK_VERSION_MISMATCH = "SDK_VERSION_MISMATCH"


class PipelinePreparationError(RuntimeError):
    """Fail-closed preparation error containing stable codes only."""

    def __init__(self, blockers: tuple[PreparationBlocker, ...]) -> None:
        self.blockers = blockers
        super().__init__(
            "native PostgreSQL pipeline preparation is blocked: "
            + ", ".join(blocker.value for blocker in blockers)
        )


def _raise_detached_preparation_error(error: PipelinePreparationError) -> NoReturn:
    """Raise a safe preparation error without retaining its internal cause."""

    error = error.with_traceback(None)
    try:
        raise error from None
    except PipelinePreparationError as public_error:
        public_error.__cause__ = None
        public_error.__context__ = None
        public_error.__suppress_context__ = True
        raise


@dataclass(frozen=True, slots=True)
class NativePostgresSourceBinding:
    """One live PostgreSQL relation and its native Feldera CDC connector."""

    config: PostgresCDCConfig = field(repr=False)
    source_name: str
    connector_name: str
    declared_table_or_model: Any | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        for label, value in (
            ("source_name", self.source_name),
            ("connector_name", self.connector_name),
        ):
            if (
                not value.strip()
                or len(value.strip()) > 255
                or any(ord(character) < 32 for character in value)
            ):
                raise ValueError(
                    f"{label} must be 1..255 characters and contain no control characters"
                )

    @classmethod
    def reflected(
        cls,
        config: PostgresCDCConfig,
        *,
        source_name: str | None = None,
        connector_name: str | None = None,
    ) -> NativePostgresSourceBinding:
        _, table = normalize_postgres_relation(config.source_table)
        return cls(
            config=config,
            source_name=source_name or table,
            connector_name=connector_name or f"{source_name or table}_postgres_cdc",
        )

    @classmethod
    def from_table(
        cls,
        table_or_model: Any,
        config: PostgresCDCConfig,
        *,
        source_name: str | None = None,
        connector_name: str | None = None,
    ) -> NativePostgresSourceBinding:
        binding = cls.reflected(
            config,
            source_name=source_name,
            connector_name=connector_name,
        )
        return cls(
            config=binding.config,
            source_name=binding.source_name,
            connector_name=binding.connector_name,
            declared_table_or_model=table_or_model,
        )


class SetupPlanSummary(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    publication: str
    source_table: str
    statements: tuple[str, ...]
    notes: tuple[str, ...]

    @classmethod
    def from_plan(cls, plan: PostgresSetupPlan) -> SetupPlanSummary:
        return cls(
            publication=plan.publication,
            source_table=plan.source_table,
            statements=plan.statements,
            notes=plan.notes,
        )


class StateStoreSetupSummary(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_name: str
    statements: tuple[str, ...]
    notes: tuple[str, ...]

    @classmethod
    def from_plan(
        cls,
        plan: PostgresStateStoreSetupPlan,
    ) -> StateStoreSetupSummary:
        return cls(
            schema_name=plan.schema,
            statements=plan.statements,
            notes=plan.notes,
        )


class PreparationPreflightSummary(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_name: str
    connector_name: str
    ok: bool
    failed_check_codes: tuple[str, ...] = ()
    strict_fingerprint: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
        exclude=True,
        repr=False,
    )


class NativePostgresPreparationReport(BaseModel):
    """Publicly serializable report containing no connector URI or raw SQL program."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    pipeline_name: str
    generation: int = Field(ge=1)
    resnapshot_required: bool
    resnapshot_acknowledged: bool
    ready: bool
    blockers: tuple[PreparationBlocker, ...]
    source_schema_fingerprint: str = Field(
        pattern=r"^[0-9a-f]{64}$",
        exclude=True,
        repr=False,
    )
    source_contract_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    runtime_identity_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    capability: NativePostgresCdcCapability | None
    qualification_reason: RuntimeQualificationReason | None = None
    sources: tuple[CompiledSourceContract, ...]
    setup_plans: tuple[SetupPlanSummary, ...]
    state_store_setup: StateStoreSetupSummary
    preflight: tuple[PreparationPreflightSummary, ...]
    mutation_free: Literal[True] = True


def _identity_fingerprint(identity: RuntimeIdentity) -> str:
    encoded = json.dumps(
        identity.model_dump(mode="json", round_trip=True),
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


class NativePostgresPlan:
    """Secret-bearing internal plan plus its separate safe public report."""

    __slots__ = ("_evidence", "_program", "_report", "_sources", "_spec")

    def __init__(
        self,
        *,
        spec: PipelineSpec,
        sources: tuple[SourceTable, ...],
        program: CompiledProgram,
        evidence: tuple[PostgresPreflightEvidence, ...],
        report: NativePostgresPreparationReport,
    ) -> None:
        self._spec = spec
        self._sources = sources
        self._program = program
        self._evidence = evidence
        self._report = report

    def __repr__(self) -> str:
        return (
            f"<NativePostgresPlan name={self._report.pipeline_name!r} "
            f"generation={self._report.generation} ready={self._report.ready} "
            "secret-bearing>"
        )

    @property
    def report(self) -> NativePostgresPreparationReport:
        return self._report

    def _manifest(
        self,
        *,
        runtime_identity: RuntimeIdentity,
        sdk_version: str,
        alpha_accepted: Literal[True],
        deployment_identity_key: bytes,
    ) -> DeploymentManifest:
        if not self._report.ready:
            raise PipelinePreparationError(self._report.blockers)
        return DeploymentManifest.create(
            deployment_identity_key=deployment_identity_key,
            generation=self._report.generation,
            program=self._program,
            runtime_identity=runtime_identity,
            sdk_version=sdk_version,
            alpha_accepted=alpha_accepted,
            postgres_preflight_evidence=self._evidence,
        )


class PreparedNativePostgresPipeline:
    """Prepared controller/service bundle with a redacted representation."""

    __slots__ = (
        "_backend",
        "_controller",
        "_inspector",
        "_manifest",
        "_observer",
        "_report",
        "_service",
    )

    def __init__(
        self,
        *,
        manifest: DeploymentManifest,
        report: NativePostgresPreparationReport,
        backend: Backend,
        controller: DeploymentController,
        inspector: DeploymentInspector,
        service: PGViewService,
        observer: ObserverCallback | None,
    ) -> None:
        self._manifest = manifest
        self._report = report
        self._backend = backend
        self._controller = controller
        self._inspector = inspector
        self._service = service
        self._observer = observer

    def __repr__(self) -> str:
        return (
            f"<PreparedNativePostgresPipeline name={self._report.pipeline_name!r} "
            f"generation={self._report.generation} secret-bearing>"
        )

    @property
    def report(self) -> NativePostgresPreparationReport:
        return self._report

    @property
    def service(self) -> PGViewService:
        return self._service

    def inspect(self) -> DeploymentInspection:
        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.INSPECT,
            runtime_identity_fingerprint=self._report.runtime_identity_fingerprint,
        ) as span:
            inspection = self._inspector.inspect(self._manifest)
            span.annotate(
                disposition=inspection.disposition.value,
                reason_code=(inspection.reason_codes[0].value if inspection.reason_codes else None),
            )
            return inspection

    def inspect_transition(self) -> DeploymentTransition | None:
        """Return read-only crash-recovery authority for this pipeline name."""

        return self._controller.inspect_transition(self._manifest.program.name)

    def apply(
        self,
        *,
        resnapshot_token: PostgresResnapshotToken | None = None,
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeploymentResult:
        """Apply through the existing controller, which revalidates under lock."""

        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.APPLY,
            runtime_identity_fingerprint=self._report.runtime_identity_fingerprint,
        ):
            return self._controller.apply(
                self._manifest,
                resnapshot_token=resnapshot_token,
                operation_id=operation_id,
                resume_operation_id=resume_operation_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
            )

    def reset_for_resnapshot(
        self,
        *,
        prior: PreparedNativePostgresPipeline | None = None,
        destructive_acknowledged: Literal[True],
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> PostgresResnapshotToken:
        """Reset ``prior`` and bind a token to this exact target manifest.

        Omit ``prior`` only when resnapshotting the already-applied prepared
        generation itself. For an upgrade, invoke this method on the prepared
        target and pass the exactly applied prior prepared generation.
        """

        prior_pipeline = self if prior is None else prior
        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.RESET_RESNAPSHOT,
            runtime_identity_fingerprint=self._report.runtime_identity_fingerprint,
        ):
            return self._controller.reset_for_resnapshot(
                prior_pipeline._manifest,
                target_manifest=self._manifest,
                destructive_acknowledged=destructive_acknowledged,
                operation_id=operation_id,
                resume_operation_id=resume_operation_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
            )

    def status(self) -> PipelineStatus:
        """Observe status only if the exact prepared deployment remains admitted."""

        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.STATUS,
            runtime_identity_fingerprint=self._report.runtime_identity_fingerprint,
        ) as span:
            result = self._controller.status_for_manifest(self._manifest)
            span.annotate(state=result.state.value)
            return result

    def start(
        self,
        *,
        resnapshot_acknowledged: Literal[True],
        resnapshot_token: PostgresResnapshotToken | None = None,
        paused: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Provision the applied pipeline, optionally leaving it paused."""

        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.START,
            runtime_identity_fingerprint=self._report.runtime_identity_fingerprint,
        ) as span:
            result = self._controller.start(
                self._manifest,
                resnapshot_acknowledged=resnapshot_acknowledged,
                resnapshot_token=resnapshot_token,
                paused=paused,
                wait=wait,
                timeout_s=timeout_s,
            )
            span.annotate(state=result.state.value)
            return result

    def pause(
        self,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Pause native CDC input processing without discarding runtime state."""

        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.PAUSE,
            runtime_identity_fingerprint=self._report.runtime_identity_fingerprint,
        ) as span:
            result = self._controller.pause(
                self._manifest,
                wait=wait,
                timeout_s=timeout_s,
            )
            span.annotate(state=result.state.value)
            return result

    def resume(
        self,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Resume a paused native CDC pipeline."""

        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.RESUME,
            runtime_identity_fingerprint=self._report.runtime_identity_fingerprint,
        ) as span:
            result = self._controller.resume(
                self._manifest,
                wait=wait,
                timeout_s=timeout_s,
            )
            span.annotate(state=result.state.value)
            return result

    def shutdown(
        self,
        *,
        force: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Stop the runtime; forced Community stops are terminal, not restart claims."""

        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.SHUTDOWN,
            runtime_identity_fingerprint=self._report.runtime_identity_fingerprint,
        ) as span:
            result = self._controller.shutdown(
                self._manifest,
                force=force,
                wait=wait,
                timeout_s=timeout_s,
            )
            span.annotate(state=result.state.value)
            return result

    def decommission(
        self,
        *,
        destructive_acknowledged: Literal[True],
        operation_id: str | None = None,
        resume_operation_id: str | None = None,
        expected_owner_epoch: int | None = None,
        expected_state_epoch: int | None = None,
    ) -> DeletionResult:
        """Delete the exact stopped deployment and release CDC ownership."""

        with observe_operation(
            self._observer,
            pipeline_name=self._manifest.program.name,
            generation=self._manifest.generation,
            action=OperationAction.DECOMMISSION,
            runtime_identity_fingerprint=self._report.runtime_identity_fingerprint,
        ):
            return self._controller.decommission(
                self._manifest,
                destructive_acknowledged=destructive_acknowledged,
                operation_id=operation_id,
                resume_operation_id=resume_operation_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_state_epoch=expected_state_epoch,
            )


class NativePostgresPipeline:
    """Complete declarative definition of one native PostgreSQL CDC pipeline."""

    __slots__ = (
        "compilation_profile",
        "description",
        "name",
        "sources",
        "views",
    )

    def __init__(
        self,
        *,
        name: str,
        sources: tuple[NativePostgresSourceBinding, ...],
        views: tuple[MaterializedView, ...],
        description: str = "",
        compilation_profile: CompilationProfile = CompilationProfile.OPTIMIZED,
    ) -> None:
        if _PIPELINE_NAME.fullmatch(name.strip()) is None:
            raise ValueError(
                "pipeline name must start with a letter and contain only "
                "letters, digits, '.', '_', or '-' (maximum 128 characters)"
            )
        if not sources:
            raise ValueError("a native PostgreSQL pipeline needs at least one source")
        if not views:
            raise ValueError("a native PostgreSQL pipeline needs at least one materialized view")
        incomplete_output_contracts = tuple(
            view.name for view in views if view.key is None or view.output_schema is None
        )
        if incomplete_output_contracts:
            raise ValueError(
                "native PostgreSQL pipeline views require an OutputSchema and ViewKey "
                "for compiler-authenticated serving: " + ", ".join(incomplete_output_contracts)
            )
        folded_sources = [item.source_name.casefold() for item in sources]
        if len(set(folded_sources)) != len(folded_sources):
            raise ValueError("native source names must be unique ignoring case")
        folded_connectors = [item.connector_name.casefold() for item in sources]
        if len(set(folded_connectors)) != len(folded_connectors):
            raise ValueError("native connector names must be unique ignoring case")
        physical_pipeline_ids = tuple(postgres_cdc_pipeline_id(item.config) for item in sources)
        if len(set(physical_pipeline_ids)) != len(physical_pipeline_ids):
            raise ValueError("native sources must have distinct Feldera ETL pipeline identities")
        folded_views = [view.name.casefold() for view in views]
        if len(set(folded_views)) != len(folded_views):
            raise ValueError("native view names must be unique ignoring case")
        overlap = sorted(set(folded_sources).intersection(folded_views))
        if overlap:
            raise ValueError("native source and view names must be unique ignoring case")
        connected_views = tuple(view.name for view in views if view.connectors)
        if connected_views:
            raise ValueError(
                "native PostgreSQL facade views cannot declare output connectors: "
                + ", ".join(connected_views)
            )
        opaque_views = tuple(view.name for view in views if view.ddl is not None)
        if opaque_views:
            raise ValueError(
                "native PostgreSQL facade views require structured query definitions: "
                + ", ".join(opaque_views)
            )
        self.name = name.strip()
        self.sources = sources
        self.views = views
        self.description = description
        self.compilation_profile = compilation_profile

    def _reflect_source(
        self,
        bind: Any,
        binding: NativePostgresSourceBinding,
    ) -> tuple[SQLAlchemyTableRegistration, SourceTable]:
        schema, table = normalize_postgres_relation(binding.config.source_table)
        registration = reflect_table(
            bind,
            table,
            schema=schema,
            feldera_name=binding.source_name,
            require_primary_key=True,
        )
        connector = binding.config.to_connector_config(name=binding.connector_name)
        return registration, registration.to_source_table(connector=connector)

    @staticmethod
    def _declared_matches(
        binding: NativePostgresSourceBinding,
        reflected: SQLAlchemyTableRegistration,
    ) -> bool:
        if binding.declared_table_or_model is None:
            return True
        declared = register_table(
            binding.declared_table_or_model,
            feldera_name=binding.source_name,
            require_primary_key=True,
        )
        declared_shape = tuple(
            (
                column.name,
                column.sql_type,
                column.nullable,
                column.primary_key,
                column.default_sql,
            )
            for column in declared.columns
        )
        reflected_shape = tuple(
            (
                column.name,
                column.sql_type,
                column.nullable,
                column.primary_key,
                column.default_sql,
            )
            for column in reflected.columns
        )
        return (
            declared.source_name == reflected.source_name
            and declared.source_schema == reflected.source_schema
            and declared_shape == reflected_shape
        )

    def _observe_source_fingerprint(
        self,
        connection_resolver: PostgresConnectionResolver,
    ) -> str:
        sources = tuple(
            self._reflect_source(connection_resolver(binding.config), binding)[1]
            for binding in self.sources
        )
        return source_schema_fingerprint(sources)

    def plan(
        self,
        backend: Backend,
        *,
        generation: int,
        runtime_identity: RuntimeIdentity,
        sdk_version: str,
        alpha_accepted: bool,
        resnapshot_acknowledged: bool = False,
        postgres_connection_resolver: PostgresConnectionResolver,
        observer: ObserverCallback | None = None,
    ) -> NativePostgresPlan:
        """Reflect, compile, and validate without mutation or lock acquisition."""

        if generation < 1:
            raise ValueError("generation must be positive")
        with observe_operation(
            observer,
            pipeline_name=self.name,
            generation=generation,
            action=OperationAction.PREPARE,
            runtime_identity_fingerprint=_identity_fingerprint(runtime_identity),
        ) as span:
            blockers: list[PreparationBlocker] = []
            if alpha_accepted is not True:
                blockers.append(PreparationBlocker.ALPHA_NOT_ACCEPTED)
            resnapshot_required = generation > 1
            if resnapshot_required and resnapshot_acknowledged is not True:
                blockers.append(PreparationBlocker.RESNAPSHOT_ACKNOWLEDGEMENT_REQUIRED)

            registrations: list[SQLAlchemyTableRegistration] = []
            source_tables: list[SourceTable] = []
            resolved_connections: list[Any] = []
            for binding in self.sources:
                try:
                    connection = postgres_connection_resolver(binding.config)
                    registration, source = self._reflect_source(connection, binding)
                except Exception:
                    _raise_detached_preparation_error(
                        PipelinePreparationError((PreparationBlocker.SOURCE_REFLECTION_FAILED,))
                    )
                registrations.append(registration)
                source_tables.append(source)
                resolved_connections.append(connection)
                try:
                    if not self._declared_matches(binding, registration):
                        blockers.append(PreparationBlocker.DECLARED_SCHEMA_MISMATCH)
                except Exception:
                    blockers.append(PreparationBlocker.SOURCE_REGISTRATION_FAILED)

            spec = PipelineSpec(
                name=self.name,
                sources=tuple(source_tables),
                views=self.views,
                description=self.description,
                compilation_profile=self.compilation_profile,
            )
            program = compile_pipeline(spec)
            try:
                contracts = compile_source_contracts(source_tables)
            except Exception:
                _raise_detached_preparation_error(
                    PipelinePreparationError((PreparationBlocker.SOURCE_CONTRACT_FAILED,))
                )

            evidence: list[PostgresPreflightEvidence] = []
            preflight_summaries: list[PreparationPreflightSummary] = []
            for binding, connection in zip(
                self.sources,
                resolved_connections,
                strict=True,
            ):
                try:
                    report = validate_logical_replication(
                        connection,
                        binding.config,
                        raise_on_error=False,
                    )
                    failed = tuple(
                        check.code
                        for check in report.checks
                        if check.severity == "error" and not check.passed
                    )
                    item = (
                        None
                        if failed
                        else PostgresPreflightEvidence.from_report(
                            source_name=binding.source_name,
                            connector_name=binding.connector_name,
                            config=binding.config,
                            report=report,
                        )
                    )
                except Exception:
                    failed = ("PREFLIGHT_QUERY_FAILED",)
                    item = None
                if item is None:
                    blockers.append(PreparationBlocker.PREFLIGHT_FAILED)
                else:
                    evidence.append(item)
                preflight_summaries.append(
                    PreparationPreflightSummary(
                        source_name=binding.source_name,
                        connector_name=binding.connector_name,
                        ok=item is not None,
                        failed_check_codes=failed,
                        strict_fingerprint=(None if item is None else item.strict_fingerprint),
                    )
                )

            capability: NativePostgresCdcCapability | None = None
            qualification_reason: RuntimeQualificationReason | None = None
            try:
                capability_report = backend.capabilities()
                capability = capability_report.native_postgres_cdc
            except BackendAuthenticationError:
                blockers.append(PreparationBlocker.RUNTIME_AUTH_FAILED)
                qualification_reason = RuntimeQualificationReason.PROBE_FAILED
                capability_report = None
            except Exception:
                blockers.append(PreparationBlocker.RUNTIME_CAPABILITY_UNVERIFIED)
                qualification_reason = RuntimeQualificationReason.PROBE_FAILED
                capability_report = None
            if capability_report is not None:
                decision = evaluate_native_postgres_cdc_admission(
                    capability_report,
                    expected_identity=runtime_identity,
                )
                qualification_reason = decision.reason
                if not decision.deployment_eligible:
                    blockers.append(PreparationBlocker.RUNTIME_CAPABILITY_UNVERIFIED)
                if decision.reason is RuntimeQualificationReason.IDENTITY_MISMATCH:
                    blockers.append(PreparationBlocker.RUNTIME_IDENTITY_MISMATCH)
            installed_sdk = getattr(backend, "sdk_version", None)
            if installed_sdk != sdk_version:
                blockers.append(PreparationBlocker.SDK_VERSION_MISMATCH)

            blockers_tuple = tuple(dict.fromkeys(blockers))
            safe_report = NativePostgresPreparationReport(
                pipeline_name=self.name,
                generation=generation,
                resnapshot_required=resnapshot_required,
                resnapshot_acknowledged=resnapshot_acknowledged is True,
                ready=not blockers_tuple,
                blockers=blockers_tuple,
                source_schema_fingerprint=program.source_schema_fingerprint,
                source_contract_fingerprint=source_contract_fingerprint(contracts),
                runtime_identity_fingerprint=_identity_fingerprint(runtime_identity),
                capability=capability,
                qualification_reason=qualification_reason,
                sources=contracts,
                setup_plans=tuple(
                    SetupPlanSummary.from_plan(generate_postgres_setup(item.config))
                    for item in self.sources
                ),
                state_store_setup=StateStoreSetupSummary.from_plan(
                    generate_postgres_state_store_setup()
                ),
                preflight=tuple(preflight_summaries),
            )
            if blockers_tuple:
                span.annotate(reason_code=blockers_tuple[0].value)
            return NativePostgresPlan(
                spec=spec,
                sources=tuple(source_tables),
                program=program,
                evidence=tuple(evidence),
                report=safe_report,
            )

    async def plan_async(
        self,
        backend: Backend,
        *,
        generation: int,
        runtime_identity: RuntimeIdentity,
        sdk_version: str,
        alpha_accepted: bool,
        resnapshot_acknowledged: bool = False,
        postgres_connection_resolver: AsyncPostgresConnectionResolver,
        execution_pool: AsyncExecutionPool,
        observer: ObserverCallback | None = None,
        backend_timeout_s: float = 30.0,
        database_timeout_s: float = 30.0,
    ) -> NativePostgresPlan:
        """Native-async counterpart to :meth:`plan`.

        PostgreSQL reflection and preflight validation stay on SQLAlchemy's
        async connection. Only calls into the synchronous Feldera SDK use
        bounded worker threads.
        """

        from .async_pipeline import plan_native_postgres_pipeline_async

        return await plan_native_postgres_pipeline_async(
            self,
            backend,
            generation=generation,
            runtime_identity=runtime_identity,
            sdk_version=sdk_version,
            alpha_accepted=alpha_accepted,
            resnapshot_acknowledged=resnapshot_acknowledged,
            postgres_connection_resolver=postgres_connection_resolver,
            execution_pool=execution_pool,
            observer=observer,
            backend_timeout_s=backend_timeout_s,
            database_timeout_s=database_timeout_s,
        )

    def prepare(
        self,
        backend: Backend,
        lock: ControllerLock,
        ledger: DeploymentLedger,
        *,
        generation: int,
        runtime_identity: RuntimeIdentity,
        sdk_version: str,
        alpha_accepted: Literal[True],
        resnapshot_acknowledged: bool = False,
        postgres_connection_resolver: PostgresConnectionResolver,
        readable_ledger: ReadableDeploymentLedger | None = None,
        exposed_views: set[str] | frozenset[str] | tuple[str, ...] | None = None,
        cursor_signing_key: bytes,
        deployment_identity_key: bytes,
        observer: ObserverCallback | None = None,
        streaming_worker_ownership: StreamingWorkerOwnership | None = None,
    ) -> PreparedNativePostgresPipeline:
        """Create controller/service wiring after a fully successful read-only plan."""

        if streaming_worker_ownership is not None and not isinstance(
            streaming_worker_ownership,
            StreamingWorkerOwnership,
        ):
            raise TypeError("streaming_worker_ownership must be StreamingWorkerOwnership")
        if not isinstance(cursor_signing_key, bytes) or len(cursor_signing_key) < 32:
            raise ValueError("cursor_signing_key must be bytes containing at least 32 bytes")
        if not isinstance(deployment_identity_key, bytes) or len(deployment_identity_key) < 32:
            raise ValueError("deployment_identity_key must be bytes containing at least 32 bytes")
        cursor_signing_key = bytes(cursor_signing_key)
        deployment_identity_key = bytes(deployment_identity_key)
        if hmac.compare_digest(cursor_signing_key, deployment_identity_key):
            raise ValueError("cursor_signing_key and deployment_identity_key must be distinct")
        plan = self.plan(
            backend,
            generation=generation,
            runtime_identity=runtime_identity,
            sdk_version=sdk_version,
            alpha_accepted=alpha_accepted,
            resnapshot_acknowledged=resnapshot_acknowledged,
            postgres_connection_resolver=postgres_connection_resolver,
            observer=observer,
        )
        manifest = plan._manifest(
            runtime_identity=runtime_identity,
            sdk_version=sdk_version,
            alpha_accepted=alpha_accepted,
            deployment_identity_key=deployment_identity_key,
        )

        def inspect_schema(_: DeploymentManifest) -> str:
            return self._observe_source_fingerprint(postgres_connection_resolver)

        controller = DeploymentController(
            backend,
            lock,
            ledger,
            expected_sdk_version=sdk_version,
            deployment_identity_key=deployment_identity_key,
            source_schema_inspector=inspect_schema,
            postgres_preflight_connection_resolver=postgres_connection_resolver,
        )
        if readable_ledger is None:
            if not isinstance(ledger, PostgresDeploymentLedger):
                raise ValueError(
                    "readable_ledger is required for a non-PostgreSQL deployment ledger"
                )
            readable_ledger = PostgresDeploymentLedgerReader(
                ledger.connectable,
                schema=ledger.schema,
                table=ledger.table,
                ownership_table=ledger.ownership_table,
            )
        inspector = DeploymentInspector(
            backend,
            readable_ledger,
            deployment_identity_key=deployment_identity_key,
            source_schema_inspector=inspect_schema,
            postgres_preflight_connection_resolver=postgres_connection_resolver,
        )
        service = PGViewService(
            backend,
            manifest.program,
            view_names=(
                tuple(view.name for view in self.views) if exposed_views is None else exposed_views
            ),
            observer=observer,
            deployment_verifier=lambda: controller.status_for_manifest(manifest),
            cursor_signing_key=cursor_signing_key,
            cursor_namespace=f"{manifest.program.name}\0{manifest.generation}",
            streaming_worker_ownership=streaming_worker_ownership,
        )
        return PreparedNativePostgresPipeline(
            manifest=manifest,
            report=plan.report,
            backend=backend,
            controller=controller,
            inspector=inspector,
            service=service,
            observer=observer,
        )

    async def prepare_async(
        self,
        backend: Backend,
        lock: AsyncControllerLock,
        ledger: AsyncDeploymentLedger,
        *,
        generation: int,
        runtime_identity: RuntimeIdentity,
        sdk_version: str,
        alpha_accepted: Literal[True],
        resnapshot_acknowledged: bool = False,
        postgres_connection_resolver: AsyncPostgresConnectionResolver,
        readable_ledger: AsyncReadableDeploymentLedger | None = None,
        exposed_views: set[str] | frozenset[str] | tuple[str, ...] | None = None,
        cursor_signing_key: bytes,
        deployment_identity_key: bytes,
        observer: ObserverCallback | None = None,
        streaming_worker_ownership: StreamingWorkerOwnership | None = None,
        execution_pool: AsyncExecutionPool,
        backend_observation_timeout_s: float = 30.0,
        database_timeout_s: float = 30.0,
    ) -> AsyncPreparedNativePostgresPipeline:
        """Create mode-pure async controller, inspector, and service wiring."""

        from .async_pipeline import prepare_native_postgres_pipeline_async

        return await prepare_native_postgres_pipeline_async(
            self,
            backend,
            lock,
            ledger,
            generation=generation,
            runtime_identity=runtime_identity,
            sdk_version=sdk_version,
            alpha_accepted=alpha_accepted,
            resnapshot_acknowledged=resnapshot_acknowledged,
            postgres_connection_resolver=postgres_connection_resolver,
            readable_ledger=readable_ledger,
            exposed_views=exposed_views,
            cursor_signing_key=cursor_signing_key,
            deployment_identity_key=deployment_identity_key,
            observer=observer,
            streaming_worker_ownership=streaming_worker_ownership,
            execution_pool=execution_pool,
            backend_observation_timeout_s=backend_observation_timeout_s,
            database_timeout_s=database_timeout_s,
        )


__all__ = [
    "NativePostgresPipeline",
    "NativePostgresPlan",
    "NativePostgresPreparationReport",
    "NativePostgresSourceBinding",
    "PipelinePreparationError",
    "PostgresConnectionResolver",
    "PreparationBlocker",
    "PreparationPreflightSummary",
    "PreparedNativePostgresPipeline",
    "SetupPlanSummary",
    "StateStoreSetupSummary",
]
