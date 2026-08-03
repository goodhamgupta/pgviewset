"""Backend abstraction used by orchestration and FastAPI integrations."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Protocol, runtime_checkable
from uuid import UUID

from .capabilities import RuntimeCapabilityReport, RuntimeIdentity
from .models import (
    CompiledProgram,
    DeletionResult,
    DeploymentResult,
    LifecycleResult,
    PipelineStatus,
    QueryResult,
    SubscriptionBatch,
)
from .sql import AdHocSql

__all__ = ["Backend", "BackendPipelineIdentity"]


@dataclass(frozen=True, slots=True)
class BackendPipelineIdentity:
    """Immutable Feldera object identity used as an anti-ABA fence."""

    pipeline_id: str
    pipeline_version: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.pipeline_id, str)
            or not self.pipeline_id
            or "\x00" in self.pipeline_id
        ):
            raise ValueError("backend pipeline_id must be a canonical UUID")
        try:
            canonical_id = str(UUID(self.pipeline_id))
        except (AttributeError, TypeError, ValueError):
            raise ValueError("backend pipeline_id must be a canonical UUID") from None
        if canonical_id != self.pipeline_id:
            raise ValueError("backend pipeline_id must be a canonical UUID")
        if (
            not isinstance(self.pipeline_version, int)
            or isinstance(self.pipeline_version, bool)
            or self.pipeline_version < 1
        ):
            raise ValueError("backend pipeline_version must be a positive integer")


@runtime_checkable
class Backend(Protocol):
    """Narrow synchronous test seam for the Feldera contract.

    The official Feldera SDK is synchronous.  Keeping this contract synchronous
    prevents hidden event-loop blocking; the FastAPI integration is responsible
    for executing calls through AnyIO's bounded worker-thread facility.
    This protocol supports fakes in conformance tests; it is not a portability
    promise for non-Feldera stream processors.  Implementations should be safe
    to share for read operations.  Deployment ownership remains an
    application/operator concern.
    """

    @property
    def sdk_version(self) -> str:
        """Return the exact installed Feldera Python SDK version."""

        ...

    def capabilities(self) -> RuntimeCapabilityReport:
        """Probe non-mutating runtime capabilities required by manifests."""

        ...

    def runtime_identity(self) -> RuntimeIdentity:
        """Return the exact non-secret runtime identity used for admission."""

        ...

    def deploy(
        self,
        program: CompiledProgram,
        *,
        deployment_identity: str,
        replace: bool = True,
        wait: bool = True,
    ) -> DeploymentResult:
        """Create or replace a program tagged with its keyed deployment identity."""

        ...

    def status(self, pipeline_name: str) -> PipelineStatus:
        """Return the pipeline's normalized current state."""

        ...

    def deployed_program_identity(self, pipeline_name: str) -> str | None:
        """Return PgViewKit's exact keyed deployment-identity tag, if present."""

        ...

    def deployed_program_matches(
        self,
        pipeline_name: str,
        program: CompiledProgram,
    ) -> bool:
        """Return whether live executable inputs exactly match ``program``.

        Deployment tags are replayable metadata and therefore are not a content
        trust root. Implementations must compare live SQL, UDF inputs, compiler
        configuration, and the entire server-normalized runtime-configuration
        root, including every default, nested object, and additional key.
        """

        ...

    def deployed_program_observation(
        self,
        pipeline_name: str,
        program: CompiledProgram,
        *,
        deployment_identity: str | None = None,
    ) -> BackendPipelineIdentity | None:
        """Return one exact live-content and physical/version observation.

        Implementations must obtain the pipeline id, monotonically increasing
        core version, SQL, UDFs, program configuration, and complete
        server-normalized runtime configuration from one atomic backend
        response. When ``deployment_identity`` is supplied, the same response
        must contain its exact two-part PgViewKit tag. ``None`` means that the
        observation was incomplete or did not exactly match.
        """

        ...

    def deployed_pipeline_identity(
        self,
        pipeline_name: str,
    ) -> BackendPipelineIdentity | None:
        """Return the physical id and core version from one atomic read.

        Unlike :meth:`deployed_program_observation`, this does not authenticate
        executable content. It exists so generation transitions and read-only
        inspection can prove that the object still is the exact durable object
        even when the prior generation's full program is not available.
        """

        ...

    def start(
        self,
        pipeline_name: str,
        *,
        paused: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Provision a stopped pipeline, optionally starting it paused."""

        ...

    def resume(
        self,
        pipeline_name: str,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Resume processing on an initialized, paused pipeline."""

        ...

    def pause(
        self,
        pipeline_name: str,
        *,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Pause input processing without destroying runtime state."""

        ...

    def shutdown(
        self,
        pipeline_name: str,
        *,
        force: bool = False,
        wait: bool = True,
        timeout_s: float | None = None,
    ) -> LifecycleResult:
        """Stop the deployed runtime while retaining durable storage."""

        ...

    def delete(
        self,
        pipeline_name: str,
        *,
        clear_storage: bool = True,
        missing_ok: bool = False,
    ) -> DeletionResult:
        """Delete a stopped pipeline and optionally clear durable storage."""

        ...

    def delete_exact(
        self,
        pipeline_name: str,
        *,
        expected_backend_identity: BackendPipelineIdentity,
        clear_storage: bool = True,
    ) -> DeletionResult:
        """Delete only the locally serialized exact physical/version object."""

        ...

    def query(self, pipeline_name: str, sql: AdHocSql) -> QueryResult:
        """Execute one bounded, ordered ``SELECT *`` against a materialized relation.

        Implementations reject mutation statements, multiple statements,
        comments, subqueries, positional pagination, and non-serving pipeline
        states. Application relation allowlisting remains the responsibility of
        :class:`pgviewkit.service.PGViewService`.
        """

        ...

    def subscribe(
        self,
        pipeline_name: str,
        relation_name: str,
        *,
        include_snapshot: bool = False,
        backpressure: bool = True,
        timeout_s: float | None = None,
        max_batches: int | None = None,
    ) -> Iterator[SubscriptionBatch]:
        """Follow a relation's insert/delete change stream."""

        ...
