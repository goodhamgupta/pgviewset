"""Backend abstraction used by orchestration and FastAPI integrations."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Protocol, runtime_checkable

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

__all__ = ["Backend"]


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
        replace: bool = True,
        wait: bool = True,
    ) -> DeploymentResult:
        """Create or replace a compiled pipeline."""

        ...

    def status(self, pipeline_name: str) -> PipelineStatus:
        """Return the pipeline's normalized current state."""

        ...

    def deployed_program_hash(self, pipeline_name: str) -> str | None:
        """Return PgViewKit's exact deployed-program hash tag, if present."""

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

    def query(self, pipeline_name: str, sql: str) -> QueryResult:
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
