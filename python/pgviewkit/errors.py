"""Public exception hierarchy for :mod:`pgviewkit`.

The Feldera SDK has its own exception hierarchy.  Keeping those exceptions
behind this module gives applications a stable contract and, importantly,
allows the base package to be imported without installing the optional
``feldera`` dependency.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

__all__ = [
    "BackendAuthenticationError",
    "BackendError",
    "BackendTimeoutError",
    "BackendUnavailableError",
    "CompilationError",
    "InvalidPipelineStateError",
    "PGViewKitError",
    "PipelineConflictError",
    "PipelineNotFoundError",
    "QueryExecutionError",
    "ServiceLifecycleError",
    "SpecificationError",
    "StreamingWorkerOwnershipError",
    "SubscriptionError",
    "SubscriptionOverflowError",
    "UnsupportedRuntimeCapabilityError",
    "UnsupportedSDKVersionError",
]


class PGViewKitError(Exception):
    """Base class for every package-specific error."""


class SpecificationError(PGViewKitError, ValueError):
    """A pipeline specification is internally inconsistent."""


class CompilationError(PGViewKitError):
    """A structured pipeline could not be compiled into Feldera SQL."""

    def __init__(
        self,
        message: str,
        *,
        pipeline_name: str | None = None,
        diagnostics: tuple[Mapping[str, Any], ...] = (),
    ) -> None:
        super().__init__(message)
        self.pipeline_name = pipeline_name
        self.diagnostics = diagnostics


class BackendError(PGViewKitError):
    """Base class for errors returned by a pipeline backend."""

    def __init__(
        self,
        message: str,
        *,
        operation: str,
        pipeline_name: str | None = None,
        status_code: int | None = None,
        error_code: str | None = None,
        details: Any = None,
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.operation = operation
        self.pipeline_name = pipeline_name
        self.status_code = status_code
        self.error_code = error_code
        self.details = details
        self.retryable = retryable


class UnsupportedSDKVersionError(BackendError):
    """The optional Feldera SDK is absent or lacks a required public API."""

    def __init__(self, message: str, *, operation: str = "initialize") -> None:
        super().__init__(message, operation=operation)


class UnsupportedRuntimeCapabilityError(BackendError):
    """The selected Feldera runtime failed a required capability probe."""


class BackendUnavailableError(BackendError):
    """The backend cannot currently be reached."""


class BackendTimeoutError(BackendError, TimeoutError):
    """A backend operation did not finish before its deadline."""


class BackendAuthenticationError(BackendError):
    """The backend rejected the configured credentials."""


class PipelineNotFoundError(BackendError, LookupError):
    """The requested pipeline does not exist."""


class PipelineConflictError(BackendError):
    """A create or update conflicts with an existing backend resource."""


class InvalidPipelineStateError(BackendError):
    """The requested operation is invalid in the pipeline's current state."""


class QueryExecutionError(BackendError):
    """Feldera rejected or failed an ad-hoc query."""


class ServiceLifecycleError(PGViewKitError, RuntimeError):
    """The async service is draining or closed and cannot admit new work."""


class StreamingWorkerOwnershipError(ServiceLifecycleError):
    """This service process is not authorized to own backend stream listeners."""


class SubscriptionError(BackendError):
    """A materialized-view change stream failed."""


class SubscriptionOverflowError(SubscriptionError):
    """A reliable local subscriber queue could not accept the next batch."""
