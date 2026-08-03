from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping
from typing import Any

import pgviewkit
from pgviewkit.async_pipeline import AsyncPreparedNativePostgresPipeline
from pgviewkit.pipeline import NativePostgresPipeline, PreparedNativePostgresPipeline
from pgviewkit.postgres import (
    postgres_cdc_state_is_reset,
    postgres_cdc_state_is_reset_async,
    reset_postgres_cdc_state,
    reset_postgres_cdc_state_async,
    validate_logical_replication,
    validate_logical_replication_async,
)
from pgviewkit.sqlalchemy import (
    reflect_metadata,
    reflect_metadata_async,
    reflect_table,
    reflect_table_async,
)


def _parameter_contract(
    function: Callable[..., Any],
    *,
    omit: frozenset[str] = frozenset(),
) -> Mapping[str, tuple[inspect._ParameterKind, object]]:
    return {
        name: (parameter.kind, parameter.default)
        for name, parameter in inspect.signature(function).parameters.items()
        if name not in omit
    }


def test_public_async_database_helpers_preserve_sync_parameter_contracts() -> None:
    pairs = (
        (reflect_table, reflect_table_async),
        (reflect_metadata, reflect_metadata_async),
        (validate_logical_replication, validate_logical_replication_async),
        (postgres_cdc_state_is_reset, postgres_cdc_state_is_reset_async),
        (reset_postgres_cdc_state, reset_postgres_cdc_state_async),
    )

    for synchronous, asynchronous in pairs:
        assert inspect.iscoroutinefunction(asynchronous)
        assert _parameter_contract(synchronous) == _parameter_contract(
            asynchronous,
            omit=frozenset({"timeout_s"}),
        )
        timeout = inspect.signature(asynchronous).parameters["timeout_s"]
        assert timeout.kind is inspect.Parameter.KEYWORD_ONLY
        assert timeout.default == 30.0


def test_pipeline_async_facades_are_sync_supersets_with_application_owned_pool() -> None:
    plan_sync = _parameter_contract(NativePostgresPipeline.plan)
    plan_async = _parameter_contract(NativePostgresPipeline.plan_async)
    assert {name: plan_async[name] for name in plan_sync} == plan_sync
    assert set(plan_async) - set(plan_sync) == {
        "execution_pool",
        "backend_timeout_s",
        "database_timeout_s",
    }
    assert plan_async["execution_pool"] == (
        inspect.Parameter.KEYWORD_ONLY,
        inspect.Parameter.empty,
    )

    prepare_sync = _parameter_contract(NativePostgresPipeline.prepare)
    prepare_async = _parameter_contract(NativePostgresPipeline.prepare_async)
    assert {name: prepare_async[name] for name in prepare_sync} == prepare_sync
    assert set(prepare_async) - set(prepare_sync) == {
        "execution_pool",
        "backend_observation_timeout_s",
        "database_timeout_s",
    }
    assert prepare_async["execution_pool"] == (
        inspect.Parameter.KEYWORD_ONLY,
        inspect.Parameter.empty,
    )


def test_prepared_async_facade_covers_every_sync_operation() -> None:
    sync_methods = {
        name: member
        for name, member in inspect.getmembers(
            PreparedNativePostgresPipeline,
            inspect.isfunction,
        )
        if not name.startswith("_")
    }
    async_methods = {
        name: member
        for name, member in inspect.getmembers(
            AsyncPreparedNativePostgresPipeline,
            inspect.isfunction,
        )
        if not name.startswith("_")
    }

    assert set(sync_methods) <= set(async_methods)
    assert set(async_methods) - set(sync_methods) == {"aclose"}
    for name, sync_method in sync_methods.items():
        async_method = async_methods[name]
        assert inspect.iscoroutinefunction(async_method)
        assert _parameter_contract(sync_method) == _parameter_contract(async_method)


def test_prepared_facades_do_not_expose_raw_controllers() -> None:
    assert not hasattr(PreparedNativePostgresPipeline, "controller")
    assert not hasattr(AsyncPreparedNativePostgresPipeline, "controller")


def test_typed_async_lifecycle_errors_are_public() -> None:
    assert pgviewkit.AsyncExecutionClosedError is not None
    assert pgviewkit.AsyncExecutionPool is not None
    assert pgviewkit.AsyncExecutionState is not None
    assert pgviewkit.AsyncExecutionTimeoutError is not None
