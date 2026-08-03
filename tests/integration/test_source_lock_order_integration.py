from __future__ import annotations

import asyncio
import uuid
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from pgviewkit.async_postgres import AsyncPostgresDeploymentLedger
from pgviewkit.backend import BackendPipelineIdentity
from pgviewkit.controller import (
    ControllerOwnershipError,
    DeploymentOperationKind,
    DeploymentPhase,
    PostgresDeploymentLedger,
)
from pgviewkit.models import DeploymentResult, PipelineState, PipelineStatus
from pgviewkit.postgres import quote_postgres_identifier

pytestmark = pytest.mark.integration


def _seed_sync(
    ledger: PostgresDeploymentLedger,
    pipeline_name: str,
    source_id: int,
    manifest_hash: str,
) -> None:
    ledger.begin_transition(
        pipeline_name,
        DeploymentPhase.APPLYING,
        1,
        manifest_hash,
        target_postgres_pipeline_ids=(source_id,),
        operation_kind=DeploymentOperationKind.APPLY,
    )
    with ledger.admit(
        pipeline_name,
        1,
        manifest_hash,
        postgres_pipeline_ids=(source_id,),
    ) as admission:
        identity = BackendPipelineIdentity(str(uuid.uuid4()), 1)
        admission.record_backend_identity(identity)
        admission.record_terminal_result(
            DeploymentResult(
                pipeline_name=pipeline_name,
                operation_id=admission.operation_id,
                deployment_identity=manifest_hash,
                backend_pipeline_id=identity.pipeline_id,
                backend_pipeline_version=identity.pipeline_version,
                replaced=False,
                generation=1,
                status=PipelineStatus(
                    pipeline_name=pipeline_name,
                    state=PipelineState.STOPPED,
                ),
            )
        )


async def _seed_async(
    ledger: AsyncPostgresDeploymentLedger,
    pipeline_name: str,
    source_id: int,
    manifest_hash: str,
) -> None:
    await ledger.begin_transition(
        pipeline_name,
        DeploymentPhase.APPLYING,
        1,
        manifest_hash,
        target_postgres_pipeline_ids=(source_id,),
        operation_kind=DeploymentOperationKind.APPLY,
    )
    async with ledger.admit(
        pipeline_name,
        1,
        manifest_hash,
        postgres_pipeline_ids=(source_id,),
    ) as admission:
        identity = BackendPipelineIdentity(str(uuid.uuid4()), 1)
        admission.record_backend_identity(identity)
        admission.record_terminal_result(
            DeploymentResult(
                pipeline_name=pipeline_name,
                operation_id=admission.operation_id,
                deployment_identity=manifest_hash,
                backend_pipeline_id=identity.pipeline_id,
                backend_pipeline_version=identity.pipeline_version,
                replaced=False,
                generation=1,
                status=PipelineStatus(
                    pipeline_name=pipeline_name,
                    state=PipelineState.STOPPED,
                ),
            )
        )


def test_sync_cross_pipeline_source_swap_returns_two_conflicts_without_deadlock(
    postgres_engine: sa.Engine,
) -> None:
    schema = f"pgviewkit_lock_order_{uuid.uuid4().hex[:12]}"
    ledger = PostgresDeploymentLedger(postgres_engine, schema=schema)
    with postgres_engine.begin() as connection:
        for statement in ledger.setup_statements:
            connection.exec_driver_sql(statement)

    first_hash = "a" * 64
    second_hash = "b" * 64
    try:
        _seed_sync(ledger, "first", 11, first_hash)
        _seed_sync(ledger, "second", 22, second_hash)
        start = Barrier(2)

        def attempt(
            pipeline_name: str,
            source_id: int,
            target_id: int,
            source_hash: str,
            target_hash: str,
        ) -> BaseException | None:
            start.wait(timeout=5)
            try:
                ledger.begin_transition(
                    pipeline_name,
                    DeploymentPhase.APPLYING,
                    2,
                    target_hash,
                    source_generation=1,
                    source_manifest_hash=source_hash,
                    source_postgres_pipeline_ids=(source_id,),
                    target_postgres_pipeline_ids=(target_id,),
                    operation_kind=DeploymentOperationKind.APPLY,
                )
            except BaseException as exc:
                return exc
            return None

        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = (
                executor.submit(attempt, "first", 11, 22, first_hash, "c" * 64),
                executor.submit(attempt, "second", 22, 11, second_hash, "d" * 64),
            )
            errors = tuple(future.result(timeout=5) for future in futures)

        assert all(isinstance(error, ControllerOwnershipError) for error in errors), errors
        assert ledger.verify("first", 1, first_hash, postgres_pipeline_ids=(11,))
        assert ledger.verify("second", 1, second_hash, postgres_pipeline_ids=(22,))
    finally:
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(
                f"DROP SCHEMA IF EXISTS {quote_postgres_identifier(schema)} CASCADE"
            )


async def test_async_cross_pipeline_source_swap_returns_two_conflicts_without_deadlock(
    postgres_database_url: str,
) -> None:
    engine: AsyncEngine = create_async_engine(
        postgres_database_url,
        pool_size=2,
        max_overflow=0,
        pool_timeout=2,
    )
    schema = f"pgviewkit_async_lock_order_{uuid.uuid4().hex[:12]}"
    ledger = AsyncPostgresDeploymentLedger(engine, schema=schema)
    first_hash = "a" * 64
    second_hash = "b" * 64
    try:
        async with engine.begin() as connection:
            for statement in ledger.setup_statements:
                await connection.execute(sa.text(statement))
        await _seed_async(ledger, "first", 11, first_hash)
        await _seed_async(ledger, "second", 22, second_hash)
        start = asyncio.Barrier(2)

        async def attempt(
            pipeline_name: str,
            source_id: int,
            target_id: int,
            source_hash: str,
            target_hash: str,
        ) -> BaseException | None:
            await start.wait()
            try:
                await ledger.begin_transition(
                    pipeline_name,
                    DeploymentPhase.APPLYING,
                    2,
                    target_hash,
                    source_generation=1,
                    source_manifest_hash=source_hash,
                    source_postgres_pipeline_ids=(source_id,),
                    target_postgres_pipeline_ids=(target_id,),
                    operation_kind=DeploymentOperationKind.APPLY,
                )
            except BaseException as exc:
                return exc
            return None

        errors = await asyncio.wait_for(
            asyncio.gather(
                attempt("first", 11, 22, first_hash, "c" * 64),
                attempt("second", 22, 11, second_hash, "d" * 64),
            ),
            timeout=5,
        )
        assert all(isinstance(error, ControllerOwnershipError) for error in errors), errors
        assert await ledger.verify("first", 1, first_hash, postgres_pipeline_ids=(11,))
        assert await ledger.verify("second", 1, second_hash, postgres_pipeline_ids=(22,))
    finally:
        async with engine.begin() as connection:
            await connection.execute(
                sa.text(f"DROP SCHEMA IF EXISTS {quote_postgres_identifier(schema)} CASCADE")
            )
        await engine.dispose()
