"""Async-first PostgreSQL source creation and fixture loading."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

import anyio
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from .constants import DEFAULT_FIXTURE_PATH
from .domain import Population, Vaccination
from .oracle import default_populations, read_vaccinations_csv
from .schema import metadata, populations, vaccinations

AsyncConnectable = AsyncEngine | AsyncConnection


async def read_fixture_async(
    path: Path = DEFAULT_FIXTURE_PATH,
) -> tuple[Vaccination, ...]:
    """Parse the CSV in a worker thread so request loops remain responsive."""

    return await anyio.to_thread.run_sync(read_vaccinations_csv, path)


@asynccontextmanager
async def _transaction(
    connectable: AsyncConnectable,
) -> AsyncIterator[AsyncConnection]:
    if isinstance(connectable, AsyncEngine):
        async with connectable.begin() as connection:
            yield connection
        return
    if not isinstance(connectable, AsyncConnection):
        raise TypeError("connectable must be a SQLAlchemy AsyncEngine or AsyncConnection")
    if connectable.in_transaction():
        yield connectable
    else:
        async with connectable.begin():
            yield connectable


async def create_source_tables_async(connectable: AsyncConnectable) -> None:
    """Create the two source tables without deleting or replacing existing data."""

    async with _transaction(connectable) as connection:
        await connection.run_sync(metadata.create_all)


async def insert_vaccination_rows_async(
    connectable: AsyncConnectable,
    rows: Sequence[Vaccination],
) -> None:
    if not rows:
        return
    values = [row.as_insert_values() for row in rows]
    async with _transaction(connectable) as connection:
        await connection.execute(sa.insert(vaccinations), values)


async def insert_population_rows_async(
    connectable: AsyncConnectable,
    rows: Sequence[Population],
) -> None:
    if not rows:
        return
    values = [row.as_insert_values() for row in rows]
    async with _transaction(connectable) as connection:
        await connection.execute(sa.insert(populations), values)


async def clear_source_rows_async(
    connectable: AsyncConnectable,
    *,
    destructive_acknowledged: Literal[True],
) -> None:
    """Delete only rows owned by these two example tables."""

    if destructive_acknowledged is not True:
        raise ValueError("destructive_acknowledged=True is required")
    async with _transaction(connectable) as connection:
        await connection.execute(sa.delete(vaccinations))
        await connection.execute(sa.delete(populations))


async def load_fixture_async(
    connectable: AsyncConnectable,
    *,
    path: Path = DEFAULT_FIXTURE_PATH,
    replace: bool = False,
    destructive_acknowledged: Literal[True] | None = None,
) -> tuple[Vaccination, ...]:
    """Create tables and load the pinned fixture and population relation.

    Loading is insert-only by default.  ``replace`` is useful only in a
    disposable integration database and requires an explicit acknowledgement.
    """

    rows = await read_fixture_async(path)
    await create_source_tables_async(connectable)
    if replace:
        if destructive_acknowledged is not True:
            raise ValueError("replace=True requires destructive_acknowledged=True")
        await clear_source_rows_async(
            connectable,
            destructive_acknowledged=True,
        )
    await insert_population_rows_async(connectable, default_populations())
    await insert_vaccination_rows_async(connectable, rows)
    return rows


__all__ = [
    "DEFAULT_FIXTURE_PATH",
    "AsyncConnectable",
    "clear_source_rows_async",
    "create_source_tables_async",
    "insert_population_rows_async",
    "insert_vaccination_rows_async",
    "load_fixture_async",
    "read_fixture_async",
]
