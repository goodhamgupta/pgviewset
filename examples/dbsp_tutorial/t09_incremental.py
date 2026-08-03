"""Tutorial 9: load 500-row transactions and observe Top-3 signed deltas."""

from __future__ import annotations

from collections.abc import Iterator, Sequence

from .constants import BATCH_SIZE
from .domain import IncrementalStep, SignedTopMonth, TopMonth, Vaccination
from .oracle import batches, signed_top_three_diff, tutorial_9
from .source import AsyncConnectable, insert_vaccination_rows_async
from .t07_topk import VIEW_NAME as TOP_THREE_VIEW_NAME


def iter_input_batches(
    rows: Sequence[Vaccination],
    *,
    batch_size: int = BATCH_SIZE,
) -> Iterator[tuple[Vaccination, ...]]:
    """Yield source-ordered batches; the default sizes are 7 batches of 500, then 461."""

    return batches(rows, batch_size=batch_size)


async def insert_input_batch_async(
    connectable: AsyncConnectable,
    batch: Sequence[Vaccination],
) -> None:
    """Commit one source batch through SQLAlchemy's native async API."""

    await insert_vaccination_rows_async(connectable, batch)


def snapshot_diff(
    previous: Sequence[TopMonth],
    current: Sequence[TopMonth],
) -> tuple[SignedTopMonth, ...]:
    """Return the signed Z-set delta between two independently read snapshots."""

    return signed_top_three_diff(previous, current)


def reference_steps(
    rows: Sequence[Vaccination],
    *,
    batch_size: int = BATCH_SIZE,
) -> tuple[IncrementalStep, ...]:
    return tutorial_9(rows, batch_size=batch_size)


__all__ = [
    "BATCH_SIZE",
    "TOP_THREE_VIEW_NAME",
    "insert_input_batch_async",
    "iter_input_batches",
    "reference_steps",
    "snapshot_diff",
]
