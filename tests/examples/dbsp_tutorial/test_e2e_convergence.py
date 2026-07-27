from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from tests.e2e.test_dbsp_tutorial import _await_safe_rows


class _SnapshotService:
    def __init__(self, snapshots: list[list[dict[str, Any]]]) -> None:
        self.snapshots = snapshots
        self.calls = 0

    async def snapshot(
        self,
        _view_name: str,
        *,
        limit: int,
        cursor: str | None,
    ) -> SimpleNamespace:
        assert limit == 1_000
        assert cursor is None
        index = min(self.calls, len(self.snapshots) - 1)
        self.calls += 1
        return SimpleNamespace(rows=self.snapshots[index], next_cursor=None)


def _prepared(snapshots: list[list[dict[str, Any]]]) -> SimpleNamespace:
    return SimpleNamespace(service=_SnapshotService(snapshots))


async def test_convergence_accepts_one_exact_causal_snapshot() -> None:
    expected = [{"metric_id": 1, "record_count": 500}]
    prepared = _prepared(
        [
            expected,
            [{"metric_id": 1, "record_count": 0}],
        ]
    )

    observed = await _await_safe_rows(
        prepared,
        "t02_record_count",
        expected,
        keys=("metric_id",),
        timeout_seconds=0.05,
        context="tutorial9 step=1 input_total=500 phase=count",
    )

    assert observed == expected
    assert prepared.service.calls == 1


async def test_convergence_reports_same_cardinality_value_mismatch() -> None:
    expected = [{"metric_id": 1, "record_count": 500}]
    observed = [{"metric_id": 1, "record_count": 0}]

    with pytest.raises(AssertionError) as raised:
        await _await_safe_rows(
            _prepared([observed]),
            "t02_record_count",
            expected,
            keys=("metric_id",),
            timeout_seconds=0.01,
            context="tutorial9 step=1 input_total=500 phase=count",
        )

    message = str(raised.value)
    assert "tutorial9 step=1 input_total=500 phase=count" in message
    assert '"expected_count": 1' in message
    assert '"observed_count": 1' in message
    assert '"record_count": 500' in message
    assert '"record_count": 0' in message
