from __future__ import annotations

import pytest

from tests.e2e import test_chinook_cdc as e2e


class _SentinelResult:
    def __init__(self, value: object | None) -> None:
        self._value = value

    def scalar_one_or_none(self) -> object | None:
        return self._value


class _SentinelConnection:
    def __init__(self, value: object | None, *, fail: bool = False) -> None:
        self._value = value
        self._fail = fail

    def __enter__(self) -> _SentinelConnection:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def execute(self, statement: object, parameters: dict[str, str]) -> _SentinelResult:
        assert e2e.DATABASE_SENTINEL_RELATION in str(statement)
        assert parameters == {"sentinel_name": e2e.DATABASE_SENTINEL_NAME}
        if self._fail:
            raise RuntimeError("postgresql://user:secret@example.test/database")
        return _SentinelResult(self._value)


class _SentinelEngine:
    def __init__(self, value: object | None, *, fail: bool = False) -> None:
        self._value = value
        self._fail = fail
        self.connect_calls = 0
        self.begin_calls = 0

    def connect(self) -> _SentinelConnection:
        self.connect_calls += 1
        return _SentinelConnection(self._value, fail=self._fail)

    def begin(self) -> None:
        self.begin_calls += 1
        raise AssertionError("destructive transaction must not start")


def test_database_sentinel_accepts_exact_independently_stored_token() -> None:
    token = "test-only-sentinel-token"

    e2e._require_database_sentinel(_SentinelEngine(token), token)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("observed", "fail"),
    [
        (None, False),
        ("different-test-sentinel", False),
        (123, False),
        (None, True),
    ],
)
def test_database_sentinel_fails_closed_without_exposing_values(
    observed: object | None,
    fail: bool,
) -> None:
    secret = "expected-super-secret-sentinel"

    with pytest.raises(pytest.fail.Exception) as raised:
        e2e._require_database_sentinel(  # type: ignore[arg-type]
            _SentinelEngine(observed, fail=fail),
            secret,
        )

    message = str(raised.value)
    assert secret not in message
    assert "user:secret" not in message
    assert "missing or does not match" in message


def test_reset_checks_sentinel_before_opening_destructive_transaction() -> None:
    engine = _SentinelEngine("stored-sentinel-token")

    with pytest.raises(pytest.fail.Exception):
        e2e._reset_chinook(  # type: ignore[arg-type]
            engine,
            expected_database_sentinel="different-sentinel-token",
            destructive_database_ack=e2e.DESTRUCTIVE_DATABASE_ACK,
        )

    assert engine.connect_calls == 1
    assert engine.begin_calls == 0


def test_reset_requires_explicit_database_ack_before_reading_sentinel() -> None:
    engine = _SentinelEngine("stored-sentinel-token")

    with pytest.raises(pytest.fail.Exception):
        e2e._reset_chinook(  # type: ignore[arg-type]
            engine,
            expected_database_sentinel="stored-sentinel-token",
            destructive_database_ack="not-the-explicit-acknowledgement",
        )

    assert engine.connect_calls == 0
    assert engine.begin_calls == 0


@pytest.mark.parametrize(
    "url",
    [
        "postgresql://user:super-secret@",
        "postgresql://user:super-secret@example.test:not-a-port/database",
    ],
)
def test_tcp_endpoint_redacts_malformed_url(url: str) -> None:
    with pytest.raises(AssertionError) as raised:
        e2e._tcp_endpoint(url)

    assert "super-secret" not in str(raised.value)
    assert "redacted" in str(raised.value)
