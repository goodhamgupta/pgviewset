from __future__ import annotations

import os
import shutil
import socket
import subprocess
from collections.abc import Iterator
from pathlib import Path

import pytest
import sqlalchemy as sa


def _executable(name: str) -> str | None:
    for prefix in (
        Path("/opt/homebrew/opt/postgresql@18/bin"),
        Path("/opt/homebrew/opt/postgresql@17/bin"),
        Path("/usr/local/opt/postgresql@18/bin"),
        Path("/usr/local/opt/postgresql@17/bin"),
    ):
        candidate = prefix / name
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    return shutil.which(name)


def _unused_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def _sqlalchemy_url(value: str) -> str:
    if value.startswith("postgres://"):
        return "postgresql+psycopg://" + value.removeprefix("postgres://")
    if value.startswith("postgresql://"):
        return "postgresql+psycopg://" + value.removeprefix("postgresql://")
    return value


@pytest.fixture(scope="session")
def postgres_database_url(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    """Use an explicit server or launch an isolated, disposable local cluster."""

    configured = os.environ.get("PGVIEWKIT_TEST_DATABASE_URL")
    if configured:
        yield _sqlalchemy_url(configured)
        return

    initdb = _executable("initdb")
    pg_ctl = _executable("pg_ctl")
    postgres = _executable("postgres")
    if initdb is None or pg_ctl is None or postgres is None:
        pytest.skip("set PGVIEWKIT_TEST_DATABASE_URL or install PostgreSQL server executables")

    cluster_root = tmp_path_factory.mktemp("pgviewkit-postgres")
    data_directory = cluster_root / "data"
    log_path = cluster_root / "postgres.log"
    port = _unused_port()
    initialized = subprocess.run(
        [
            initdb,
            "-D",
            str(data_directory),
            "--auth=trust",
            "--username=postgres",
            "--no-locale",
            "--encoding=UTF8",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    if initialized.returncode != 0:
        pytest.fail(f"initdb failed: {initialized.stderr.strip()}")

    options = (
        f"-F -h 127.0.0.1 -p {port} "
        "-c wal_level=logical "
        "-c max_replication_slots=10 "
        "-c max_wal_senders=10"
    )
    started = subprocess.run(
        [
            pg_ctl,
            "-D",
            str(data_directory),
            "-l",
            str(log_path),
            "-p",
            postgres,
            "-o",
            options,
            "-w",
            "start",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    if started.returncode != 0:
        log = log_path.read_text() if log_path.exists() else started.stderr
        pytest.fail(f"temporary PostgreSQL failed to start: {log.strip()}")

    try:
        yield f"postgresql+psycopg://postgres@127.0.0.1:{port}/postgres"
    finally:
        subprocess.run(
            [
                pg_ctl,
                "-D",
                str(data_directory),
                "-p",
                postgres,
                "-m",
                "fast",
                "-w",
                "stop",
            ],
            check=False,
            capture_output=True,
            text=True,
        )


@pytest.fixture(scope="session")
def postgres_engine(postgres_database_url: str) -> Iterator[sa.Engine]:
    engine = sa.create_engine(postgres_database_url, pool_pre_ping=True)
    try:
        with engine.connect() as connection:
            connection.exec_driver_sql("SELECT 1")
        yield engine
    finally:
        engine.dispose()
