from __future__ import annotations

import time
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
from psycopg import Connection

from energy_pipeline.config import DatabaseSettings


def connect_with_retry(
    settings: DatabaseSettings,
    *,
    attempts: int = 30,
    delay_seconds: float = 1.0,
    autocommit: bool = False,
) -> Connection:
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            return psycopg.connect(
                **settings.connection_kwargs,
                autocommit=autocommit,
            )
        except psycopg.OperationalError as error:
            last_error = error
            if attempt < attempts:
                time.sleep(delay_seconds)
    raise RuntimeError(f"Database unavailable after {attempts} attempts") from last_error


@contextmanager
def database_connection(
    settings: DatabaseSettings,
    *,
    autocommit: bool = False,
) -> Iterator[Connection]:
    connection = connect_with_retry(settings, autocommit=autocommit)
    try:
        yield connection
    finally:
        connection.close()
