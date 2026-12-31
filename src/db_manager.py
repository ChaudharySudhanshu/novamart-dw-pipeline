"""Database connection manager and custom exception hierarchy for NovaMart ETL.

Demonstrates OOP Encapsulation:
    - Database credentials are loaded from environment variables (.env) and kept
      in private attributes (never hardcoded or exposed in logs/__repr__).
    - Connection pool creation, cursor lifecycles, commits, and rollbacks are
      managed centrally through safe context managers.
"""

from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from pathlib import Path
from typing import Generator, Literal

from dotenv import load_dotenv
from mysql.connector import Error as MySQLError
from mysql.connector.pooling import MySQLConnectionPool, PooledMySQLConnection

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

TargetDB = Literal["oltp", "dw"]

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Custom Exception Hierarchy (Phase 3 - Error Handling requirement)
# ---------------------------------------------------------------------------
class ETLException(Exception):
    """Base exception for all NovaMart ETL pipeline errors."""


class DatabaseConnectionError(ETLException):
    """Raised when connecting to or communicating with MySQL fails."""


class ExtractionError(ETLException):
    """Raised when reading source records from novamart_oltp fails."""


class TransformationError(ETLException):
    """Raised when data cleansing, typing, or key-mapping logic fails."""


class LoadError(ETLException):
    """Raised when inserting/updating records in novamart_dw fails."""


# ---------------------------------------------------------------------------
# Encapsulated Database Manager
# ---------------------------------------------------------------------------
class DatabaseManager:
    """Manages MySQL connection pools, transactions, and cursor lifecycles."""

    def __init__(self, pool_size: int = 4) -> None:
        self.__host: str = os.getenv("DB_HOST", "localhost")
        self.__port: int = int(os.getenv("DB_PORT", "3306"))
        self.__user: str | None = os.getenv("DB_USER")
        self.__password: str = os.getenv("DB_PASSWORD", "")
        self.__oltp_db: str = os.getenv("OLTP_DB_NAME", "novamart_oltp")
        self.__dw_db: str = os.getenv("DW_DB_NAME", "novamart_dw")
        self.__pool_size: int = pool_size
        self.__pools: dict[str, MySQLConnectionPool] = {}

        if not self.__user:
            raise DatabaseConnectionError(
                "Missing DB_USER environment variable. Copy .env.example to .env and configure it."
            )

    def __repr__(self) -> str:
        """Safe representation that never leaks the database password."""
        return (
            f"DatabaseManager(host={self.__host!r}, port={self.__port}, "
            f"user={self.__user!r}, oltp={self.__oltp_db!r}, dw={self.__dw_db!r})"
        )

    @property
    def oltp_database(self) -> str:
        """Read-only name of the source OLTP schema."""
        return self.__oltp_db

    @property
    def dw_database(self) -> str:
        """Read-only name of the target OLAP Data Warehouse schema."""
        return self.__dw_db

    def _resolve_db_name(self, target: TargetDB) -> str:
        if target == "oltp":
            return self.__oltp_db
        if target == "dw":
            return self.__dw_db
        raise ValueError(f"Unsupported database target: {target!r}. Expected 'oltp' or 'dw'.")

    def _get_pool(self, target: TargetDB) -> MySQLConnectionPool:
        """Lazily initialize and cache a MySQL connection pool per schema."""
        if target not in self.__pools:
            db_name = self._resolve_db_name(target)
            try:
                self.__pools[target] = MySQLConnectionPool(
                    pool_name=f"novamart_{target}_pool",
                    pool_size=self.__pool_size,
                    pool_reset_session=True,
                    host=self.__host,
                    port=self.__port,
                    user=self.__user,
                    password=self.__password,
                    database=db_name,
                    autocommit=False,
                )
                logger.debug("Initialized connection pool for schema '%s'.", db_name)
            except MySQLError as exc:
                raise DatabaseConnectionError(
                    f"Failed to create connection pool for '{db_name}' on "
                    f"{self.__host}:{self.__port}: {exc}"
                ) from exc
        return self.__pools[target]

    @contextmanager
    def get_connection(self, target: TargetDB) -> Generator[PooledMySQLConnection, None, None]:
        """Yield a pooled connection and guarantee it is returned to the pool."""
        pool = self._get_pool(target)
        conn: PooledMySQLConnection | None = None
        try:
            conn = pool.get_connection()
            yield conn
        except MySQLError as exc:
            if conn is not None and conn.is_connected():
                conn.rollback()
            raise DatabaseConnectionError(
                f"MySQL connection error on target '{target}': {exc}"
            ) from exc
        finally:
            if conn is not None and conn.is_connected():
                conn.close()  # Returns connection cleanly to the pool

    @contextmanager
    def get_cursor(
        self,
        target: TargetDB,
        *,
        dictionary: bool = False,
        commit: bool = False,
    ) -> Generator:
        """Yield a managed cursor with automatic commit on success and rollback on error."""
        with self.get_connection(target) as conn:
            cursor = conn.cursor(dictionary=dictionary)
            try:
                yield cursor
                if commit:
                    conn.commit()
            except Exception:
                if conn.is_connected():
                    conn.rollback()
                raise
            finally:
                cursor.close()

    def ping(self, target: TargetDB) -> bool:
        """Verify connectivity to the requested database schema."""
        with self.get_cursor(target) as cursor:
            cursor.execute("SELECT 1")
            return cursor.fetchone()[0] == 1

    def close_all(self) -> None:
        """Release cached pool references cleanly at shutdown."""
        self.__pools.clear()
        logger.debug("Cleared all DatabaseManager pool references.")
