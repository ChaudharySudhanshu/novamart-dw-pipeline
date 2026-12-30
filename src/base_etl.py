"""Abstract base class and structured logging configuration for NovaMart ETL.

Demonstrates OOP Abstraction & Template Method Pattern:
    - `BaseETL` inherits from `abc.ABC` and enforces three abstract methods:
      `extract()`, `transform()`, and `load()`.
    - Its concrete `run()` method orchestrates execution, measures runtime,
      tracks row/error metrics, and writes structured logs to a `.log` file.
"""

from __future__ import annotations

import logging
import os
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from src.db_manager import DatabaseManager, ETLException

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


def configure_logging(log_file: str | Path | None = None, level: str | None = None) -> Path:
    """Configure root logging to write structured metrics to file and console.

    Idempotent: calling this multiple times will not attach duplicate handlers.
    """
    resolved_level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    raw_log_path = Path(log_file or os.getenv("LOG_FILE", "logs/etl_pipeline.log"))
    resolved_path = raw_log_path if raw_log_path.is_absolute() else PROJECT_ROOT / raw_log_path
    resolved_path.parent.mkdir(parents=True, exist_ok=True)

    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, resolved_level, logging.INFO))

    if not root_logger.handlers:
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )

        file_handler = logging.FileHandler(resolved_path, encoding="utf-8")
        file_handler.setFormatter(formatter)

        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)

        root_logger.addHandler(file_handler)
        root_logger.addHandler(console_handler)

    return resolved_path


@dataclass
class ETLMetrics:
    """Execution telemetry captured for every ETL job run."""

    pipeline_name: str
    rows_extracted: int = 0
    rows_cleaned: int = 0
    rows_loaded: int = 0
    rows_rejected: int = 0
    errors_encountered: int = 0
    runtime_seconds: float = 0.0
    status: str = "PENDING"

    def to_log_summary(self) -> str:
        """Render metrics in a concise, single-line structured format."""
        return (
            f"[{self.pipeline_name}] status={self.status} | "
            f"extracted={self.rows_extracted} | "
            f"cleaned={self.rows_cleaned} | "
            f"loaded={self.rows_loaded} | "
            f"rejected={self.rows_rejected} | "
            f"errors={self.errors_encountered} | "
            f"runtime={self.runtime_seconds:.3f}s"
        )


class BaseETL(ABC):
    """Abstract base class enforcing the Extract -> Transform -> Load contract."""

    def __init__(self, db_manager: DatabaseManager, pipeline_name: str | None = None) -> None:
        self.db_manager = db_manager
        self.pipeline_name = pipeline_name or self.__class__.__name__
        self.logger = logging.getLogger(f"novamart.etl.{self.pipeline_name}")
        self.metrics = ETLMetrics(pipeline_name=self.pipeline_name)

    def _reset_metrics(self) -> None:
        self.metrics = ETLMetrics(pipeline_name=self.pipeline_name)

    def _record_cleaned(self, count: int) -> None:
        """Increment count of rows modified/cleansed during transformation."""
        self.metrics.rows_cleaned += max(0, count)

    def _record_rejected(self, count: int) -> None:
        """Increment count of rows dropped/deduplicated/rejected."""
        self.metrics.rows_rejected += max(0, count)

    def _record_error(self, message: str) -> None:
        """Log an error and increment the run's error counter."""
        self.metrics.errors_encountered += 1
        self.logger.error("[%s] %s", self.pipeline_name, message)

    @abstractmethod
    def extract(self) -> Any:
        """Extract raw records from the source OLTP database."""

    @abstractmethod
    def transform(self, raw_data: Any) -> Any:
        """Cleanse, standardize, deduplicate, and reshape extracted records."""

    @abstractmethod
    def load(self, transformed_data: Any) -> int:
        """Load transformed records into the target OLAP Data Warehouse.

        Returns the number of rows inserted/updated in the warehouse.
        """

    def run(self) -> ETLMetrics:
        """Template method orchestrating extract -> transform -> load with logging."""
        self._reset_metrics()
        start_time = time.perf_counter()
        self.logger.info("[%s] Starting ETL job...", self.pipeline_name)

        try:
            raw_data = self.extract()
            self.metrics.rows_extracted = len(raw_data) if raw_data is not None else 0
            self.logger.info(
                "[%s] Extracted %d rows.", self.pipeline_name, self.metrics.rows_extracted
            )

            transformed_data = self.transform(raw_data)
            self.logger.info(
                "[%s] Transform complete (cleaned=%d, rejected/dedup=%d).",
                self.pipeline_name,
                self.metrics.rows_cleaned,
                self.metrics.rows_rejected,
            )

            loaded_count = self.load(transformed_data)
            self.metrics.rows_loaded = int(loaded_count)
            self.metrics.status = "SUCCESS"

        except ETLException as exc:
            self.metrics.errors_encountered += 1
            self.metrics.status = "FAILED"
            self.logger.exception("[%s] ETL error: %s", self.pipeline_name, exc)
            raise
        except Exception as exc:
            self.metrics.errors_encountered += 1
            self.metrics.status = "FAILED"
            self.logger.exception("[%s] Unexpected error: %s", self.pipeline_name, exc)
            raise
        finally:
            self.metrics.runtime_seconds = time.perf_counter() - start_time
            self.logger.info(self.metrics.to_log_summary())

        return self.metrics
