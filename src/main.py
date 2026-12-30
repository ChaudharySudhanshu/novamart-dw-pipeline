"""Orchestrator entry point for the NovaMart Operational-to-Analytical ETL pipeline.

Execution order (respects Star Schema foreign key dependencies):
    1. DateDimETL   -> novamart_dw.dim_date
    2. StoreETL     -> novamart_dw.dim_store
    3. ProductETL   -> novamart_dw.dim_product
    4. CustomerETL  -> novamart_dw.dim_customer (SCD Type 2 + deduplication)
    5. SalesETL     -> novamart_dw.fact_sales   (remaps duplicate customer IDs)

Usage (from project root):
    python -m src.main
"""

from __future__ import annotations

import logging
import sys
import time

from src.base_etl import ETLMetrics, configure_logging
from src.db_manager import DatabaseManager, ETLException
from src.dimension_etl import CustomerETL, DateDimETL, ProductETL, StoreETL
from src.fact_etl import SalesETL


def print_run_summary(metrics_list: list[ETLMetrics], total_seconds: float, log_path) -> None:
    """Print a clean tabular summary of every ETL stage."""
    header = (
        f"{'Pipeline':<15} | {'Status':<7} | {'Extracted':>9} | {'Cleaned':>7} | "
        f"{'Loaded':>6} | {'Rejected':>8} | {'Errors':>6} | {'Time(s)':>7}"
    )
    divider = "-" * len(header)
    print("\n" + "=" * len(header))
    print("NovaMart ETL Pipeline Execution Summary")
    print("=" * len(header))
    print(header)
    print(divider)
    for m in metrics_list:
        print(
            f"{m.pipeline_name:<15} | {m.status:<7} | {m.rows_extracted:>9} | "
            f"{m.rows_cleaned:>7} | {m.rows_loaded:>6} | {m.rows_rejected:>8} | "
            f"{m.errors_encountered:>6} | {m.runtime_seconds:>7.3f}"
        )
    print(divider)
    print(f"Total Runtime : {total_seconds:.3f}s")
    print(f"Log File      : {log_path}")
    print("=" * len(header) + "\n")


def run_pipeline() -> int:
    """Execute the full OLTP -> OLAP ETL pipeline and return an exit code."""
    log_path = configure_logging()
    logger = logging.getLogger("novamart.etl.main")
    start = time.perf_counter()
    logger.info("=== NovaMart ETL Pipeline Run Started ===")

    db_manager: DatabaseManager | None = None
    all_metrics: list[ETLMetrics] = []

    try:
        db_manager = DatabaseManager()
        logger.info("Using %s", db_manager)

        # Fail fast if either database schema is unreachable
        db_manager.ping("oltp")
        db_manager.ping("dw")

        # 1-4. Dimension loads (in Star Schema dependency order)
        all_metrics.append(DateDimETL(db_manager).run())
        all_metrics.append(StoreETL(db_manager).run())
        all_metrics.append(ProductETL(db_manager).run())

        customer_etl = CustomerETL(db_manager)
        all_metrics.append(customer_etl.run())

        # 5. Fact load (reuses duplicate_id_map so zero orders become orphaned)
        sales_etl = SalesETL(
            db_manager,
            customer_id_remap=customer_etl.duplicate_id_map,
        )
        all_metrics.append(sales_etl.run())

        total_seconds = time.perf_counter() - start
        logger.info("=== NovaMart ETL Pipeline Run Completed Successfully in %.3fs ===", total_seconds)
        print_run_summary(all_metrics, total_seconds, log_path)
        return 0

    except ETLException as exc:
        total_seconds = time.perf_counter() - start
        logger.error("Pipeline aborted due to ETL error after %.3fs: %s", total_seconds, exc)
        print(f"\nETL Pipeline FAILED: {exc}\nSee log file: {log_path}\n", file=sys.stderr)
        return 1
    except Exception as exc:
        total_seconds = time.perf_counter() - start
        logger.exception("Pipeline aborted due to unexpected error after %.3fs: %s", total_seconds, exc)
        print(f"\nETL Pipeline FAILED (unexpected): {exc}\nSee log file: {log_path}\n", file=sys.stderr)
        return 1
    finally:
        if db_manager is not None:
            db_manager.close_all()


if __name__ == "__main__":
    raise SystemExit(run_pipeline())
