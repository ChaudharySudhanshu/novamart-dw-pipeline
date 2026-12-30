"""Concrete Dimension ETL pipelines inheriting from BaseETL (Phase 3 OOP).

Classes:
    - DateDimETL  : Ensures dim_date covers 2024-01-01..2026-12-31 (pandas.date_range).
    - StoreETL    : Cleans & upserts store attributes into dim_store.
    - ProductETL  : Denormalizes product + category hierarchy into dim_product.
    - CustomerETL : Cleans NULL emails, trims/Title Cases names, deduplicates
                    customers, and applies SCD Type 2 versioning in dim_customer.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Any

import pandas as pd
from mysql.connector import Error as MySQLError

from src.base_etl import BaseETL
from src.db_manager import (
    DatabaseManager,
    ExtractionError,
    LoadError,
    TransformationError,
)

DEFAULT_UNKNOWN_EMAIL = "unknown@novamart.local"
WHITESPACE_RE = re.compile(r"\s+")


def clean_text(value: str | None, *, title_case: bool = True) -> tuple[str, bool]:
    """Trim whitespace, collapse internal spaces, and optionally apply Title Case.

    Returns:
        (cleaned_value, was_modified)
    """
    if value is None:
        return "", False
    original = str(value)
    normalized = WHITESPACE_RE.sub(" ", original.strip())
    if title_case:
        normalized = normalized.title()
    return normalized, (normalized != original)


def clean_email(value: str | None) -> tuple[str, bool]:
    """Replace NULL/blank emails with placeholder and normalize casing/spaces.

    Returns:
        (cleaned_email, was_modified)
    """
    if value is None or str(value).strip() == "":
        return DEFAULT_UNKNOWN_EMAIL, True
    original = str(value)
    normalized = original.strip().lower()
    return normalized, (normalized != original)


# ---------------------------------------------------------------------------
# 1. Dim_Date ETL (idempotent calendar population via pandas.date_range)
# ---------------------------------------------------------------------------
class DateDimETL(BaseETL):
    """Populates novamart_dw.dim_date using pandas.date_range()."""

    def __init__(
        self,
        db_manager: DatabaseManager,
        start_date: str = "2024-01-01",
        end_date: str = "2026-12-31",
    ) -> None:
        super().__init__(db_manager, pipeline_name="DateDimETL")
        self.start_date = start_date
        self.end_date = end_date

    def extract(self) -> list[date]:
        """Generate calendar dates across the configured window."""
        try:
            date_index = pd.date_range(start=self.start_date, end=self.end_date, freq="D")
            return [ts.date() for ts in date_index]
        except Exception as exc:
            raise ExtractionError(f"Failed generating calendar date range: {exc}") from exc

    def transform(self, raw_data: list[date]) -> list[tuple]:
        """Convert each calendar date into a dim_date tuple."""
        try:
            rows: list[tuple] = []
            for dt in raw_data:
                date_key = int(dt.strftime("%Y%m%d"))
                quarter = ((dt.month - 1) // 3) + 1
                is_weekend = 1 if dt.weekday() >= 5 else 0  # Mon=0 .. Sun=6
                rows.append(
                    (
                        date_key,
                        dt,
                        dt.day,
                        dt.strftime("%A"),
                        dt.month,
                        dt.strftime("%B"),
                        quarter,
                        dt.year,
                        is_weekend,
                    )
                )
            return rows
        except Exception as exc:
            raise TransformationError(f"Failed transforming dim_date rows: {exc}") from exc

    def load(self, transformed_data: list[tuple]) -> int:
        """Idempotently insert calendar rows with INSERT IGNORE."""
        if not transformed_data:
            return 0
        sql = """
            INSERT IGNORE INTO dim_date (
                date_key, full_date, day, day_name, month, month_name,
                quarter, year, is_weekend
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        try:
            with self.db_manager.get_cursor("dw", commit=True) as cursor:
                cursor.executemany(sql, transformed_data)
                inserted = cursor.rowcount
            self.logger.info(
                "[%s] Inserted %d new date rows (%d already existed).",
                self.pipeline_name,
                inserted,
                len(transformed_data) - inserted,
            )
            return inserted
        except MySQLError as exc:
            raise LoadError(f"Failed loading dim_date: {exc}") from exc


# ---------------------------------------------------------------------------
# 2. Dim_Store ETL
# ---------------------------------------------------------------------------
class StoreETL(BaseETL):
    """Extracts stores from novamart_oltp and upserts into novamart_dw.dim_store."""

    def __init__(self, db_manager: DatabaseManager) -> None:
        super().__init__(db_manager, pipeline_name="StoreETL")

    def extract(self) -> list[dict[str, Any]]:
        sql = """
            SELECT store_id, store_name, city, state, region,
                   store_type, manager_name, opened_date
            FROM stores
            ORDER BY store_id ASC
        """
        try:
            with self.db_manager.get_cursor("oltp", dictionary=True) as cursor:
                cursor.execute(sql)
                return cursor.fetchall()
        except MySQLError as exc:
            raise ExtractionError(f"Failed extracting stores: {exc}") from exc

    def transform(self, raw_data: list[dict[str, Any]]) -> list[tuple]:
        try:
            rows: list[tuple] = []
            for rec in raw_data:
                store_name, c1 = clean_text(rec["store_name"], title_case=False)
                city, c2 = clean_text(rec["city"], title_case=True)
                state, c3 = clean_text(rec["state"], title_case=True)
                region, c4 = clean_text(rec["region"], title_case=True)
                store_type, c5 = clean_text(rec["store_type"], title_case=True)
                manager_name, c6 = clean_text(rec["manager_name"], title_case=True)

                if any((c1, c2, c3, c4, c5, c6)):
                    self._record_cleaned(1)

                rows.append(
                    (
                        rec["store_id"],
                        store_name,
                        city,
                        state,
                        region,
                        store_type,
                        manager_name,
                        rec["opened_date"],
                    )
                )
            return rows
        except Exception as exc:
            raise TransformationError(f"Failed transforming stores: {exc}") from exc

    def load(self, transformed_data: list[tuple]) -> int:
        if not transformed_data:
            return 0
        sql = """
            INSERT INTO dim_store (
                store_id, store_name, city, state, region,
                store_type, manager_name, opened_date
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                store_name   = VALUES(store_name),
                city         = VALUES(city),
                state        = VALUES(state),
                region       = VALUES(region),
                store_type   = VALUES(store_type),
                manager_name = VALUES(manager_name),
                opened_date  = VALUES(opened_date)
        """
        try:
            with self.db_manager.get_cursor("dw", commit=True) as cursor:
                cursor.executemany(sql, transformed_data)
            return len(transformed_data)
        except MySQLError as exc:
            raise LoadError(f"Failed loading dim_store: {exc}") from exc


# ---------------------------------------------------------------------------
# 3. Dim_Product ETL (denormalizes product + category hierarchy)
# ---------------------------------------------------------------------------
class ProductETL(BaseETL):
    """Denormalizes products + categories and upserts into dim_product."""

    def __init__(self, db_manager: DatabaseManager) -> None:
        super().__init__(db_manager, pipeline_name="ProductETL")

    def extract(self) -> list[dict[str, Any]]:
        sql = """
            SELECT
                p.product_id,
                p.sku,
                p.product_name,
                c.category_name,
                parent_c.category_name AS parent_category_name,
                c.description          AS category_description,
                p.unit_price,
                p.cost_price,
                p.is_active
            FROM products p
            INNER JOIN categories c
                ON p.category_id = c.category_id
            LEFT JOIN categories parent_c
                ON c.parent_category_id = parent_c.category_id
            ORDER BY p.product_id ASC
        """
        try:
            with self.db_manager.get_cursor("oltp", dictionary=True) as cursor:
                cursor.execute(sql)
                return cursor.fetchall()
        except MySQLError as exc:
            raise ExtractionError(f"Failed extracting products/categories: {exc}") from exc

    def transform(self, raw_data: list[dict[str, Any]]) -> list[tuple]:
        try:
            rows: list[tuple] = []
            for rec in raw_data:
                product_name, name_dirty = clean_text(rec["product_name"], title_case=True)
                sku, sku_dirty = clean_text(rec["sku"], title_case=False)
                sku = sku.upper()
                category_name, cat_dirty = clean_text(rec["category_name"], title_case=False)
                parent_name = (
                    clean_text(rec["parent_category_name"], title_case=False)[0]
                    if rec["parent_category_name"]
                    else None
                )

                if name_dirty or sku_dirty or cat_dirty:
                    self._record_cleaned(1)

                rows.append(
                    (
                        rec["product_id"],
                        sku,
                        product_name,
                        category_name,
                        parent_name,
                        rec["category_description"],
                        rec["unit_price"],
                        rec["cost_price"],
                        rec["is_active"],
                    )
                )
            return rows
        except Exception as exc:
            raise TransformationError(f"Failed transforming products: {exc}") from exc

    def load(self, transformed_data: list[tuple]) -> int:
        if not transformed_data:
            return 0
        sql = """
            INSERT INTO dim_product (
                product_id, sku, product_name, category_name,
                parent_category_name, category_description,
                unit_price, cost_price, is_active
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                sku                  = VALUES(sku),
                product_name         = VALUES(product_name),
                category_name        = VALUES(category_name),
                parent_category_name = VALUES(parent_category_name),
                category_description = VALUES(category_description),
                unit_price           = VALUES(unit_price),
                cost_price           = VALUES(cost_price),
                is_active            = VALUES(is_active)
        """
        try:
            with self.db_manager.get_cursor("dw", commit=True) as cursor:
                cursor.executemany(sql, transformed_data)
            return len(transformed_data)
        except MySQLError as exc:
            raise LoadError(f"Failed loading dim_product: {exc}") from exc


# ---------------------------------------------------------------------------
# 4. Dim_Customer ETL (cleansing + deduplication + SCD Type 2)
# ---------------------------------------------------------------------------
class CustomerETL(BaseETL):
    """Cleans, deduplicates, and loads customers using SCD Type 2 history."""

    def __init__(self, db_manager: DatabaseManager) -> None:
        super().__init__(db_manager, pipeline_name="CustomerETL")
        # Maps dropped duplicate customer_id -> surviving canonical customer_id
        # so SalesETL never loses orders attached to duplicate customer rows.
        self.duplicate_id_map: dict[int, int] = {}

    def extract(self) -> list[dict[str, Any]]:
        sql = """
            SELECT customer_id, full_name, email, city, loyalty_tier, signup_date
            FROM customers
            ORDER BY customer_id ASC
        """
        try:
            with self.db_manager.get_cursor("oltp", dictionary=True) as cursor:
                cursor.execute(sql)
                return cursor.fetchall()
        except MySQLError as exc:
            raise ExtractionError(f"Failed extracting customers: {exc}") from exc

    def transform(self, raw_data: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Standardize names/cities, impute missing emails, and deduplicate."""
        self.duplicate_id_map = {}
        seen_identities: dict[tuple[str, str], int] = {}
        cleansed: list[dict[str, Any]] = []
        null_emails_fixed = 0
        names_fixed = 0

        try:
            for rec in raw_data:
                cust_id = int(rec["customer_id"])
                full_name, name_dirty = clean_text(rec["full_name"], title_case=True)
                raw_email = rec["email"]
                email, email_dirty = clean_email(raw_email)
                city, city_dirty = clean_text(rec["city"], title_case=True)
                loyalty_tier, tier_dirty = clean_text(rec["loyalty_tier"], title_case=True)

                if raw_email is None or str(raw_email).strip() == "":
                    null_emails_fixed += 1
                if name_dirty:
                    names_fixed += 1
                if any((name_dirty, email_dirty, city_dirty, tier_dirty)):
                    self._record_cleaned(1)

                # Deduplicate on (email, full_name) for real email addresses
                if email != DEFAULT_UNKNOWN_EMAIL:
                    identity_key = (email, full_name.lower())
                    if identity_key in seen_identities:
                        canonical_id = seen_identities[identity_key]
                        self.duplicate_id_map[cust_id] = canonical_id
                        self._record_rejected(1)
                        self.logger.info(
                            "[%s] Deduplicated customer_id=%d -> canonical customer_id=%d (%s)",
                            self.pipeline_name,
                            cust_id,
                            canonical_id,
                            email,
                        )
                        continue
                    seen_identities[identity_key] = cust_id

                cleansed.append(
                    {
                        "customer_id": cust_id,
                        "full_name": full_name,
                        "email": email,
                        "city": city,
                        "loyalty_tier": loyalty_tier,
                        "signup_date": rec["signup_date"],
                    }
                )

            self.logger.info(
                "[%s] Cleansing breakdown: null_emails_imputed=%d, names_standardized=%d, duplicates_merged=%d",
                self.pipeline_name,
                null_emails_fixed,
                names_fixed,
                len(self.duplicate_id_map),
            )
            return cleansed
        except Exception as exc:
            raise TransformationError(f"Failed transforming customers: {exc}") from exc

    def load(self, transformed_data: list[dict[str, Any]]) -> int:
        """Apply SCD Type 2 logic against novamart_dw.dim_customer."""
        if not transformed_data:
            return 0

        today = date.today()
        yesterday = today - timedelta(days=1)

        select_sql = """
            SELECT customer_key, customer_id, full_name, email, city,
                   loyalty_tier, effective_date
            FROM dim_customer
            WHERE is_current = 1
        """
        expire_sql = """
            UPDATE dim_customer
            SET end_date = %s, is_current = 0
            WHERE customer_key = %s
        """
        insert_sql = """
            INSERT INTO dim_customer (
                customer_id, full_name, email, city, loyalty_tier,
                signup_date, effective_date, end_date, is_current
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, NULL, 1)
        """

        inserted_new = 0
        versioned_scd2 = 0
        unchanged = 0

        try:
            with self.db_manager.get_cursor("dw", dictionary=True, commit=True) as cursor:
                cursor.execute(select_sql)
                active_rows = {int(row["customer_id"]): row for row in cursor.fetchall()}

                to_expire: list[tuple] = []
                to_insert: list[tuple] = []

                for rec in transformed_data:
                    cust_id = rec["customer_id"]
                    existing = active_rows.get(cust_id)

                    if existing is None:
                        to_insert.append(
                            (
                                cust_id,
                                rec["full_name"],
                                rec["email"],
                                rec["city"],
                                rec["loyalty_tier"],
                                rec["signup_date"],
                                today,
                            )
                        )
                        inserted_new += 1
                    else:
                        tracked_changed = (
                            existing["full_name"] != rec["full_name"]
                            or existing["email"] != rec["email"]
                            or existing["city"] != rec["city"]
                            or existing["loyalty_tier"] != rec["loyalty_tier"]
                        )
                        if tracked_changed:
                            eff_dt = existing["effective_date"]
                            end_dt = today if eff_dt and eff_dt >= today else yesterday
                            to_expire.append((end_dt, existing["customer_key"]))
                            to_insert.append(
                                (
                                    cust_id,
                                    rec["full_name"],
                                    rec["email"],
                                    rec["city"],
                                    rec["loyalty_tier"],
                                    rec["signup_date"],
                                    today,
                                )
                            )
                            versioned_scd2 += 1
                        else:
                            unchanged += 1

                if to_expire:
                    cursor.executemany(expire_sql, to_expire)
                if to_insert:
                    cursor.executemany(insert_sql, to_insert)

            self.logger.info(
                "[%s] SCD2 summary: new=%d, versioned_changes=%d, unchanged=%d",
                self.pipeline_name,
                inserted_new,
                versioned_scd2,
                unchanged,
            )
            return len(to_insert)
        except MySQLError as exc:
            raise LoadError(f"Failed loading dim_customer (SCD Type 2): {exc}") from exc
