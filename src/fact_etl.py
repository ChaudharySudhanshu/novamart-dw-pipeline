"""Concrete Fact ETL pipeline inheriting from BaseETL (Phase 3 OOP).

SalesETL:
    - Extracts order line items joined with order headers from novamart_oltp.
    - Remaps duplicate customer_ids to their canonical surviving customer_id.
    - Cleans negative discounts (sets to 0.00 and logs warning) and caps any
      discount exceeding line subtotal so warehouse revenue stays non-negative.
    - Computes derived measure total_revenue using exact Decimal arithmetic.
    - Maps natural OLTP keys to novamart_dw surrogate keys.
    - Idempotently upserts into novamart_dw.fact_sales on unique order_item_id.
"""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
from typing import Any

from mysql.connector import Error as MySQLError

from src.base_etl import BaseETL
from src.db_manager import (
    DatabaseManager,
    ExtractionError,
    LoadError,
    TransformationError,
)


def _to_money(value: Any) -> Decimal:
    """Convert numeric DB value to 2-decimal-place Decimal."""
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


class SalesETL(BaseETL):
    """Transforms order line items and loads novamart_dw.fact_sales."""

    def __init__(
        self,
        db_manager: DatabaseManager,
        customer_id_remap: dict[int, int] | None = None,
    ) -> None:
        super().__init__(db_manager, pipeline_name="SalesETL")
        self.customer_id_remap = customer_id_remap or {}

    def _load_surrogate_lookups(
        self,
    ) -> tuple[dict[int, int], dict[int, int], dict[int, int], set[int]]:
        """Fetch natural-key -> surrogate-key maps from novamart_dw."""
        try:
            with self.db_manager.get_cursor("dw") as cursor:
                cursor.execute("SELECT customer_id, customer_key FROM dim_customer WHERE is_current = 1")
                customer_map = {int(nat): int(sur) for nat, sur in cursor.fetchall()}

                cursor.execute("SELECT product_id, product_key FROM dim_product")
                product_map = {int(nat): int(sur) for nat, sur in cursor.fetchall()}

                cursor.execute("SELECT store_id, store_key FROM dim_store")
                store_map = {int(nat): int(sur) for nat, sur in cursor.fetchall()}

                cursor.execute("SELECT date_key FROM dim_date")
                valid_dates = {int(row[0]) for row in cursor.fetchall()}

            return customer_map, product_map, store_map, valid_dates
        except MySQLError as exc:
            raise ExtractionError(f"Failed loading surrogate key lookups from DW: {exc}") from exc

    def extract(self) -> list[dict[str, Any]]:
        sql = """
            SELECT
                oi.order_item_id,
                oi.order_id,
                o.customer_id,
                o.store_id,
                oi.product_id,
                o.order_date,
                o.order_channel,
                o.order_status,
                oi.quantity,
                oi.unit_price,
                oi.discount_amount
            FROM order_items oi
            INNER JOIN orders o
                ON oi.order_id = o.order_id
            ORDER BY oi.order_item_id ASC
        """
        try:
            with self.db_manager.get_cursor("oltp", dictionary=True) as cursor:
                cursor.execute(sql)
                return cursor.fetchall()
        except MySQLError as exc:
            raise ExtractionError(f"Failed extracting order_items/orders: {exc}") from exc

    def transform(self, raw_data: list[dict[str, Any]]) -> list[tuple]:
        customer_map, product_map, store_map, valid_dates = self._load_surrogate_lookups()
        rows: list[tuple] = []
        negative_discounts_fixed = 0
        remapped_customers = 0

        try:
            for rec in raw_data:
                order_item_id = int(rec["order_item_id"])
                order_id = int(rec["order_id"])
                raw_customer_id = int(rec["customer_id"])
                canonical_customer_id = self.customer_id_remap.get(raw_customer_id, raw_customer_id)
                if canonical_customer_id != raw_customer_id:
                    remapped_customers += 1

                product_id = int(rec["product_id"])
                store_id = int(rec["store_id"])
                date_key = int(rec["order_date"].strftime("%Y%m%d"))

                # Resolve surrogate keys
                if date_key not in valid_dates:
                    raise TransformationError(
                        f"date_key {date_key} for order_item_id={order_item_id} missing from dim_date."
                    )
                customer_key = customer_map.get(canonical_customer_id)
                if customer_key is None:
                    raise TransformationError(
                        f"customer_id={canonical_customer_id} for order_item_id={order_item_id} "
                        "missing from dim_customer."
                    )
                product_key = product_map.get(product_id)
                if product_key is None:
                    raise TransformationError(
                        f"product_id={product_id} for order_item_id={order_item_id} missing from dim_product."
                    )
                store_key = store_map.get(store_id)
                if store_key is None:
                    raise TransformationError(
                        f"store_id={store_id} for order_item_id={order_item_id} missing from dim_store."
                    )

                quantity = int(rec["quantity"])
                unit_price = _to_money(rec["unit_price"])
                discount_amount = _to_money(rec["discount_amount"])
                line_subtotal = _to_money(unit_price * quantity)

                was_cleaned = False
                if discount_amount < Decimal("0.00"):
                    self.logger.warning(
                        "[%s] Negative discount %s on order_item_id=%d -> clamped to 0.00",
                        self.pipeline_name,
                        discount_amount,
                        order_item_id,
                    )
                    discount_amount = Decimal("0.00")
                    negative_discounts_fixed += 1
                    was_cleaned = True
                elif discount_amount > line_subtotal:
                    self.logger.warning(
                        "[%s] Discount %s exceeds subtotal %s on order_item_id=%d -> capped to subtotal",
                        self.pipeline_name,
                        discount_amount,
                        line_subtotal,
                        order_item_id,
                    )
                    discount_amount = line_subtotal
                    was_cleaned = True

                if was_cleaned:
                    self._record_cleaned(1)

                total_revenue = _to_money(line_subtotal - discount_amount)

                rows.append(
                    (
                        order_id,
                        order_item_id,
                        date_key,
                        customer_key,
                        product_key,
                        store_key,
                        rec["order_channel"],
                        rec["order_status"],
                        quantity,
                        unit_price,
                        discount_amount,
                        total_revenue,
                    )
                )

            self.logger.info(
                "[%s] Transform breakdown: negative_discounts_fixed=%d, duplicate_customer_orders_remapped=%d",
                self.pipeline_name,
                negative_discounts_fixed,
                remapped_customers,
            )
            return rows
        except TransformationError:
            raise
        except Exception as exc:
            raise TransformationError(f"Failed transforming sales facts: {exc}") from exc

    def load(self, transformed_data: list[tuple]) -> int:
        if not transformed_data:
            return 0
        sql = """
            INSERT INTO fact_sales (
                order_id, order_item_id, date_key, customer_key, product_key, store_key,
                order_channel, order_status, quantity_sold, unit_price,
                discount_amount, total_revenue
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                date_key        = VALUES(date_key),
                customer_key    = VALUES(customer_key),
                product_key     = VALUES(product_key),
                store_key       = VALUES(store_key),
                order_channel   = VALUES(order_channel),
                order_status    = VALUES(order_status),
                quantity_sold   = VALUES(quantity_sold),
                unit_price      = VALUES(unit_price),
                discount_amount = VALUES(discount_amount),
                total_revenue   = VALUES(total_revenue)
        """
        try:
            with self.db_manager.get_cursor("dw", commit=True) as cursor:
                cursor.executemany(sql, transformed_data)
            return len(transformed_data)
        except MySQLError as exc:
            raise LoadError(f"Failed loading fact_sales: {exc}") from exc
