"""Synthetic OLTP data generator for NovaMart (Phase 1 / Section 3).

Generates deterministic, realistic retail data using fixed seeds (42) and
injects controlled data quality anomalies to validate Phase 3 ETL cleansing:
    - Customers.email:             ~8% NULL values
    - Customers.full_name:         ~10% inconsistent casing & whitespace
    - Products.product_name:       ~10% inconsistent casing & whitespace
    - Customers (duplicate rows):  ~3% duplicates (same email & name, new ID)
    - Order_Items.discount_amount: ~2% negative numeric values

Usage:
    python scripts/generate_data.py            # Generate & load into novamart_oltp
    python scripts/generate_data.py --dry-run  # Preview counts & anomalies without DB
"""

from __future__ import annotations

import argparse
import os
import random
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from dotenv import load_dotenv
from faker import Faker
import mysql.connector
from mysql.connector import Error as MySQLError

# ---------------------------------------------------------------------------
# Reproducibility: fixed seeds ensure identical datasets across test runs.
# ---------------------------------------------------------------------------
SEED = 42
random.seed(SEED)
fake = Faker()
Faker.seed(SEED)

# Load .env from project root regardless of current working directory
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# Target volumes (within PDF Section 3.2 recommended ranges)
NUM_STORES = 12          # Recommended: 10 - 15
NUM_PRODUCTS = 75        # Recommended: 50 - 100
NUM_CUSTOMERS = 250      # Recommended: 200 - 300 (+ ~3% duplicates)
NUM_ORDERS = 750         # Recommended: 500 - 1,000 (18-month span)

ORDER_START_DATE = date(2025, 1, 1)
ORDER_END_DATE = date(2026, 6, 30)  # 18 months covering weekdays & weekends

# Anomaly injection rates (PDF Section 3.3)
NULL_EMAIL_RATE = 0.08
DIRTY_TEXT_RATE = 0.10
DUPLICATE_CUSTOMER_RATE = 0.03
NEGATIVE_DISCOUNT_RATE = 0.02

# Curated catalog vocabulary for realistic product names
CATEGORY_PRODUCT_WORDS: dict[str, list[str]] = {
    "Electronics": ["Smart TV", "Bluetooth Speaker", "Laptop", "Tablet", "Monitor", "Headphones", "Webcam", "Router"],
    "Mobile Accessories": ["Phone Case", "USB-C Cable", "Power Bank", "Screen Protector", "Wireless Charger", "Car Mount"],
    "Apparel": ["Cotton T-Shirt", "Denim Jeans", "Running Jacket", "Hoodie", "Chino Pants", "Wool Sweater", "Sneakers"],
    "Home & Kitchen": ["Coffee Maker", "Air Fryer", "Blender", "Cookware Set", "Desk Lamp", "Ceramic Mug", "Vacuum"],
    "Groceries": ["Olive Oil", "Organic Honey", "Roasted Coffee", "Almond Butter", "Green Tea", "Basmati Rice", "Pasta"],
    "Sports": ["Tennis Racket", "Basketball", "Camping Tent", "Hiking Backpack", "Cricket Bat", "Water Bottle"],
    "Fitness Gear": ["Yoga Mat", "Dumbbell Set", "Resistance Band", "Jump Rope", "Foam Roller", "Kettlebell"],
    "Beauty": ["Face Serum", "Moisturizer", "Shampoo", "Sunscreen", "Perfume", "Lip Balm", "Hair Dryer"],
}

CATEGORY_PRICE_RANGES: dict[str, tuple[float, float]] = {
    "Electronics": (45.0, 1200.0),
    "Mobile Accessories": (8.0, 95.0),
    "Apparel": (15.0, 180.0),
    "Home & Kitchen": (12.0, 450.0),
    "Groceries": (5.0, 45.0),
    "Sports": (18.0, 380.0),
    "Fitness Gear": (10.0, 220.0),
    "Beauty": (7.0, 160.0),
}

ADJECTIVES = ["Nova", "Pro", "Classic", "Ultra", "Eco", "Prime", "Essential", "Compact", "Studio", "Apex"]
REGIONS = ["North", "South", "East", "West"]
STORE_TYPES = ["Flagship", "Express", "Online"]
LOYALTY_TIERS = ["Standard", "Silver", "Gold"]
CHANNELS = ["In-Store", "Online", "Mobile"]
PAYMENT_METHODS = ["Credit Card", "Debit Card", "Cash", "UPI", "Net Banking", "Wallet"]


def corrupt_casing_whitespace(value: str) -> str:
    """Inject inconsistent casing and leading/trailing whitespace."""
    style = random.choice(["lower", "upper", "mixed"])
    if style == "lower":
        styled = value.lower()
    elif style == "upper":
        styled = value.upper()
    else:
        styled = value.swapcase()
    left_pad = " " * random.randint(1, 3)
    right_pad = " " * random.randint(1, 3)
    return f"{left_pad}{styled}{right_pad}"


def random_date_between(start: date, end: date) -> date:
    """Return a random date strictly within [start, end]."""
    delta_days = (end - start).days
    return start + timedelta(days=random.randint(0, delta_days))


def generate_categories() -> tuple[list[tuple], list[tuple]]:
    """Return top-level categories and child sub-categories for hierarchy."""
    top_level = [
        ("Electronics", "Consumer electronics, audio, computing, and displays", None),
        ("Apparel", "Men's, women's, and seasonal retail clothing & footwear", None),
        ("Home & Kitchen", "Appliances, cookware, lighting, and home essentials", None),
        ("Groceries", "Packaged foods, pantry staples, and beverages", None),
        ("Sports", "Outdoor recreation, team sports, and travel gear", None),
        ("Beauty", "Skincare, haircare, fragrance, and personal grooming", None),
    ]
    sub_categories = [
        ("Mobile Accessories", "Chargers, cases, cables, and phone mounts", "Electronics"),
        ("Fitness Gear", "Home workout, yoga, and strength training equipment", "Sports"),
    ]
    return top_level, sub_categories


def generate_stores(n: int = NUM_STORES) -> list[tuple]:
    """Generate n stores evenly distributed across 4 regions and 3 store types."""
    stores: list[tuple] = []
    for idx in range(n):
        region = REGIONS[idx % len(REGIONS)]
        store_type = STORE_TYPES[idx % len(STORE_TYPES)]
        city = fake.city()
        state = fake.state()
        store_name = f"NovaMart {region} {store_type} #{idx + 1:02d}"
        manager_name = fake.name()
        opened_date = random_date_between(date(2018, 1, 1), date(2024, 6, 30))
        stores.append((store_name, city, state, region, store_type, manager_name, opened_date))
    return stores


def generate_products(
    category_map: dict[str, int], n: int = NUM_PRODUCTS
) -> tuple[list[tuple], int]:
    """Generate n products with ~10% casing/whitespace anomalies on product_name."""
    products: list[tuple] = []
    dirty_names = 0
    category_names = list(category_map.keys())

    for idx in range(1, n + 1):
        cat_name = category_names[(idx - 1) % len(category_names)]
        cat_id = category_map[cat_name]
        base_word = random.choice(CATEGORY_PRODUCT_WORDS[cat_name])
        adj = random.choice(ADJECTIVES)
        product_name = f"{adj} {base_word} {idx:02d}"

        if random.random() < DIRTY_TEXT_RATE:
            product_name = corrupt_casing_whitespace(product_name)
            dirty_names += 1

        sku_prefix = "".join(ch for ch in cat_name.upper() if ch.isalpha())[:3]
        sku = f"NM-{sku_prefix}-{idx:04d}"

        low, high = CATEGORY_PRICE_RANGES[cat_name]
        unit_price = round(Decimal(str(random.uniform(low, high))), 2)
        cost_ratio = Decimal(str(random.uniform(0.55, 0.80)))
        cost_price = round(unit_price * cost_ratio, 2)
        stock_qty = random.randint(10, 300)
        is_active = 1 if random.random() > 0.05 else 0

        products.append((sku, product_name, cat_id, unit_price, cost_price, stock_qty, is_active))

    return products, dirty_names


def generate_customers(n: int = NUM_CUSTOMERS) -> tuple[list[tuple], dict[str, int]]:
    """Generate customers with NULL emails (~8%), dirty names (~10%), and duplicates (~3%)."""
    customers: list[tuple] = []
    null_emails = 0
    dirty_names = 0

    for _ in range(n):
        full_name = fake.name()
        email: str | None = fake.email()

        if random.random() < DIRTY_TEXT_RATE:
            full_name = corrupt_casing_whitespace(full_name)
            dirty_names += 1

        if random.random() < NULL_EMAIL_RATE:
            email = None
            null_emails += 1

        phone = fake.phone_number()[:20]
        address = fake.street_address()
        city = fake.city()
        loyalty_tier = random.choices(LOYALTY_TIERS, weights=[0.55, 0.30, 0.15], k=1)[0]
        signup_date = random_date_between(date(2022, 1, 1), ORDER_END_DATE)

        customers.append((full_name, email, phone, address, city, loyalty_tier, signup_date))

    # Inject ~3% duplicate customer rows (same identity fields, new auto-increment ID in DB)
    num_duplicates = max(1, int(n * DUPLICATE_CUSTOMER_RATE))
    # Pick rows that have non-null emails so duplicates are clearly detectable on (email, name)
    email_present = [row for row in customers if row[1] is not None]
    duplicates = random.sample(email_present, k=min(num_duplicates, len(email_present)))
    customers.extend(duplicates)

    stats = {
        "null_emails": null_emails,
        "dirty_names": dirty_names,
        "duplicates_injected": len(duplicates),
    }
    return customers, stats


def generate_orders(
    customer_ids: list[int],
    store_types_by_id: dict[int, str],
    n: int = NUM_ORDERS,
) -> list[tuple]:
    """Generate orders across 18 months aligned with store channel."""
    store_ids = list(store_types_by_id.keys())
    orders: list[tuple] = []

    for _ in range(n):
        customer_id = random.choice(customer_ids)
        store_id = random.choice(store_ids)
        order_day = random_date_between(ORDER_START_DATE, ORDER_END_DATE)
        order_dt = datetime(
            order_day.year,
            order_day.month,
            order_day.day,
            random.randint(8, 21),
            random.randint(0, 59),
            random.randint(0, 59),
        )

        # Match order channel naturally with store type
        if store_types_by_id[store_id] == "Online":
            channel = random.choices(["Online", "Mobile"], weights=[0.65, 0.35], k=1)[0]
        else:
            channel = random.choices(CHANNELS, weights=[0.75, 0.15, 0.10], k=1)[0]

        order_status = random.choices(
            ["Completed", "Pending", "Cancelled", "Returned"],
            weights=[0.88, 0.04, 0.04, 0.04],
            k=1,
        )[0]
        payment_method = random.choice(PAYMENT_METHODS)

        orders.append((customer_id, store_id, order_dt, channel, order_status, payment_method))

    return orders


def generate_order_items(
    order_ids: list[int],
    product_prices_by_id: dict[int, Decimal],
) -> tuple[list[tuple], int]:
    """Generate 1-5 unique line items per order with ~2% negative discounts."""
    product_ids = list(product_prices_by_id.keys())
    items: list[tuple] = []
    negative_discounts = 0

    for order_id in order_ids:
        num_lines = random.randint(1, 5)
        chosen_products = random.sample(product_ids, k=num_lines)

        for product_id in chosen_products:
            quantity = random.randint(1, 10)
            unit_price = product_prices_by_id[product_id]
            line_subtotal = unit_price * quantity

            if random.random() < NEGATIVE_DISCOUNT_RATE:
                # Intentional anomaly: negative discount for Phase 3 ETL validation
                discount_amount = round(Decimal(str(-random.uniform(5.0, 50.0))), 2)
                negative_discounts += 1
            elif random.random() < 0.25:
                # Legitimate promotional discount (5% - 15% of line subtotal)
                pct = Decimal(str(random.uniform(0.05, 0.15)))
                discount_amount = round(line_subtotal * pct, 2)
            else:
                discount_amount = Decimal("0.00")

            items.append((order_id, product_id, quantity, unit_price, discount_amount))

    return items, negative_discounts


def print_summary(counts: dict[str, int], anomalies: dict[str, int], dry_run: bool) -> None:
    """Display row counts and injected anomaly totals."""
    mode = "DRY RUN (no database changes)" if dry_run else "LOADED INTO novamart_oltp"
    print("\n" + "=" * 60)
    print(f"NovaMart OLTP Data Generation Summary [{mode}]")
    print("=" * 60)
    for table, count in counts.items():
        print(f"  {table:<15}: {count:>5} rows")
    print("-" * 60)
    print("Injected Data Quality Anomalies:")
    for name, count in anomalies.items():
        print(f"  {name:<30}: {count:>4}")
    print("=" * 60 + "\n")


def get_db_connection():
    """Create a MySQL connection using credentials loaded from .env."""
    required = ["DB_HOST", "DB_USER", "OLTP_DB_NAME"]
    missing = [key for key in required if not os.getenv(key)]
    if missing:
        raise RuntimeError(
            f"Missing environment variable(s): {', '.join(missing)}. "
            "Copy .env.example to .env and fill in your MySQL credentials."
        )
    return mysql.connector.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "3306")),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD", ""),
        database=os.getenv("OLTP_DB_NAME", "novamart_oltp"),
    )


def clear_tables(cursor) -> None:
    """Truncate tables in child-to-parent order so re-runs stay reproducible."""
    cursor.execute("SET FOREIGN_KEY_CHECKS = 0")
    for table in ("order_items", "orders", "customers", "products", "stores", "categories"):
        cursor.execute(f"TRUNCATE TABLE {table}")
    cursor.execute("SET FOREIGN_KEY_CHECKS = 1")


def run_dry() -> None:
    """Simulate full generation in memory and print summary stats."""
    top_cats, sub_cats = generate_categories()
    cat_map = {name: idx for idx, (name, _, _) in enumerate(top_cats + sub_cats, start=1)}
    stores = generate_stores()
    store_types = {idx: row[4] for idx, row in enumerate(stores, start=1)}
    products, dirty_products = generate_products(cat_map)
    product_prices = {idx: row[3] for idx, row in enumerate(products, start=1)}
    customers, cust_stats = generate_customers()
    orders = generate_orders(list(range(1, len(customers) + 1)), store_types)
    order_items, neg_discounts = generate_order_items(
        list(range(1, len(orders) + 1)), product_prices
    )

    counts = {
        "categories": len(top_cats) + len(sub_cats),
        "stores": len(stores),
        "products": len(products),
        "customers": len(customers),
        "orders": len(orders),
        "order_items": len(order_items),
    }
    anomalies = {
        "customers.email IS NULL": cust_stats["null_emails"],
        "customers.full_name dirty": cust_stats["dirty_names"],
        "customers duplicates": cust_stats["duplicates_injected"],
        "products.product_name dirty": dirty_products,
        "order_items negative discount": neg_discounts,
    }
    print_summary(counts, anomalies, dry_run=True)


def run_seed() -> None:
    """Generate and batch-insert synthetic data into novamart_oltp."""
    conn = None
    cursor = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        # Clear existing rows so repeated runs produce the exact same seed dataset
        clear_tables(cursor)

        # 1. Categories (top-level first, then sub-categories referencing parent IDs)
        top_cats, sub_cats = generate_categories()
        cursor.executemany(
            "INSERT INTO categories (category_name, description, parent_category_id) "
            "VALUES (%s, %s, %s)",
            top_cats,
        )
        cursor.execute("SELECT category_name, category_id FROM categories")
        category_map = dict(cursor.fetchall())

        sub_cat_rows = [
            (name, desc, category_map[parent_name]) for name, desc, parent_name in sub_cats
        ]
        cursor.executemany(
            "INSERT INTO categories (category_name, description, parent_category_id) "
            "VALUES (%s, %s, %s)",
            sub_cat_rows,
        )
        cursor.execute("SELECT category_name, category_id FROM categories")
        category_map = dict(cursor.fetchall())

        # 2. Stores
        stores = generate_stores()
        cursor.executemany(
            "INSERT INTO stores (store_name, city, state, region, store_type, manager_name, opened_date) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            stores,
        )
        cursor.execute("SELECT store_id, store_type FROM stores")
        store_types_by_id = dict(cursor.fetchall())

        # 3. Products
        products, dirty_products = generate_products(category_map)
        cursor.executemany(
            "INSERT INTO products (sku, product_name, category_id, unit_price, cost_price, stock_quantity, is_active) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            products,
        )
        cursor.execute("SELECT product_id, unit_price FROM products")
        product_prices_by_id = {pid: Decimal(str(price)) for pid, price in cursor.fetchall()}

        # 4. Customers (includes NULL emails, dirty names, and duplicate rows)
        customers, cust_stats = generate_customers()
        cursor.executemany(
            "INSERT INTO customers (full_name, email, phone, address, city, loyalty_tier, signup_date) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            customers,
        )
        cursor.execute("SELECT customer_id FROM customers")
        customer_ids = [row[0] for row in cursor.fetchall()]

        # 5. Orders
        orders = generate_orders(customer_ids, store_types_by_id)
        cursor.executemany(
            "INSERT INTO orders (customer_id, store_id, order_date, order_channel, order_status, payment_method) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            orders,
        )
        cursor.execute("SELECT order_id FROM orders")
        order_ids = [row[0] for row in cursor.fetchall()]

        # 6. Order_Items
        order_items, neg_discounts = generate_order_items(order_ids, product_prices_by_id)
        cursor.executemany(
            "INSERT INTO order_items (order_id, product_id, quantity, unit_price, discount_amount) "
            "VALUES (%s, %s, %s, %s, %s)",
            order_items,
        )

        conn.commit()

        # Verify actual row counts directly from MySQL
        counts = {}
        for table in ("categories", "stores", "products", "customers", "orders", "order_items"):
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            counts[table] = cursor.fetchone()[0]

        anomalies = {
            "customers.email IS NULL": cust_stats["null_emails"],
            "customers.full_name dirty": cust_stats["dirty_names"],
            "customers duplicates": cust_stats["duplicates_injected"],
            "products.product_name dirty": dirty_products,
            "order_items negative discount": neg_discounts,
        }
        print_summary(counts, anomalies, dry_run=False)

    except MySQLError as exc:
        if conn and conn.is_connected():
            conn.rollback()
        print(f"Database error: {exc}", file=sys.stderr)
        sys.exit(1)
    except RuntimeError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        sys.exit(1)
    finally:
        if cursor is not None:
            cursor.close()
        if conn is not None and conn.is_connected():
            conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed novamart_oltp with synthetic data.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Generate data in memory and print summary stats without connecting to MySQL.",
    )
    args = parser.parse_args()
    if args.dry_run:
        run_dry()
    else:
        run_seed()


if __name__ == "__main__":
    main()
