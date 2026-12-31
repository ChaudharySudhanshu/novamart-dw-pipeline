# NovaMart Retail Sales & Inventory Data Warehouse Pipeline

An end-to-end **Operational-to-Analytical (OLTP → OLAP) Data Pipeline** built for **NovaMart**, a mid-sized multi-channel retail chain. The project models a normalized 3NF transactional database (`novamart_oltp`), seeds reproducible dirty retail data, transforms and loads it via a modular **Object-Oriented Python ETL pipeline**, stores analytics-ready history in a **Star Schema Data Warehouse (`novamart_dw`)** with **SCD Type 2**, and delivers executive **SQL BI reporting**.

---

## Architecture Overview

```mermaid
flowchart LR
    A["Synthetic Data Generator<br/>(scripts/generate_data.py)"] -->|Batch Insert + Anomalies| B[("novamart_oltp<br/>(3NF MySQL 8.0)")]
    B -->|Extract| C["OOP Python ETL Pipeline<br/>(src/db_manager.py, base_etl.py,<br/>dimension_etl.py, fact_etl.py)"]
    C -->|Cleanse, Dedup, SCD2 & Load| D[("novamart_dw<br/>(Star Schema OLAP)")]
    C -->|Metrics & Warnings| E["logs/etl_pipeline.log"]
    D -->|CTEs, Window Functions & Joins| F["BI Analytics SQL<br/>(sql/03_analytics_queries.sql)"]
```

---

## Repository Structure

```text
novamart-dw-pipeline/
├── docs/
│   ├── oltp_eer_diagram.png     # MySQL Workbench EER diagram (novamart_oltp)
│   └── dw_star_schema.png       # MySQL Workbench Star Schema diagram (novamart_dw)
├── scripts/
│   └── generate_data.py         # Deterministic synthetic OLTP data generator (seed=42)
├── sql/
│   ├── 01_oltp_schema.sql       # Phase 1: 3NF operational schema DDL
│   ├── 02_dw_schema.sql         # Phase 2: Star Schema DDL + recursive dim_date CTE
│   └── 03_analytics_queries.sql # Phase 4: 4 executive BI queries
├── src/
│   ├── __init__.py
│   ├── db_manager.py            # Encapsulated DB pool manager + custom exceptions
│   ├── base_etl.py              # Abstract BaseETL (ABC) + structured logging
│   ├── dimension_etl.py         # DateDimETL, StoreETL, ProductETL, CustomerETL (SCD2)
│   ├── fact_etl.py              # SalesETL (cleansing, revenue calc, key mapping)
│   └── main.py                  # Pipeline orchestrator & summary table
├── .env.example                 # Safe environment variable template
├── .gitignore                   # Excludes .env, venv, __pycache__, and *.log
├── requirements.txt             # Pinned Python dependencies
└── README.md
```

---

## Database Schemas & Diagrams

### 1. Operational Database (`novamart_oltp` — 3NF)
Normalized transactional schema (`sql/01_oltp_schema.sql`) with 6 core entities: `categories` (with self-referencing `parent_category_id` hierarchy), `stores`, `products`, `customers`, `orders`, and `order_items` (resolving the M:N relationship between orders and products).

- Derived totals are **not** stored in `orders`, preserving 3NF integrity.
- Two constraints are intentionally relaxed in the staging/OLTP layer (`customers.email` allows `NULL`/duplicates and `order_items.discount_amount` omits `CHECK >= 0`) so controlled dirty data can be injected to validate ETL cleansing. Strict production `ALTER TABLE` statements are documented at the bottom of `sql/01_oltp_schema.sql`.

![NovaMart OLTP EER Diagram](docs/oltp_eer_diagram.png)

### 2. Data Warehouse (`novamart_dw` — Star Schema)
Analytical schema (`sql/02_dw_schema.sql`) optimized for fast BI queries:

- **`fact_sales`** — Grain: 1 row per order line item (`order_item_id` unique for idempotent reloads), degenerate `order_id` for distinct order counts & AOV, surrogate FKs to all 4 dimensions, additive/semi-additive measures (`quantity_sold`, `unit_price`, `discount_amount`, `total_revenue`), strict `CHECK` constraints (`discount_amount >= 0`, `total_revenue >= 0`), and indexes on all foreign key columns.
- **`dim_date`** — Smart `YYYYMMDD` integer PK, pre-populated for `2024-01-01` through `2026-12-31` (**1,096 days**) via a MySQL 8.0 recursive CTE (and ensured idempotently by `DateDimETL` using `pandas.date_range()`).
- **`dim_customer`** — Surrogate PK (`customer_key`) with **SCD Type 2** columns (`effective_date`, `end_date`, `is_current`) preserving historical changes to customer attributes.
- **`dim_product`** — **Denormalized** product dimension embedding `category_name`, `parent_category_name`, and `category_description`.
- **`dim_store`** — Store location, `region`, `store_type`, `manager_name`, and `opened_date`.

![NovaMart Data Warehouse Star Schema](docs/dw_star_schema.png)

---

## Synthetic Data & Controlled Anomaly Cleansing

`scripts/generate_data.py` uses fixed seeds (`random.seed(42)` and `Faker.seed(42)`) and batch-inserts data in parent-to-child FK order using `executemany()`:

| Anomaly Type | Injected in `novamart_oltp` | Verified ETL Action in `novamart_dw` |
|---|---|---|
| `customers.email IS NULL` | **20** rows (~8%) | Imputed to `unknown@novamart.local` (**20** verified in `dim_customer`) |
| `customers.full_name` dirty casing/spaces | **32** rows | Trimmed, collapsed whitespace, standardized to Title Case |
| `customers` duplicate rows | **7** rows (~3%) | Deduplicated on `(email, full_name)`; duplicate IDs remapped via `duplicate_id_map` so zero orders are orphaned |
| `products.product_name` dirty casing/spaces | **8** rows (~10%) | Trimmed, collapsed whitespace, standardized to Title Case |
| `order_items.discount_amount < 0` | **39** rows (~2%) | Clamped to `0.00` with warning logged; `total_revenue` computed via exact `Decimal` math |

---

## Object-Oriented ETL Architecture (`src/`)

- **Encapsulation (`src/db_manager.py`):** Private environment-loaded credentials (masked `__repr__`), pooled MySQL connections per schema (`oltp` / `dw`), context-managed commits/rollbacks, and custom exception hierarchy (`ETLException`, `DatabaseConnectionError`, `ExtractionError`, `TransformationError`, `LoadError`).
- **Abstraction & Template Method (`src/base_etl.py`):** `BaseETL(ABC)` enforces `extract()`, `transform()`, and `load()`. Its concrete `run()` method records runtime, row counts (`extracted`, `cleaned`, `loaded`, `rejected`), and errors into `logs/etl_pipeline.log`.
- **Inheritance (`src/dimension_etl.py` & `src/fact_etl.py`):** `DateDimETL`, `StoreETL`, `ProductETL`, `CustomerETL`, and `SalesETL` extend `BaseETL`.
- **Idempotency (`src/main.py`):** Safe to re-run repeatedly — `dim_date` uses `INSERT IGNORE`, `dim_store`/`dim_product`/`fact_sales` use `ON DUPLICATE KEY UPDATE`, and `dim_customer` only inserts a new SCD Type 2 version when tracked attributes actually change.

---

## Local Setup & Execution Guide

### Prerequisites
- **Python 3.10+** (tested on Python 3.12.3)
- **MySQL Server 8.0+** and **MySQL Workbench**
- **Git**

### Step-by-Step Instructions

1. **Clone the repository**
   ```powershell
   git clone https://github.com/ChaudharySudhanshu/novamart-dw-pipeline.git
   cd novamart-dw-pipeline
   ```

2. **Create and activate a virtual environment**
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```

3. **Install pinned dependencies**
   ```powershell
   pip install -r requirements.txt
   ```

4. **Configure environment variables**
   ```powershell
   Copy-Item .env.example .env
   ```
   Open `.env` and fill in your local `DB_USER` and `DB_PASSWORD`. (`.env` is gitignored and never committed.)

5. **Create both MySQL schemas (MySQL Workbench)**
   - Run `sql/01_oltp_schema.sql` to create `novamart_oltp`.
   - Run `sql/02_dw_schema.sql` to create `novamart_dw` and populate `dim_date` (1,096 rows).

6. **Generate & seed messy operational data**
   ```powershell
   # Optional preview without touching MySQL:
   python scripts/generate_data.py --dry-run

   # Load data into novamart_oltp:
   python scripts/generate_data.py
   ```

7. **Run the OOP ETL pipeline**
   ```powershell
   python -m src.main
   ```
   Inspect execution metrics in the console summary and in `logs/etl_pipeline.log`.

8. **Run analytical BI queries (MySQL Workbench)**
   - Execute `sql/03_analytics_queries.sql` against `novamart_dw` to answer:
     1. **Monthly Revenue Growth (MoM %)** using `LAG()`
     2. **Top 3 Regional Performers** per category per region using CTEs + `DENSE_RANK()`
     3. **Customer Segmentation** (Gold / Silver / Bronze) using conditional aggregation + `CASE` (detail & executive roll-up, SCD Type 2 safe)
     4. **Weekend vs. Weekday Performance** (orders, units, revenue, AOV, and per-day normalized metrics)

---

## Git & GitHub Workflow

Development follows a feature-branch workflow keeping `main` protected from direct development pushes:

- `main` — stable release branch (updated via final PR from `develop`)
- `develop` — ongoing integration branch
- Feature branches merged into `develop` via Pull Requests:
  - `feature/project-setup` (PR #1)
  - `feature/er-modeling` (PR #2)
  - `feature/data-generation` (PR #3)
  - `feature/dw-schema` (PR #4)
  - `feature/python-etl` (PR #5)
  - `feature/sql-analytics` (PR #6)
  - `feature/documentation` (PR #7)

---

## Evaluation Rubric Checklist

| Component | Weight | Deliverable |
|---|---|---|
| ER Modeling (OLTP) | 15% | `sql/01_oltp_schema.sql`, `docs/oltp_eer_diagram.png`, `scripts/generate_data.py` |
| Data Warehousing (OLAP) | 20% | `sql/02_dw_schema.sql`, `docs/dw_star_schema.png`, SCD2 `dim_customer`, `dim_date`, FK indexes |
| Python OOPs & ETL | 30% | `src/db_manager.py`, `src/base_etl.py`, `src/dimension_etl.py`, `src/fact_etl.py`, `src/main.py` |
| SQL Analytics | 20% | `sql/03_analytics_queries.sql` (CTEs, `LAG()`, `DENSE_RANK()`, `CASE`, multi-table joins) |
| Git & GitHub Workflow | 15% | Atomic commits, `feature/*` → `develop` → `main` PR flow, `.gitignore`, `requirements.txt`, `README.md` |
