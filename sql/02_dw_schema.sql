-- =============================================================================
-- NovaMart Retail Sales & Inventory Pipeline
-- Phase 2: Data Warehouse Star Schema (OLAP)
-- Database: novamart_dw
-- Target RDBMS: MySQL 8.0+
-- =============================================================================
-- Architecture: Classic Star Schema
--   - Central Fact Table : fact_sales (grain = 1 row per order line item)
--   - Dimension Tables   : dim_date, dim_customer (SCD Type 2),
--                          dim_product (denormalized), dim_store
--
-- Design Highlights:
--   1. Surrogate Keys: Every dimension uses an integer surrogate key decoupled
--      from OLTP natural keys so history (SCD Type 2) and joins stay fast.
--   2. SCD Type 2 on dim_customer: Tracks historical changes to city, email,
--      full_name, or loyalty_tier via effective_date, end_date, and is_current.
--   3. Denormalized dim_product: Embeds category_name, parent_category_name,
--      and description directly in the dimension to avoid extra snowflake joins.
--   4. Pre-populated dim_date: Covers 2024-01-01 through 2026-12-31 using a
--      MySQL 8.0 recursive CTE (also ensured idempotently by Python ETL).
--   5. Strict Warehouse Integrity: Unlike OLTP staging, fact_sales enforces
--      CHECK (discount_amount >= 0) because Phase 3 ETL cleanses anomalies first.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS novamart_dw
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

USE novamart_dw;

-- Drop in child-to-parent order so this script is safely re-runnable
SET FOREIGN_KEY_CHECKS = 0;
DROP TABLE IF EXISTS fact_sales;
DROP TABLE IF EXISTS dim_date;
DROP TABLE IF EXISTS dim_customer;
DROP TABLE IF EXISTS dim_product;
DROP TABLE IF EXISTS dim_store;
SET FOREIGN_KEY_CHECKS = 1;

-- -----------------------------------------------------------------------------
-- 1. Dim_Date (Calendar Dimension)
--    Smart integer primary key in YYYYMMDD format (e.g., 20250115).
--    Pre-populated below for 2024-01-01 through 2026-12-31 (1,096 days).
-- -----------------------------------------------------------------------------
CREATE TABLE dim_date (
    date_key            INT             NOT NULL,   -- YYYYMMDD
    full_date           DATE            NOT NULL,
    day                 TINYINT         NOT NULL,
    day_name            VARCHAR(10)     NOT NULL,
    month               TINYINT         NOT NULL,
    month_name          VARCHAR(15)     NOT NULL,
    quarter             TINYINT         NOT NULL,
    year                SMALLINT        NOT NULL,
    is_weekend          TINYINT(1)      NOT NULL,   -- 1 = Sat/Sun, 0 = Mon-Fri

    CONSTRAINT pk_dim_date PRIMARY KEY (date_key),
    CONSTRAINT uq_dim_date_full_date UNIQUE (full_date),
    CONSTRAINT chk_dim_date_day     CHECK (day BETWEEN 1 AND 31),
    CONSTRAINT chk_dim_date_month   CHECK (month BETWEEN 1 AND 12),
    CONSTRAINT chk_dim_date_quarter CHECK (quarter BETWEEN 1 AND 4),
    CONSTRAINT chk_dim_date_weekend CHECK (is_weekend IN (0, 1))
) ENGINE=InnoDB;

CREATE INDEX idx_dim_date_year_month ON dim_date (year, month);
CREATE INDEX idx_dim_date_is_weekend ON dim_date (is_weekend);

-- -----------------------------------------------------------------------------
-- 2. Dim_Customer (Slowly Changing Dimension - Type 2)
--    `customer_id` is NOT UNIQUE because SCD Type 2 keeps historical versions
--    whenever tracked attributes (city, loyalty_tier, email, full_name) change.
-- -----------------------------------------------------------------------------
CREATE TABLE dim_customer (
    customer_key        INT             NOT NULL AUTO_INCREMENT,  -- Surrogate PK
    customer_id         INT             NOT NULL,                 -- OLTP natural key
    full_name           VARCHAR(150)    NOT NULL,
    email               VARCHAR(150)    NOT NULL,                 -- 'unknown@novamart.local' if missing
    city                VARCHAR(80)     NOT NULL,
    loyalty_tier        VARCHAR(20)     NOT NULL,
    signup_date         DATE            NULL,
    effective_date      DATE            NOT NULL,
    end_date            DATE            NULL,                     -- NULL = active/current version
    is_current          TINYINT(1)      NOT NULL DEFAULT 1,
    loaded_at           TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_dim_customer PRIMARY KEY (customer_key),
    CONSTRAINT chk_dim_customer_loyalty
        CHECK (loyalty_tier IN ('Standard', 'Silver', 'Gold')),
    CONSTRAINT chk_dim_customer_current
        CHECK (is_current IN (0, 1))
) ENGINE=InnoDB;

CREATE INDEX idx_dim_customer_nat_current ON dim_customer (customer_id, is_current);
CREATE INDEX idx_dim_customer_email       ON dim_customer (email);
CREATE INDEX idx_dim_customer_tier        ON dim_customer (loyalty_tier);

-- -----------------------------------------------------------------------------
-- 3. Dim_Product (Denormalized Product + Category Hierarchy)
--    Flattens categories (and optional parent_category) into one dimension
--    table for single-join BI queries.
-- -----------------------------------------------------------------------------
CREATE TABLE dim_product (
    product_key          INT             NOT NULL AUTO_INCREMENT, -- Surrogate PK
    product_id           INT             NOT NULL,                -- OLTP natural key
    sku                  VARCHAR(50)     NOT NULL,
    product_name         VARCHAR(150)    NOT NULL,
    category_name        VARCHAR(100)    NOT NULL,
    parent_category_name VARCHAR(100)    NULL,
    category_description VARCHAR(255)    NULL,
    unit_price           DECIMAL(10, 2)  NOT NULL,
    cost_price           DECIMAL(10, 2)  NULL,
    is_active            TINYINT(1)      NOT NULL DEFAULT 1,
    loaded_at            TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_dim_product PRIMARY KEY (product_key),
    CONSTRAINT uq_dim_product_nat UNIQUE (product_id),
    CONSTRAINT chk_dim_product_price  CHECK (unit_price > 0),
    CONSTRAINT chk_dim_product_active CHECK (is_active IN (0, 1))
) ENGINE=InnoDB;

CREATE INDEX idx_dim_product_category ON dim_product (category_name);
CREATE INDEX idx_dim_product_sku      ON dim_product (sku);

-- -----------------------------------------------------------------------------
-- 4. Dim_Store
--    Geographic, regional, manager, and store-format attributes.
-- -----------------------------------------------------------------------------
CREATE TABLE dim_store (
    store_key           INT             NOT NULL AUTO_INCREMENT,  -- Surrogate PK
    store_id            INT             NOT NULL,                 -- OLTP natural key
    store_name          VARCHAR(100)    NOT NULL,
    city                VARCHAR(80)     NOT NULL,
    state               VARCHAR(80)     NOT NULL,
    region              VARCHAR(20)     NOT NULL,
    store_type          VARCHAR(20)     NOT NULL,
    manager_name        VARCHAR(100)    NOT NULL,
    opened_date         DATE            NULL,
    loaded_at           TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_dim_store PRIMARY KEY (store_key),
    CONSTRAINT uq_dim_store_nat UNIQUE (store_id),
    CONSTRAINT chk_dim_store_region
        CHECK (region IN ('North', 'South', 'East', 'West')),
    CONSTRAINT chk_dim_store_type
        CHECK (store_type IN ('Flagship', 'Express', 'Online'))
) ENGINE=InnoDB;

CREATE INDEX idx_dim_store_region ON dim_store (region);
CREATE INDEX idx_dim_store_type   ON dim_store (store_type);

-- -----------------------------------------------------------------------------
-- 5. Fact_Sales (Central Sales Fact Table)
--    Grain: 1 row per order line item (`order_item_id`).
--    Degenerate dimensions `order_id` and `order_item_id` enable distinct order
--    counts (AOV) and idempotent ETL reloads.
--    Additive measures: quantity_sold, discount_amount, total_revenue.
--    Semi-additive/reference measure: unit_price.
-- -----------------------------------------------------------------------------
CREATE TABLE fact_sales (
    sales_key           BIGINT          NOT NULL AUTO_INCREMENT,  -- Surrogate PK
    order_id            INT             NOT NULL,                 -- Degenerate dimension
    order_item_id       INT             NOT NULL,                 -- Degenerate grain key
    date_key            INT             NOT NULL,                 -- FK -> dim_date
    customer_key        INT             NOT NULL,                 -- FK -> dim_customer
    product_key         INT             NOT NULL,                 -- FK -> dim_product
    store_key           INT             NOT NULL,                 -- FK -> dim_store
    order_channel       VARCHAR(20)     NULL,
    order_status        VARCHAR(20)     NOT NULL,
    quantity_sold       INT             NOT NULL,
    unit_price          DECIMAL(10, 2)  NOT NULL,
    discount_amount     DECIMAL(10, 2)  NOT NULL DEFAULT 0.00,
    total_revenue       DECIMAL(12, 2)  NOT NULL,                 -- (qty * unit_price) - discount
    loaded_at           TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_fact_sales PRIMARY KEY (sales_key),
    CONSTRAINT uq_fact_sales_order_item UNIQUE (order_item_id),
    CONSTRAINT fk_fact_sales_date
        FOREIGN KEY (date_key)
        REFERENCES dim_date (date_key)
        ON DELETE RESTRICT
        ON UPDATE CASCADE,
    CONSTRAINT fk_fact_sales_customer
        FOREIGN KEY (customer_key)
        REFERENCES dim_customer (customer_key)
        ON DELETE RESTRICT
        ON UPDATE CASCADE,
    CONSTRAINT fk_fact_sales_product
        FOREIGN KEY (product_key)
        REFERENCES dim_product (product_key)
        ON DELETE RESTRICT
        ON UPDATE CASCADE,
    CONSTRAINT fk_fact_sales_store
        FOREIGN KEY (store_key)
        REFERENCES dim_store (store_key)
        ON DELETE RESTRICT
        ON UPDATE CASCADE,
    CONSTRAINT chk_fact_sales_qty      CHECK (quantity_sold > 0),
    CONSTRAINT chk_fact_sales_price    CHECK (unit_price > 0),
    CONSTRAINT chk_fact_sales_discount CHECK (discount_amount >= 0),
    CONSTRAINT chk_fact_sales_revenue  CHECK (total_revenue >= 0)
) ENGINE=InnoDB;

-- Performance indexes on all foreign keys and common analytical filter/group columns
CREATE INDEX idx_fact_sales_date_key     ON fact_sales (date_key);
CREATE INDEX idx_fact_sales_customer_key ON fact_sales (customer_key);
CREATE INDEX idx_fact_sales_product_key  ON fact_sales (product_key);
CREATE INDEX idx_fact_sales_store_key    ON fact_sales (store_key);
CREATE INDEX idx_fact_sales_order_id     ON fact_sales (order_id);
CREATE INDEX idx_fact_sales_order_status ON fact_sales (order_status);

-- =============================================================================
-- Pre-populate Dim_Date (2024-01-01 through 2026-12-31 = 1,096 calendar days)
-- MySQL defaults cte_max_recursion_depth to 1000, so raise it for this session.
-- =============================================================================
SET SESSION cte_max_recursion_depth = 2000;

INSERT IGNORE INTO dim_date (
    date_key, full_date, day, day_name, month, month_name, quarter, year, is_weekend
)
WITH RECURSIVE calendar_dates AS (
    SELECT DATE('2024-01-01') AS dt
    UNION ALL
    SELECT DATE_ADD(dt, INTERVAL 1 DAY)
    FROM calendar_dates
    WHERE dt < DATE('2026-12-31')
)
SELECT
    CAST(DATE_FORMAT(dt, '%Y%m%d') AS UNSIGNED) AS date_key,
    dt                                          AS full_date,
    DAY(dt)                                     AS day,
    DAYNAME(dt)                                 AS day_name,
    MONTH(dt)                                   AS month,
    MONTHNAME(dt)                               AS month_name,
    QUARTER(dt)                                 AS quarter,
    YEAR(dt)                                    AS year,
    CASE WHEN DAYOFWEEK(dt) IN (1, 7) THEN 1 ELSE 0 END AS is_weekend
FROM calendar_dates;

-- Quick verification after executing script
SELECT COUNT(*) AS dim_date_row_count, MIN(full_date) AS min_dt, MAX(full_date) AS max_dt
FROM dim_date;
