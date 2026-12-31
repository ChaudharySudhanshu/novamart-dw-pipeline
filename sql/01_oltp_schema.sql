-- =============================================================================
-- NovaMart Retail Sales & Inventory Pipeline
-- Phase 1: Operational Database Schema (OLTP) - Third Normal Form (3NF)
-- Database: novamart_oltp
-- Target RDBMS: MySQL 8.0+
-- =============================================================================
-- Design Notes:
--   1. Normalized to 3NF:
--      - Categories are separated from Products to eliminate repeating text.
--      - Order_Items resolves the M:N relationship between Orders and Products.
--      - Derived values (e.g., line_total, order_total) are intentionally NOT
--        stored to prevent update anomalies and keep 3NF integrity.
--   2. Intentional Constraint Relaxation for ETL Testing (see PDF Sec. 3.3):
--      - Customers.email omits NOT NULL and UNIQUE so synthetic NULL emails
--        (~8%) and duplicate customer rows (~3%) can be loaded for Phase 3
--        data-cleansing validation.
--      - Order_Items.discount_amount omits CHECK (discount_amount >= 0) so
--        synthetic negative discounts (~2%) can be loaded and cleansed by ETL.
--      - Production-strict ALTER TABLE statements are documented at the bottom.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS novamart_oltp
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

USE novamart_oltp;

-- Drop in child-to-parent order so this script is safely re-runnable
SET FOREIGN_KEY_CHECKS = 0;
DROP TABLE IF EXISTS order_items;
DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS customers;
DROP TABLE IF EXISTS products;
DROP TABLE IF EXISTS stores;
DROP TABLE IF EXISTS categories;
SET FOREIGN_KEY_CHECKS = 1;

-- -----------------------------------------------------------------------------
-- 1. Categories
--    Self-referencing parent_category_id supports optional category hierarchy
--    (e.g., Electronics -> Mobile Accessories), later denormalized in Dim_Product.
--    Cardinality: 1 Category : N Products | 1 Parent Category : N Sub-Categories
-- -----------------------------------------------------------------------------
CREATE TABLE categories (
    category_id         INT             NOT NULL AUTO_INCREMENT,
    category_name       VARCHAR(100)    NOT NULL,
    description         VARCHAR(255)    NULL,
    parent_category_id  INT             NULL,
    created_at          TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_categories PRIMARY KEY (category_id),
    CONSTRAINT uq_categories_name UNIQUE (category_name),
    CONSTRAINT fk_categories_parent
        FOREIGN KEY (parent_category_id)
        REFERENCES categories (category_id)
        ON DELETE SET NULL
        ON UPDATE CASCADE
) ENGINE=InnoDB;

-- -----------------------------------------------------------------------------
-- 2. Stores
--    Physical and online sales channels distributed across 4 regions.
--    Cardinality: 1 Store : N Orders
-- -----------------------------------------------------------------------------
CREATE TABLE stores (
    store_id            INT             NOT NULL AUTO_INCREMENT,
    store_name          VARCHAR(100)    NOT NULL,
    city                VARCHAR(80)     NOT NULL,
    state               VARCHAR(80)     NOT NULL,
    region              VARCHAR(20)     NOT NULL,
    store_type          VARCHAR(20)     NOT NULL,
    manager_name        VARCHAR(100)    NOT NULL,
    opened_date         DATE            NULL,
    created_at          TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_stores PRIMARY KEY (store_id),
    CONSTRAINT uq_stores_name_city UNIQUE (store_name, city),
    CONSTRAINT chk_stores_region
        CHECK (region IN ('North', 'South', 'East', 'West')),
    CONSTRAINT chk_stores_type
        CHECK (store_type IN ('Flagship', 'Express', 'Online'))
) ENGINE=InnoDB;

-- -----------------------------------------------------------------------------
-- 3. Products
--    Operational product catalog with SKU uniqueness, price checks, and
--    inventory stock tracking.
--    Cardinality: N Products : 1 Category | 1 Product : N Order_Items
-- -----------------------------------------------------------------------------
CREATE TABLE products (
    product_id          INT             NOT NULL AUTO_INCREMENT,
    sku                 VARCHAR(50)     NOT NULL,
    product_name        VARCHAR(150)    NOT NULL,
    category_id         INT             NOT NULL,
    unit_price          DECIMAL(10, 2)  NOT NULL,
    cost_price          DECIMAL(10, 2)  NULL,
    stock_quantity      INT             NOT NULL DEFAULT 0,
    is_active           TINYINT(1)      NOT NULL DEFAULT 1,
    created_at          TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_products PRIMARY KEY (product_id),
    CONSTRAINT uq_products_sku UNIQUE (sku),
    CONSTRAINT fk_products_category
        FOREIGN KEY (category_id)
        REFERENCES categories (category_id)
        ON DELETE RESTRICT
        ON UPDATE CASCADE,
    CONSTRAINT chk_products_unit_price CHECK (unit_price > 0),
    CONSTRAINT chk_products_cost_price CHECK (cost_price IS NULL OR cost_price >= 0),
    CONSTRAINT chk_products_stock_qty  CHECK (stock_quantity >= 0),
    CONSTRAINT chk_products_is_active  CHECK (is_active IN (0, 1))
) ENGINE=InnoDB;

CREATE INDEX idx_products_category_id ON products (category_id);

-- -----------------------------------------------------------------------------
-- 4. Customers
--    Customer master table.
--    NOTE: `email` intentionally allows NULL and duplicate values so Step 3
--    can inject ~8% missing emails and ~3% duplicate customer rows for ETL
--    cleansing and deduplication tests in Phase 3.
--    Cardinality: 1 Customer : N Orders
-- -----------------------------------------------------------------------------
CREATE TABLE customers (
    customer_id         INT             NOT NULL AUTO_INCREMENT,
    full_name           VARCHAR(150)    NOT NULL,
    email               VARCHAR(150)    NULL,       -- Relaxed for anomaly injection
    phone               VARCHAR(30)     NULL,
    address             VARCHAR(255)    NULL,
    city                VARCHAR(80)     NOT NULL,
    loyalty_tier        VARCHAR(20)     NOT NULL DEFAULT 'Standard',
    signup_date         DATE            NOT NULL,
    created_at          TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_customers PRIMARY KEY (customer_id),
    CONSTRAINT chk_customers_loyalty_tier
        CHECK (loyalty_tier IN ('Standard', 'Silver', 'Gold'))
) ENGINE=InnoDB;

CREATE INDEX idx_customers_email ON customers (email);

-- -----------------------------------------------------------------------------
-- 5. Orders
--    Order header table recording who purchased, where, when, and how.
--    Cardinality: N Orders : 1 Customer | N Orders : 1 Store | 1 Order : N Order_Items
-- -----------------------------------------------------------------------------
CREATE TABLE orders (
    order_id            INT             NOT NULL AUTO_INCREMENT,
    customer_id         INT             NOT NULL,
    store_id            INT             NOT NULL,
    order_date          DATETIME        NOT NULL,
    order_channel       VARCHAR(20)     NOT NULL DEFAULT 'In-Store',
    order_status        VARCHAR(20)     NOT NULL DEFAULT 'Completed',
    payment_method      VARCHAR(30)     NULL,
    created_at          TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_orders PRIMARY KEY (order_id),
    CONSTRAINT fk_orders_customer
        FOREIGN KEY (customer_id)
        REFERENCES customers (customer_id)
        ON DELETE RESTRICT
        ON UPDATE CASCADE,
    CONSTRAINT fk_orders_store
        FOREIGN KEY (store_id)
        REFERENCES stores (store_id)
        ON DELETE RESTRICT
        ON UPDATE CASCADE,
    CONSTRAINT chk_orders_channel
        CHECK (order_channel IN ('In-Store', 'Online', 'Mobile')),
    CONSTRAINT chk_orders_status
        CHECK (order_status IN ('Pending', 'Completed', 'Cancelled', 'Returned')),
    CONSTRAINT chk_orders_payment_method
        CHECK (
            payment_method IS NULL OR
            payment_method IN ('Credit Card', 'Debit Card', 'Cash', 'UPI', 'Net Banking', 'Wallet')
        )
) ENGINE=InnoDB;

CREATE INDEX idx_orders_customer_id ON orders (customer_id);
CREATE INDEX idx_orders_store_id    ON orders (store_id);
CREATE INDEX idx_orders_order_date  ON orders (order_date);

-- -----------------------------------------------------------------------------
-- 6. Order_Items
--    Associative (junction) table resolving the M:N relationship between
--    Orders and Products. Stores unit_price as a historical price snapshot at
--    the time of purchase.
--    NOTE: `discount_amount` intentionally omits CHECK (>= 0) so Step 3 can
--    inject ~2% negative discounts to validate Phase 3 ETL cleansing logic.
--    Cardinality: N Order_Items : 1 Order | N Order_Items : 1 Product
-- -----------------------------------------------------------------------------
CREATE TABLE order_items (
    order_item_id       INT             NOT NULL AUTO_INCREMENT,
    order_id            INT             NOT NULL,
    product_id          INT             NOT NULL,
    quantity            INT             NOT NULL,
    unit_price          DECIMAL(10, 2)  NOT NULL,
    discount_amount     DECIMAL(10, 2)  NOT NULL DEFAULT 0.00, -- Relaxed for anomaly injection

    CONSTRAINT pk_order_items PRIMARY KEY (order_item_id),
    CONSTRAINT uq_order_items_order_product UNIQUE (order_id, product_id),
    CONSTRAINT fk_order_items_order
        FOREIGN KEY (order_id)
        REFERENCES orders (order_id)
        ON DELETE CASCADE
        ON UPDATE CASCADE,
    CONSTRAINT fk_order_items_product
        FOREIGN KEY (product_id)
        REFERENCES products (product_id)
        ON DELETE RESTRICT
        ON UPDATE CASCADE,
    CONSTRAINT chk_order_items_quantity   CHECK (quantity > 0),
    CONSTRAINT chk_order_items_unit_price CHECK (unit_price > 0)
) ENGINE=InnoDB;

CREATE INDEX idx_order_items_order_id   ON order_items (order_id);
CREATE INDEX idx_order_items_product_id ON order_items (product_id);

-- =============================================================================
-- Optional Strict Production Constraints (DO NOT run before Step 3 seeding)
-- -----------------------------------------------------------------------------
-- In a live production OLTP system without synthetic anomaly injection, you
-- would enforce these additional constraints:
--
--   ALTER TABLE customers
--       MODIFY email VARCHAR(150) NOT NULL,
--       ADD CONSTRAINT uq_customers_email UNIQUE (email);
--
--   ALTER TABLE order_items
--       ADD CONSTRAINT chk_order_items_discount_non_negative
--           CHECK (discount_amount >= 0);
-- =============================================================================
