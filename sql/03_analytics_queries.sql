-- =============================================================================
-- NovaMart Retail Sales & Inventory Pipeline
-- Phase 4: Analytical SQL Reporting (OLAP Business Intelligence Queries)
-- Database: novamart_dw
-- Target RDBMS: MySQL 8.0+ (ONLY_FULL_GROUP_BY compliant)
-- =============================================================================
-- Note: Revenue analyses filter on `f.order_status = 'Completed'` so pending,
-- cancelled, and returned orders do not distort executive KPIs.
-- =============================================================================

USE novamart_dw;

-- =============================================================================
-- 1. Monthly Revenue Growth (Month-over-Month % across all stores)
--    Technique: CTE + Window Function LAG() + safe NULLIF() division
-- =============================================================================
WITH monthly_revenue AS (
    SELECT
        d.year,
        d.month,
        d.month_name,
        COUNT(DISTINCT f.order_id) AS total_orders,
        SUM(f.quantity_sold)       AS total_units_sold,
        ROUND(SUM(f.total_revenue), 2) AS monthly_revenue
    FROM fact_sales f
    INNER JOIN dim_date d
        ON f.date_key = d.date_key
    WHERE f.order_status = 'Completed'
    GROUP BY d.year, d.month, d.month_name
),
with_previous_month AS (
    SELECT
        year,
        month,
        month_name,
        total_orders,
        total_units_sold,
        monthly_revenue,
        LAG(monthly_revenue) OVER (ORDER BY year, month) AS prev_month_revenue
    FROM monthly_revenue
)
SELECT
    year,
    LPAD(month, 2, '0') AS month_num,
    month_name,
    total_orders,
    total_units_sold,
    monthly_revenue,
    prev_month_revenue,
    ROUND(monthly_revenue - prev_month_revenue, 2) AS mom_revenue_change,
    ROUND(
        ((monthly_revenue - prev_month_revenue) / NULLIF(prev_month_revenue, 0)) * 100,
        2
    ) AS mom_growth_pct
FROM with_previous_month
ORDER BY year, month;


-- =============================================================================
-- 2. Top Regional Performers (Top 3 Best-Selling Products per Category per Region)
--    Technique: Multi-table Star Schema Join + CTEs + DENSE_RANK()
-- =============================================================================
WITH regional_product_sales AS (
    SELECT
        s.region,
        p.category_name,
        p.product_id,
        p.product_name,
        SUM(f.quantity_sold)           AS units_sold,
        ROUND(SUM(f.total_revenue), 2) AS total_revenue
    FROM fact_sales f
    INNER JOIN dim_store s
        ON f.store_key = s.store_key
    INNER JOIN dim_product p
        ON f.product_key = p.product_key
    WHERE f.order_status = 'Completed'
    GROUP BY
        s.region,
        p.category_name,
        p.product_id,
        p.product_name
),
ranked_products AS (
    SELECT
        region,
        category_name,
        product_id,
        product_name,
        units_sold,
        total_revenue,
        DENSE_RANK() OVER (
            PARTITION BY region, category_name
            ORDER BY total_revenue DESC, units_sold DESC
        ) AS sales_rank
    FROM regional_product_sales
)
SELECT
    region,
    category_name,
    sales_rank,
    product_name,
    units_sold,
    total_revenue
FROM ranked_products
WHERE sales_rank <= 3
ORDER BY region, category_name, sales_rank, product_name;


-- =============================================================================
-- 3. Customer Segmentation (Gold, Silver, Bronze by Lifetime Spend)
--    Technique: Conditional Aggregation (SUM/COUNT with CASE) + CASE Tiering
--    Note: Joins through natural `customer_id` so spend remains unified even
--    when SCD Type 2 creates multiple surrogate rows for the same customer.
--    Thresholds:
--      - Gold   : lifetime_spend >= 12,000
--      - Silver : 5,000 <= lifetime_spend < 12,000
--      - Bronze : lifetime_spend < 5,000
-- =============================================================================
-- 3A. Detailed Customer-Level Segmentation
WITH customer_lifetime AS (
    SELECT
        c.customer_id,
        MAX(CASE WHEN c.is_current = 1 THEN c.full_name END)    AS full_name,
        MAX(CASE WHEN c.is_current = 1 THEN c.email END)        AS email,
        MAX(CASE WHEN c.is_current = 1 THEN c.loyalty_tier END) AS enrolled_loyalty_tier,
        COUNT(DISTINCT CASE WHEN f.order_status = 'Completed' THEN f.order_id END) AS completed_orders,
        COALESCE(
            ROUND(SUM(CASE WHEN f.order_status = 'Completed' THEN f.total_revenue ELSE 0 END), 2),
            0.00
        ) AS lifetime_spend
    FROM dim_customer c
    LEFT JOIN fact_sales f
        ON c.customer_key = f.customer_key
    GROUP BY c.customer_id
)
SELECT
    customer_id,
    full_name,
    email,
    enrolled_loyalty_tier,
    completed_orders,
    lifetime_spend,
    CASE
        WHEN lifetime_spend >= 12000 THEN 'Gold'
        WHEN lifetime_spend >= 5000  THEN 'Silver'
        ELSE 'Bronze'
    END AS spending_segment
FROM customer_lifetime
WHERE completed_orders > 0
ORDER BY lifetime_spend DESC;

-- 3B. Executive Tier Roll-Up Summary (count, revenue share %, avg spend per tier)
WITH customer_segments AS (
    SELECT
        c.customer_id,
        ROUND(SUM(CASE WHEN f.order_status = 'Completed' THEN f.total_revenue ELSE 0 END), 2) AS lifetime_spend,
        COUNT(DISTINCT CASE WHEN f.order_status = 'Completed' THEN f.order_id END) AS completed_orders,
        CASE
            WHEN SUM(CASE WHEN f.order_status = 'Completed' THEN f.total_revenue ELSE 0 END) >= 12000 THEN 'Gold'
            WHEN SUM(CASE WHEN f.order_status = 'Completed' THEN f.total_revenue ELSE 0 END) >= 5000  THEN 'Silver'
            ELSE 'Bronze'
        END AS spending_segment
    FROM dim_customer c
    INNER JOIN fact_sales f
        ON c.customer_key = f.customer_key
    WHERE f.order_status = 'Completed'
    GROUP BY c.customer_id
)
SELECT
    spending_segment,
    COUNT(*)                                  AS customer_count,
    ROUND(SUM(lifetime_spend), 2)             AS segment_revenue,
    ROUND(AVG(lifetime_spend), 2)             AS avg_lifetime_spend,
    ROUND(
        SUM(lifetime_spend) / NULLIF(SUM(SUM(lifetime_spend)) OVER (), 0) * 100,
        2
    ) AS revenue_share_pct
FROM customer_segments
GROUP BY spending_segment
ORDER BY FIELD(spending_segment, 'Gold', 'Silver', 'Bronze');


-- =============================================================================
-- 4. Weekend vs. Weekday Performance
--    Technique: Star Schema Join (fact_sales + dim_date) + AOV & Per-Day KPIs
--    Note: Includes revenue_per_active_day alongside totals because each week
--    contains 5 weekdays vs. only 2 weekend days.
-- =============================================================================
SELECT
    CASE WHEN d.is_weekend = 1 THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    COUNT(DISTINCT d.full_date)                                   AS active_days,
    COUNT(DISTINCT f.order_id)                                    AS total_orders,
    SUM(f.quantity_sold)                                          AS total_units_sold,
    ROUND(SUM(f.total_revenue), 2)                                AS total_revenue,
    ROUND(
        SUM(f.total_revenue) / NULLIF(COUNT(DISTINCT f.order_id), 0),
        2
    ) AS avg_order_value_aov,
    ROUND(
        SUM(f.total_revenue) / NULLIF(COUNT(DISTINCT d.full_date), 0),
        2
    ) AS avg_revenue_per_day,
    ROUND(
        COUNT(DISTINCT f.order_id) / NULLIF(COUNT(DISTINCT d.full_date), 0),
        2
    ) AS avg_orders_per_day
FROM fact_sales f
INNER JOIN dim_date d
    ON f.date_key = d.date_key
WHERE f.order_status = 'Completed'
GROUP BY d.is_weekend
ORDER BY d.is_weekend DESC;
