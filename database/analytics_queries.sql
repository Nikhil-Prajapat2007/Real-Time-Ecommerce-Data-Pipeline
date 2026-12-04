-- =============================================================================
-- Analytics & Verification SQL Queries
-- Real-Time E-Commerce Data Streaming and Analytics Platform
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Overall Business KPIs: Total Revenue, Total Transactions & Average Order Value
-- Uses aggregate functions COUNT, SUM, AVG, and ROUND on clean transactions.
-- -----------------------------------------------------------------------------
SELECT
    COUNT(transaction_id) AS total_transactions,
    COALESCE(ROUND(SUM(amount), 2), 0.00) AS total_revenue,
    COALESCE(ROUND(AVG(amount), 2), 0.00) AS average_order_value
FROM transactions;

-- -----------------------------------------------------------------------------
-- 2. Top Five Selling Products by Revenue
-- Uses a CTE + GROUP BY to aggregate per product, then RANK() window function
-- to return the top 5 products.
-- -----------------------------------------------------------------------------
WITH product_sales AS (
    SELECT
        product_id,
        product_category,
        COUNT(transaction_id) AS total_orders,
        SUM(quantity) AS total_units_sold,
        ROUND(SUM(amount), 2) AS total_revenue
    FROM transactions
    GROUP BY product_id, product_category
),
ranked_products AS (
    SELECT
        product_id,
        product_category,
        total_orders,
        total_units_sold,
        total_revenue,
        RANK() OVER (ORDER BY total_revenue DESC, total_units_sold DESC) AS revenue_rank
    FROM product_sales
)
SELECT
    revenue_rank,
    product_id,
    product_category,
    total_orders,
    total_units_sold,
    total_revenue
FROM ranked_products
WHERE revenue_rank <= 5
ORDER BY revenue_rank, product_id;

-- -----------------------------------------------------------------------------
-- 3. Revenue by Product Category (with Rejected Count & Revenue Share %)
-- Uses CTEs, GROUP BY, LEFT JOIN between valid and rejected transactions,
-- and a window function SUM(...) OVER () to compute category share %.
-- -----------------------------------------------------------------------------
WITH valid_by_category AS (
    SELECT
        product_category,
        COUNT(transaction_id) AS total_transactions,
        SUM(quantity) AS total_units_sold,
        ROUND(SUM(amount), 2) AS total_revenue,
        ROUND(AVG(amount), 2) AS average_order_value
    FROM transactions
    GROUP BY product_category
),
rejected_by_category AS (
    SELECT
        COALESCE(product_category, 'Unknown') AS product_category,
        COUNT(*) AS rejected_count
    FROM rejected_transactions
    GROUP BY COALESCE(product_category, 'Unknown')
)
SELECT
    v.product_category,
    v.total_transactions,
    v.total_units_sold,
    v.total_revenue,
    v.average_order_value,
    ROUND(v.total_revenue * 100.0 / NULLIF(SUM(v.total_revenue) OVER (), 0), 2) AS revenue_share_pct,
    COALESCE(r.rejected_count, 0) AS rejected_transactions
FROM valid_by_category v
LEFT JOIN rejected_by_category r
    ON v.product_category = r.product_category
ORDER BY v.total_revenue DESC;

-- -----------------------------------------------------------------------------
-- 4. City-Wise Revenue
-- Aggregates pre-summarized metrics from `sales_summary` by city and ranks
-- cities using DENSE_RANK().
-- -----------------------------------------------------------------------------
SELECT
    city,
    SUM(total_transactions) AS total_transactions,
    SUM(total_quantity) AS total_units_sold,
    ROUND(SUM(total_revenue), 2) AS total_revenue,
    DENSE_RANK() OVER (ORDER BY SUM(total_revenue) DESC) AS city_rank
FROM sales_summary
GROUP BY city
ORDER BY total_revenue DESC;

-- -----------------------------------------------------------------------------
-- 5. Daily Sales Trends
-- Uses a CTE to aggregate daily totals, plus SUM(...) OVER and LAG() window
-- functions for cumulative revenue and previous-day comparison.
-- -----------------------------------------------------------------------------
WITH daily_sales AS (
    SELECT
        DATE(transaction_timestamp) AS sales_date,
        COUNT(transaction_id) AS total_transactions,
        SUM(quantity) AS total_units_sold,
        ROUND(SUM(amount), 2) AS daily_revenue
    FROM transactions
    GROUP BY DATE(transaction_timestamp)
)
SELECT
    sales_date,
    total_transactions,
    total_units_sold,
    daily_revenue,
    ROUND(SUM(daily_revenue) OVER (ORDER BY sales_date), 2) AS cumulative_revenue,
    LAG(daily_revenue) OVER (ORDER BY sales_date) AS previous_day_revenue
FROM daily_sales
ORDER BY sales_date;

-- -----------------------------------------------------------------------------
-- 6. Payment Method Distribution
-- Calculates transaction counts, revenue, and percentage share per payment method.
-- -----------------------------------------------------------------------------
SELECT
    payment_method,
    COUNT(transaction_id) AS transaction_count,
    ROUND(SUM(amount), 2) AS total_revenue,
    ROUND(COUNT(*) * 100.0 / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS transaction_share_pct
FROM transactions
GROUP BY payment_method
ORDER BY transaction_count DESC;

-- -----------------------------------------------------------------------------
-- 7. Pipeline Health & Data Quality Monitoring Queries
-- Quick operational checks for table row counts, rejection reasons, and logs.
-- -----------------------------------------------------------------------------
SELECT 'transactions' AS table_name, COUNT(*) AS row_count FROM transactions
UNION ALL
SELECT 'rejected_transactions', COUNT(*) FROM rejected_transactions
UNION ALL
SELECT 'pipeline_logs', COUNT(*) FROM pipeline_logs
UNION ALL
SELECT 'sales_summary', COUNT(*) FROM sales_summary;

SELECT
    rejection_reason,
    COUNT(*) AS rejected_count
FROM rejected_transactions
GROUP BY rejection_reason
ORDER BY rejected_count DESC;

SELECT
    log_id,
    execution_timestamp,
    batch_id,
    records_received,
    valid_records,
    invalid_records,
    duplicate_records,
    processing_status,
    error_message
FROM pipeline_logs
ORDER BY execution_timestamp DESC
LIMIT 20;
