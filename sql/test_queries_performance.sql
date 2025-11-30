-- ============================================================================
-- QUERY PERFORMANCE TESTING SCRIPT
-- ============================================================================
--
-- This script runs all 8 analytical queries with EXPLAIN ANALYZE to measure
-- performance before and after index optimization.
--
-- Usage:
--   -- Before optimization:
--   psql -U olist -d olist_db -f sql/test_queries_performance.sql > docs/baseline_results.txt
--
--   -- Apply indexes:
--   psql -U olist -d olist_db -f sql/optimization_indexes.sql
--
--   -- After optimization:
--   psql -U olist -d olist_db -f sql/test_queries_performance.sql > docs/optimized_results.txt
--
-- Author: Colaborador A
-- Date: 2025-11-20
-- ============================================================================

\timing on
\set VERBOSITY verbose

\echo '============================================================================'
\echo 'QUERY PERFORMANCE TEST - OLIST E-COMMERCE ANALYTICS'
\echo '============================================================================'
\echo ''
\echo 'Test Date:' `date`
\echo 'Database: olist_db'
\echo 'Schema: gold'
\echo ''

-- Display current index configuration
\echo '============================================================================'
\echo 'CURRENT INDEXES ON gold.fact_sales'
\echo '============================================================================'
\echo ''

SELECT
    indexname,
    indexdef,
    pg_size_pretty(pg_relation_size(indexrelid)) as index_size
FROM pg_indexes
JOIN pg_stat_user_indexes USING (schemaname, tablename, indexname)
WHERE schemaname = 'gold' AND tablename = 'fact_sales'
ORDER BY indexname;

\echo ''
\echo '============================================================================'

-- ============================================================================
-- QUERY 1: Monthly GMV Trend Analysis
-- ============================================================================

\echo ''
\echo '============================================================================'
\echo 'QUERY 1: Monthly GMV Trend Analysis'
\echo 'Expected Optimization: idx_fact_sales_status_date'
\echo '============================================================================'
\echo ''

EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT TEXT)
SELECT
    d.year,
    d.month,
    d.month_name,
    d.quarter_name,
    COUNT(DISTINCT f.order_id) as total_orders,
    COUNT(*) as total_items_sold,
    SUM(f.total_item_value) as gmv,
    SUM(f.payment_value) as total_payment_value,
    SUM(f.freight_value) as total_freight,
    ROUND(AVG(f.total_item_value), 2) as avg_order_value,
    ROUND(AVG(f.delivery_days), 2) as avg_delivery_days
FROM gold.fact_sales f
INNER JOIN gold.dim_date d ON f.order_date_key = d.date_key
WHERE f.order_status IN ('delivered', 'shipped', 'invoiced')
  AND d.year BETWEEN 2017 AND 2018
GROUP BY d.year, d.month, d.month_name, d.quarter_name
ORDER BY d.year, d.month;

\echo ''


-- ============================================================================
-- QUERY 2: Top Revenue by Product Category and Region
-- ============================================================================

\echo ''
\echo '============================================================================'
\echo 'QUERY 2: Top Revenue by Product Category and Region'
\echo 'Expected Optimization: idx_fact_sales_location_product'
\echo '============================================================================'
\echo ''

EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT TEXT)
WITH category_region_sales AS (
    SELECT
        l.region,
        p.category_name_english as category,
        SUM(f.total_item_value) as total_revenue,
        COUNT(DISTINCT f.order_id) as total_orders,
        COUNT(*) as total_items_sold
    FROM gold.fact_sales f
    INNER JOIN gold.dim_location l ON f.location_key = l.location_key
    INNER JOIN gold.dim_product p ON f.product_key = p.product_key
    WHERE f.order_status IN ('delivered', 'shipped')
      AND p.category_name_english IS NOT NULL
    GROUP BY l.region, p.category_name_english
)
SELECT
    region,
    category,
    total_revenue,
    total_orders,
    total_items_sold,
    ROUND(total_revenue / NULLIF(total_orders, 0), 2) as avg_order_value,
    ROW_NUMBER() OVER (PARTITION BY region ORDER BY total_revenue DESC) as revenue_rank
FROM category_region_sales
WHERE total_revenue > 1000
ORDER BY region, revenue_rank
LIMIT 50;

\echo ''


-- ============================================================================
-- QUERY 3: Seller Performance Ranking
-- ============================================================================

\echo ''
\echo '============================================================================'
\echo 'QUERY 3: Seller Performance Ranking'
\echo 'Expected Optimization: idx_fact_sales_seller_date_status'
\echo '============================================================================'
\echo ''

EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT TEXT)
SELECT
    s.seller_id,
    s.seller_city,
    s.seller_state,
    s.seller_region,
    COUNT(DISTINCT f.order_id) as total_orders,
    COUNT(*) as total_items_sold,
    ROUND(SUM(f.total_item_value), 2) as total_revenue,
    ROUND(AVG(f.total_item_value), 2) as avg_item_value,
    ROUND(AVG(f.delivery_days), 2) as avg_delivery_days,
    ROUND(AVG(f.review_score), 2) as avg_review_score,
    ROUND(
        SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END)::DECIMAL /
        NULLIF(COUNT(*), 0) * 100,
        2
    ) as late_delivery_rate_pct
FROM gold.fact_sales f
INNER JOIN gold.dim_seller s ON f.seller_key = s.seller_key
WHERE f.order_status IN ('delivered', 'shipped')
  AND f.order_date_key >= 20170101
GROUP BY s.seller_id, s.seller_city, s.seller_state, s.seller_region
HAVING COUNT(*) >= 10
ORDER BY total_revenue DESC
LIMIT 20;

\echo ''


-- ============================================================================
-- QUERY 4: Late Delivery Analysis by State
-- ============================================================================

\echo ''
\echo '============================================================================'
\echo 'QUERY 4: Late Delivery Analysis by State'
\echo 'Expected Optimization: idx_fact_sales_late_delivery (partial index)'
\echo '============================================================================'
\echo ''

EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT TEXT)
SELECT
    l.state,
    l.region,
    COUNT(*) as total_deliveries,
    SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END) as late_deliveries,
    ROUND(
        SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END)::DECIMAL /
        NULLIF(COUNT(*), 0) * 100,
        2
    ) as late_delivery_rate_pct,
    ROUND(AVG(f.delivery_days), 2) as avg_delivery_days,
    ROUND(AVG(f.delivery_vs_estimate_days), 2) as avg_delay_days,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.delivery_days) as median_delivery_days,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.delivery_days) as p95_delivery_days
FROM gold.fact_sales f
INNER JOIN gold.dim_location l ON f.location_key = l.location_key
WHERE f.order_status = 'delivered'
  AND f.delivery_date_key IS NOT NULL
GROUP BY l.state, l.region
HAVING COUNT(*) >= 50
ORDER BY late_delivery_rate_pct DESC;

\echo ''


-- ============================================================================
-- QUERY 5: Customer Lifetime Value (CLV) Analysis
-- ============================================================================

\echo ''
\echo '============================================================================'
\echo 'QUERY 5: Customer Lifetime Value (CLV) Analysis'
\echo 'Expected Optimization: idx_fact_sales_customer_date'
\echo '============================================================================'
\echo ''

EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT TEXT)
WITH customer_metrics AS (
    SELECT
        f.customer_key,
        c.customer_state,
        c.customer_region,
        MIN(f.order_date_key) as first_purchase_date,
        MAX(f.order_date_key) as last_purchase_date,
        COUNT(DISTINCT f.order_id) as total_orders,
        COUNT(*) as total_items_purchased,
        SUM(f.total_item_value) as lifetime_value,
        AVG(f.review_score) as avg_review_score,
        AVG(f.delivery_days) as avg_delivery_days
    FROM gold.fact_sales f
    INNER JOIN gold.dim_customer c ON f.customer_key = c.customer_key
    WHERE f.order_status IN ('delivered', 'shipped')
    GROUP BY f.customer_key, c.customer_state, c.customer_region
),
customer_cohorts AS (
    SELECT
        customer_key,
        customer_state,
        customer_region,
        first_purchase_date,
        last_purchase_date,
        total_orders,
        total_items_purchased,
        lifetime_value,
        avg_review_score,
        avg_delivery_days,
        CASE
            WHEN total_orders >= 5 THEN 'High Frequency (5+)'
            WHEN total_orders >= 3 THEN 'Medium Frequency (3-4)'
            WHEN total_orders >= 2 THEN 'Low Frequency (2)'
            ELSE 'One-time Buyer'
        END as customer_segment,
        CASE
            WHEN lifetime_value >= 1000 THEN 'High Value (1000+)'
            WHEN lifetime_value >= 500 THEN 'Medium Value (500-999)'
            ELSE 'Low Value (<500)'
        END as value_segment
    FROM customer_metrics
)
SELECT
    customer_segment,
    value_segment,
    COUNT(*) as customer_count,
    ROUND(AVG(lifetime_value), 2) as avg_clv,
    ROUND(AVG(total_orders), 2) as avg_orders_per_customer,
    ROUND(AVG(total_items_purchased), 2) as avg_items_per_customer,
    ROUND(AVG(avg_review_score), 2) as avg_review_score,
    ROUND(AVG(avg_delivery_days), 2) as avg_delivery_days
FROM customer_cohorts
GROUP BY customer_segment, value_segment
ORDER BY
    CASE customer_segment
        WHEN 'High Frequency (5+)' THEN 1
        WHEN 'Medium Frequency (3-4)' THEN 2
        WHEN 'Low Frequency (2)' THEN 3
        ELSE 4
    END,
    CASE value_segment
        WHEN 'High Value (1000+)' THEN 1
        WHEN 'Medium Value (500-999)' THEN 2
        ELSE 3
    END;

\echo ''


-- ============================================================================
-- QUERY 6: Payment Method Distribution by Product Category
-- ============================================================================

\echo ''
\echo '============================================================================'
\echo 'QUERY 6: Payment Method Distribution by Product Category'
\echo 'Expected Optimization: idx_fact_sales_payment_category'
\echo '============================================================================'
\echo ''

EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT TEXT)
SELECT
    p.category_name_english as product_category,
    pt.payment_type,
    COUNT(*) as total_transactions,
    SUM(f.payment_value) as total_payment_value,
    ROUND(AVG(f.payment_value), 2) as avg_payment_value,
    ROUND(AVG(pt.payment_installments), 2) as avg_installments,
    ROUND(
        COUNT(*)::DECIMAL /
        SUM(COUNT(*)) OVER (PARTITION BY p.category_name_english) * 100,
        2
    ) as pct_of_category_transactions
FROM gold.fact_sales f
INNER JOIN gold.dim_product p ON f.product_key = p.product_key
INNER JOIN gold.dim_payment_type pt ON f.payment_type_key = pt.payment_type_key
WHERE f.order_status IN ('delivered', 'shipped')
  AND p.category_name_english IS NOT NULL
GROUP BY p.category_name_english, pt.payment_type
HAVING SUM(f.payment_value) > 1000
ORDER BY product_category, total_payment_value DESC;

\echo ''


-- ============================================================================
-- QUERY 7: Review Score Impact on Revenue
-- ============================================================================

\echo ''
\echo '============================================================================'
\echo 'QUERY 7: Review Score Impact on Revenue'
\echo 'Expected Optimization: idx_fact_sales_review_product (partial index)'
\echo '============================================================================'
\echo ''

EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT TEXT)
SELECT
    f.review_score,
    COUNT(DISTINCT f.order_id) as total_orders,
    COUNT(*) as total_items,
    ROUND(SUM(f.total_item_value), 2) as total_revenue,
    ROUND(AVG(f.total_item_value), 2) as avg_order_value,
    ROUND(AVG(f.delivery_days), 2) as avg_delivery_days,
    ROUND(
        SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END)::DECIMAL /
        NULLIF(COUNT(*), 0) * 100,
        2
    ) as late_delivery_rate_pct,
    ROUND(
        COUNT(*)::DECIMAL /
        SUM(COUNT(*)) OVER () * 100,
        2
    ) as pct_of_total_orders
FROM gold.fact_sales f
WHERE f.order_status IN ('delivered', 'shipped')
  AND f.review_score IS NOT NULL
GROUP BY f.review_score
ORDER BY f.review_score DESC;

\echo ''


-- ============================================================================
-- QUERY 8: Delivery Performance by Seller Region
-- ============================================================================

\echo ''
\echo '============================================================================'
\echo 'QUERY 8: Delivery Performance by Seller Region'
\echo 'Expected Optimization: idx_fact_sales_seller_delivery (partial index)'
\echo '============================================================================'
\echo ''

EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT TEXT)
WITH seller_delivery_metrics AS (
    SELECT
        s.seller_region,
        s.seller_state,
        COUNT(*) as total_deliveries,
        SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END) as late_deliveries,
        ROUND(AVG(f.delivery_days), 2) as avg_delivery_days,
        ROUND(
            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.delivery_days),
            2
        ) as median_delivery_days,
        ROUND(
            PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.delivery_days),
            2
        ) as p95_delivery_days,
        ROUND(AVG(f.delivery_vs_estimate_days), 2) as avg_delay_days,
        COUNT(DISTINCT f.seller_key) as unique_sellers
    FROM gold.fact_sales f
    INNER JOIN gold.dim_seller s ON f.seller_key = s.seller_key
    WHERE f.order_status = 'delivered'
      AND f.delivery_date_key IS NOT NULL
    GROUP BY s.seller_region, s.seller_state
    HAVING COUNT(*) >= 100
)
SELECT
    seller_region,
    seller_state,
    total_deliveries,
    late_deliveries,
    ROUND(
        (1 - late_deliveries::DECIMAL / NULLIF(total_deliveries, 0)) * 100,
        2
    ) as on_time_delivery_rate_pct,
    avg_delivery_days,
    median_delivery_days,
    p95_delivery_days,
    avg_delay_days,
    unique_sellers,
    RANK() OVER (ORDER BY late_deliveries::DECIMAL / NULLIF(total_deliveries, 0)) as delivery_rank
FROM seller_delivery_metrics
ORDER BY on_time_delivery_rate_pct DESC;

\echo ''
\echo '============================================================================'
\echo 'PERFORMANCE TEST COMPLETED'
\echo '============================================================================'
\echo ''

-- Summary statistics
SELECT
    'fact_sales' as table_name,
    COUNT(*) as total_records,
    pg_size_pretty(pg_total_relation_size('gold.fact_sales')) as total_size,
    pg_size_pretty(pg_relation_size('gold.fact_sales')) as table_size,
    pg_size_pretty(pg_total_relation_size('gold.fact_sales') - pg_relation_size('gold.fact_sales')) as indexes_size
FROM gold.fact_sales;

\timing off
