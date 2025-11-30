-- ============================================================================
-- ANALYTICAL QUERIES - OLIST E-COMMERCE PIPELINE
-- ============================================================================
--
-- This file contains 8 analytical queries addressing key business questions
-- aligned with KPIs defined in CLIENT_REQUIREMENTS.md:
-- - GMV (Gross Merchandise Value)
-- - Delivery Metrics
-- - Seller Performance
-- - Customer Satisfaction
-- - Payment Analysis
--
-- Each query is designed to demonstrate SQL proficiency and will be used
-- for performance optimization testing with EXPLAIN ANALYZE.
--
-- Author: Colaborador A
-- Date: 2025-11-20
-- ============================================================================

-- ============================================================================
-- QUERY 1: Monthly GMV Trend Analysis
-- ============================================================================
-- Business Question: What is the GMV trend by month for 2017-2018?
-- KPI: GMV (Gross Merchandise Value), Total Orders
-- Complexity: Temporal aggregation with multiple metrics
-- Expected Use: Executive dashboard, trend analysis
-- ============================================================================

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

-- Expected result: ~24 rows (12 months x 2 years)
-- Without optimization: Full table scan on fact_sales + date dimension
-- With optimization: Index on (order_status, order_date_key)


-- ============================================================================
-- QUERY 2: Top Revenue by Product Category and Region
-- ============================================================================
-- Business Question: Which product categories generate most revenue in each region?
-- KPI: Revenue by Region, Product Performance
-- Complexity: Multi-table joins, grouping, window functions
-- Expected Use: Regional performance dashboard
-- ============================================================================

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
WHERE total_revenue > 1000  -- Filter out low-volume categories
ORDER BY region, revenue_rank
LIMIT 50;

-- Expected result: Top 10 categories per region (5 regions x 10 = ~50 rows)
-- Without optimization: Multiple full table scans + expensive joins
-- With optimization: Composite index on (location_key, product_key, order_status)


-- ============================================================================
-- QUERY 3: Seller Performance Ranking
-- ============================================================================
-- Business Question: Who are the top 20 sellers by revenue with delivery metrics?
-- KPI: Seller Performance, Delivery Quality
-- Complexity: Aggregation, joins, ranking, conditional logic
-- Expected Use: Seller management dashboard
-- ============================================================================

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
  AND f.order_date_key >= 20170101  -- Year 2017 onwards
GROUP BY s.seller_id, s.seller_city, s.seller_state, s.seller_region
HAVING COUNT(*) >= 10  -- Minimum 10 sales to be ranked
ORDER BY total_revenue DESC
LIMIT 20;

-- Expected result: Top 20 sellers
-- Without optimization: Full table scan + expensive aggregations
-- With optimization: Composite index on (seller_key, order_date_key, order_status)


-- ============================================================================
-- QUERY 4: Late Delivery Analysis by State
-- ============================================================================
-- Business Question: What percentage of deliveries are late in each state?
-- KPI: Delivery Metrics, Operational Efficiency
-- Complexity: Conditional aggregation, geographic grouping
-- Expected Use: Operations dashboard, SLA monitoring
-- ============================================================================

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
HAVING COUNT(*) >= 50  -- Minimum 50 deliveries for statistical significance
ORDER BY late_delivery_rate_pct DESC;

-- Expected result: ~27 states
-- Without optimization: Full table scan with expensive conditional aggregations
-- With optimization: Partial index on (is_late_delivery, location_key) WHERE is_late_delivery = TRUE


-- ============================================================================
-- QUERY 5: Customer Lifetime Value (CLV) Analysis
-- ============================================================================
-- Business Question: What is the CLV and purchase frequency per customer cohort?
-- KPI: Customer Satisfaction, Customer Retention
-- Complexity: Window functions, cohort analysis, temporal grouping
-- Expected Use: Marketing analytics, customer segmentation
-- ============================================================================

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

-- Expected result: ~12 rows (4 frequency segments x 3 value segments)
-- Without optimization: Multiple full scans, expensive window functions
-- With optimization: Composite index on (customer_key, order_date_key, order_status)


-- ============================================================================
-- QUERY 6: Payment Method Distribution by Product Category
-- ============================================================================
-- Business Question: How do payment methods vary across product categories?
-- KPI: Payment Analysis, Financial Planning
-- Complexity: Joins, grouping, pivot logic
-- Expected Use: Finance team analysis
-- ============================================================================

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
HAVING SUM(f.payment_value) > 1000  -- Filter low-volume combinations
ORDER BY product_category, total_payment_value DESC;

-- Expected result: ~200-300 rows (top categories x payment types)
-- Without optimization: Multiple joins + expensive window functions
-- With optimization: Composite index on (payment_type_key, product_key, order_date_key)


-- ============================================================================
-- QUERY 7: Review Score Impact on Revenue
-- ============================================================================
-- Business Question: How does review score correlate with sales volume and value?
-- KPI: Customer Satisfaction, Product Quality
-- Complexity: Aggregation with filtering, statistical analysis
-- Expected Use: Product quality monitoring
-- ============================================================================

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
  AND f.review_score IS NOT NULL  -- Only orders with reviews
GROUP BY f.review_score
ORDER BY f.review_score DESC;

-- Expected result: 5 rows (review scores 1-5)
-- Without optimization: Full table scan filtering NULLs
-- With optimization: Partial index on (review_score, product_key) WHERE review_score IS NOT NULL


-- ============================================================================
-- QUERY 8: Delivery Performance by Seller Region
-- ============================================================================
-- Business Question: Which seller regions have the best on-time delivery rates?
-- KPI: Delivery Metrics, Seller Quality
-- Complexity: Multi-table joins, conditional aggregation, ranking
-- Expected Use: Seller performance benchmarking
-- ============================================================================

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
    HAVING COUNT(*) >= 100  -- Minimum 100 deliveries for significance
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

-- Expected result: ~27 states across 5 regions
-- Without optimization: Full table scan + expensive joins and aggregations
-- With optimization: Composite index on (seller_key, delivery_date_key)

-- ============================================================================
-- END OF ANALYTICAL QUERIES
-- ============================================================================
--
-- Summary:
-- - 8 queries covering all major KPIs
-- - Demonstrates SQL proficiency: JOINs, CTEs, window functions, aggregations
-- - Aligned with business requirements from CLIENT_REQUIREMENTS.md
-- - Ready for EXPLAIN ANALYZE performance testing
--
-- Next Steps:
-- 1. Run EXPLAIN ANALYZE on each query (baseline)
-- 2. Add strategic indexes (see optimization_indexes.sql)
-- 3. Re-run EXPLAIN ANALYZE (optimized)
-- 4. Document performance improvements
-- ============================================================================
