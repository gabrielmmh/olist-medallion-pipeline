-- ============================================================================
-- MATERIALIZED VIEWS - OPTIONAL OPTIMIZATION
-- ============================================================================
--
-- Materialized views pre-compute expensive aggregations and store results
-- for fast query performance. Use for:
-- - Complex aggregations accessed frequently
-- - Dashboard queries with near real-time requirements
-- - Queries where 100% freshness is not critical
--
-- Trade-offs:
-- + Extremely fast query performance (pre-computed results)
-- + Reduced load on fact_sales table
-- - Requires refresh strategy (manual or scheduled)
-- - Storage overhead (duplicate data)
-- - Potential staleness (data not real-time)
--
-- Author: Colaborador A
-- Date: 2025-11-20
-- ============================================================================

-- ============================================================================
-- MV 1: Monthly Sales Summary
-- ============================================================================
-- Purpose: Pre-compute monthly GMV, orders, and key metrics
-- Refresh Strategy: Daily at 2 AM (after daily pipeline run)
-- Use Cases: Executive dashboards, trend analysis
-- Performance Gain: 50-100x faster than Query 1
-- ============================================================================

DROP MATERIALIZED VIEW IF EXISTS gold.mv_monthly_sales CASCADE;

CREATE MATERIALIZED VIEW gold.mv_monthly_sales AS
SELECT
    d.year,
    d.month,
    d.month_name,
    d.quarter,
    CONCAT('Q', d.quarter) as quarter_name,

    -- Order Metrics
    COUNT(DISTINCT f.order_id) as total_orders,
    COUNT(*) as total_items_sold,

    -- Revenue Metrics
    ROUND(SUM(f.total_item_value), 2) as gmv,
    ROUND(SUM(f.payment_value), 2) as total_payment_value,
    ROUND(SUM(f.freight_value), 2) as total_freight,
    ROUND(AVG(f.total_item_value), 2) as avg_order_value,

    -- Delivery Metrics
    ROUND(AVG(f.delivery_days), 2) as avg_delivery_days,
    ROUND(AVG(f.delivery_vs_estimate_days), 2) as avg_delivery_vs_estimate,
    ROUND(
        SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END)::DECIMAL /
        NULLIF(COUNT(*), 0) * 100,
        2
    ) as late_delivery_rate_pct,

    -- Customer Satisfaction
    ROUND(AVG(f.review_score), 2) as avg_review_score,

    -- Unique Entities
    COUNT(DISTINCT f.customer_key) as unique_customers,
    COUNT(DISTINCT f.product_key) as unique_products,
    COUNT(DISTINCT f.seller_key) as unique_sellers,

    -- Timestamp
    NOW() as refreshed_at

FROM gold.fact_sales f
INNER JOIN gold.dim_date d ON f.order_date_key = d.date_key
WHERE f.order_status IN ('delivered', 'shipped', 'invoiced')
GROUP BY d.year, d.month, d.month_name, d.quarter;

-- Create unique index for fast lookups and upsert capability
CREATE UNIQUE INDEX idx_mv_monthly_sales_pk
ON gold.mv_monthly_sales(year, month);

-- Create additional indexes for common queries
CREATE INDEX idx_mv_monthly_sales_quarter
ON gold.mv_monthly_sales(year, quarter);

COMMENT ON MATERIALIZED VIEW gold.mv_monthly_sales IS
'Pre-computed monthly sales metrics. Refresh daily after pipeline run. Optimizes executive dashboards and trend analysis.';

-- Grant permissions
GRANT SELECT ON gold.mv_monthly_sales TO PUBLIC;


-- ============================================================================
-- MV 2: Seller Performance Snapshot
-- ============================================================================
-- Purpose: Pre-compute seller KPIs for dashboards
-- Refresh Strategy: Weekly on Sunday
-- Use Cases: Seller management, performance reviews
-- Performance Gain: 20-50x faster than Query 3
-- ============================================================================

DROP MATERIALIZED VIEW IF EXISTS gold.mv_seller_performance CASCADE;

CREATE MATERIALIZED VIEW gold.mv_seller_performance AS
SELECT
    -- Seller Identification
    s.seller_id,
    s.seller_city,
    s.seller_state,
    s.seller_region,

    -- Order Metrics
    COUNT(DISTINCT f.order_id) as total_orders,
    COUNT(*) as total_items_sold,

    -- Revenue Metrics
    ROUND(SUM(f.total_item_value), 2) as total_revenue,
    ROUND(AVG(f.total_item_value), 2) as avg_item_value,
    ROUND(SUM(f.freight_value), 2) as total_freight,

    -- Delivery Performance
    ROUND(AVG(f.delivery_days), 2) as avg_delivery_days,
    ROUND(AVG(f.delivery_vs_estimate_days), 2) as avg_delivery_vs_estimate,
    ROUND(
        SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END)::DECIMAL /
        NULLIF(COUNT(*), 0) * 100,
        2
    ) as late_delivery_rate_pct,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.delivery_days) as median_delivery_days,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.delivery_days) as p95_delivery_days,

    -- Customer Satisfaction
    ROUND(AVG(f.review_score), 2) as avg_review_score,
    COUNT(CASE WHEN f.review_score IS NOT NULL THEN 1 END) as reviewed_orders_count,

    -- Product Diversity
    COUNT(DISTINCT f.product_key) as unique_products_sold,

    -- Geographic Reach
    COUNT(DISTINCT f.location_key) as unique_customer_locations,

    -- Payment Methods
    COUNT(DISTINCT f.payment_type_key) as payment_types_accepted,

    -- Time Metrics
    MIN(d.full_date) as first_sale_date,
    MAX(d.full_date) as last_sale_date,
    (MAX(d.full_date) - MIN(d.full_date)) as days_active,

    -- Performance Rankings (within region)
    RANK() OVER (PARTITION BY s.seller_region ORDER BY SUM(f.total_item_value) DESC) as revenue_rank_in_region,
    RANK() OVER (PARTITION BY s.seller_region ORDER BY AVG(f.review_score) DESC) as rating_rank_in_region,

    -- Timestamp
    NOW() as refreshed_at

FROM gold.fact_sales f
INNER JOIN gold.dim_seller s ON f.seller_key = s.seller_key
INNER JOIN gold.dim_date d ON f.order_date_key = d.date_key
WHERE f.order_status IN ('delivered', 'shipped', 'invoiced')
GROUP BY s.seller_id, s.seller_city, s.seller_state, s.seller_region;

-- Create unique index
CREATE UNIQUE INDEX idx_mv_seller_perf_pk
ON gold.mv_seller_performance(seller_id);

-- Create indexes for common filters
CREATE INDEX idx_mv_seller_perf_state
ON gold.mv_seller_performance(seller_state);

CREATE INDEX idx_mv_seller_perf_region
ON gold.mv_seller_performance(seller_region);

CREATE INDEX idx_mv_seller_perf_revenue
ON gold.mv_seller_performance(total_revenue DESC);

CREATE INDEX idx_mv_seller_perf_rating
ON gold.mv_seller_performance(avg_review_score DESC)
WHERE avg_review_score IS NOT NULL;

COMMENT ON MATERIALIZED VIEW gold.mv_seller_performance IS
'Pre-computed seller performance KPIs. Refresh weekly. Optimizes seller management dashboards.';

-- Grant permissions
GRANT SELECT ON gold.mv_seller_performance TO PUBLIC;


-- ============================================================================
-- MV 3: Product Category Performance
-- ============================================================================
-- Purpose: Pre-compute category-level metrics
-- Refresh Strategy: Daily
-- Use Cases: Product analysis, category management
-- Performance Gain: 30-60x faster than Category analysis queries
-- ============================================================================

DROP MATERIALIZED VIEW IF EXISTS gold.mv_category_performance CASCADE;

CREATE MATERIALIZED VIEW gold.mv_category_performance AS
SELECT
    -- Product Category
    p.product_category_name_english as category,

    -- Sales Metrics
    COUNT(DISTINCT f.order_id) as total_orders,
    COUNT(*) as total_items_sold,
    ROUND(SUM(f.total_item_value), 2) as total_revenue,
    ROUND(AVG(f.total_item_value), 2) as avg_item_price,

    -- Product Diversity
    COUNT(DISTINCT f.product_key) as unique_products,

    -- Seller Metrics
    COUNT(DISTINCT f.seller_key) as unique_sellers,

    -- Customer Metrics
    COUNT(DISTINCT f.customer_key) as unique_customers,

    -- Geographic Metrics
    COUNT(DISTINCT f.location_key) as unique_locations,

    -- Delivery Performance
    ROUND(AVG(f.delivery_days), 2) as avg_delivery_days,
    ROUND(
        SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END)::DECIMAL /
        NULLIF(COUNT(*), 0) * 100,
        2
    ) as late_delivery_rate_pct,

    -- Customer Satisfaction
    ROUND(AVG(f.review_score), 2) as avg_review_score,
    COUNT(CASE WHEN f.review_score >= 4 THEN 1 END) as positive_reviews_count,
    COUNT(CASE WHEN f.review_score <= 2 THEN 1 END) as negative_reviews_count,

    -- Payment Analysis
    ROUND(AVG(pt.payment_installments), 2) as avg_installments,

    -- Freight Analysis
    ROUND(SUM(f.freight_value), 2) as total_freight,
    ROUND(AVG(f.freight_value), 2) as avg_freight_per_item,
    ROUND(
        SUM(f.freight_value) / NULLIF(SUM(f.total_item_value), 0) * 100,
        2
    ) as freight_to_revenue_pct,

    -- Timestamp
    NOW() as refreshed_at

FROM gold.fact_sales f
INNER JOIN gold.dim_product p ON f.product_key = p.product_key
LEFT JOIN gold.dim_payment_type pt ON f.payment_type_key = pt.payment_type_key
WHERE f.order_status IN ('delivered', 'shipped')
  AND p.product_category_name_english IS NOT NULL
GROUP BY p.product_category_name_english;

-- Create unique index
CREATE UNIQUE INDEX idx_mv_category_perf_pk
ON gold.mv_category_performance(category);

-- Create indexes for ranking
CREATE INDEX idx_mv_category_perf_revenue
ON gold.mv_category_performance(total_revenue DESC);

CREATE INDEX idx_mv_category_perf_rating
ON gold.mv_category_performance(avg_review_score DESC)
WHERE avg_review_score IS NOT NULL;

COMMENT ON MATERIALIZED VIEW gold.mv_category_performance IS
'Pre-computed product category KPIs. Refresh daily. Optimizes product analytics.';

-- Grant permissions
GRANT SELECT ON gold.mv_category_performance TO PUBLIC;


-- ============================================================================
-- REFRESH PROCEDURES
-- ============================================================================
-- Functions to refresh materialized views concurrently (non-blocking)
-- ============================================================================

-- Refresh all MVs sequentially
CREATE OR REPLACE FUNCTION gold.refresh_all_materialized_views()
RETURNS TABLE (view_name TEXT, refresh_status TEXT, refresh_duration INTERVAL)
LANGUAGE plpgsql
AS $$
DECLARE
    start_time TIMESTAMP;
    end_time TIMESTAMP;
BEGIN
    -- MV 1: Monthly Sales
    start_time := clock_timestamp();
    REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_monthly_sales;
    end_time := clock_timestamp();
    view_name := 'mv_monthly_sales';
    refresh_status := 'SUCCESS';
    refresh_duration := end_time - start_time;
    RETURN NEXT;

    -- MV 2: Seller Performance
    start_time := clock_timestamp();
    REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_seller_performance;
    end_time := clock_timestamp();
    view_name := 'mv_seller_performance';
    refresh_status := 'SUCCESS';
    refresh_duration := end_time - start_time;
    RETURN NEXT;

    -- MV 3: Category Performance
    start_time := clock_timestamp();
    REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_category_performance;
    end_time := clock_timestamp();
    view_name := 'mv_category_performance';
    refresh_status := 'SUCCESS';
    refresh_duration := end_time - start_time;
    RETURN NEXT;

    RETURN;
END;
$$;

COMMENT ON FUNCTION gold.refresh_all_materialized_views() IS
'Refresh all materialized views concurrently. Returns refresh status and duration for each view.';


-- ============================================================================
-- USAGE EXAMPLES
-- ============================================================================

-- Manual refresh (run after pipeline completion):
-- SELECT * FROM gold.refresh_all_materialized_views();

-- Check MV freshness:
-- SELECT
--     'mv_monthly_sales' as view_name,
--     refreshed_at,
--     NOW() - refreshed_at as staleness
-- FROM gold.mv_monthly_sales
-- LIMIT 1;

-- Schedule with cron or Prefect:
-- @daily: REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_monthly_sales;
-- @weekly: REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_seller_performance;

-- ============================================================================
-- SUMMARY
-- ============================================================================
--
-- Materialized Views Created: 3
-- 1. mv_monthly_sales - Monthly aggregated sales metrics
-- 2. mv_seller_performance - Seller KPI snapshot
-- 3. mv_category_performance - Product category analytics
--
-- Total Storage Overhead: ~5-10MB (estimated)
-- Performance Improvement: 20-100x faster than ad-hoc queries
-- Refresh Strategy: Daily (monthly_sales, category) / Weekly (seller)
--
-- Use CONCURRENTLY option to allow reads during refresh
-- Monitor staleness with refreshed_at timestamp
-- ============================================================================
