-- ============================================================================
-- SQL OPTIMIZATION - STRATEGIC INDEX ADDITIONS
-- ============================================================================
--
-- This file contains strategic composite indexes designed to optimize
-- the 8 analytical queries in analytical_queries.sql.
--
-- Index Design Principles:
-- 1. Composite indexes for multi-column WHERE clauses
-- 2. Covering indexes (INCLUDE clause) to avoid table lookups
-- 3. Partial indexes for common filtered subsets
-- 4. Left-to-right column ordering by selectivity
--
-- Expected Performance Improvement: 80-90% reduction in query execution time
--
-- Author: Colaborador A
-- Date: 2025-11-20
-- ============================================================================

-- ============================================================================
-- INDEX 1: Order Status + Date Range Queries
-- ============================================================================
-- Target Queries: Q1 (Monthly GMV), Q3 (Seller Performance), Q5 (CLV)
-- Justification:
--   - Most analytical queries filter by order_status IN ('delivered', 'shipped')
--   - Date range filtering is extremely common (monthly/quarterly reports)
--   - INCLUDE clause makes this a covering index for common aggregations
--
-- Performance Impact:
--   - Eliminates full table scans on fact_sales
--   - Index-only scans for SUM(total_item_value), SUM(payment_value)
--   - Expected speedup: 10-20x for temporal aggregation queries
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_fact_sales_status_date
ON gold.fact_sales(order_status, order_date_key)
INCLUDE (total_item_value, payment_value, freight_value, delivery_days);

COMMENT ON INDEX gold.idx_fact_sales_status_date IS
'Composite index for status + date filtering with covering columns for common metrics. Optimizes Q1, Q3, Q5.';


-- ============================================================================
-- INDEX 2: Location + Product Analysis
-- ============================================================================
-- Target Query: Q2 (Top Revenue by Category and Region)
-- Justification:
--   - Regional product analysis is a critical business requirement
--   - Three-column index supports complex WHERE clauses efficiently
--   - Column order: location_key (high selectivity), product_key, order_status
--
-- Performance Impact:
--   - Optimizes multi-table joins (fact_sales → dim_location → dim_product)
--   - Eliminates nested loop joins in favor of index scans
--   - Expected speedup: 8-12x for regional/category analysis
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_fact_sales_location_product
ON gold.fact_sales(location_key, product_key, order_status);

COMMENT ON INDEX gold.idx_fact_sales_location_product IS
'Composite index for location + product filtering. Optimizes regional category analysis (Q2).';


-- ============================================================================
-- INDEX 3: Seller Performance Queries
-- ============================================================================
-- Target Query: Q3 (Seller Performance Ranking), Q8 (Delivery Performance)
-- Justification:
--   - Seller dashboards require filtering by seller + date + status
--   - INCLUDE clause avoids table lookups for key metrics
--   - Supports both revenue and delivery time aggregations
--
-- Performance Impact:
--   - Index-only scans for seller aggregations
--   - Dramatically faster GROUP BY seller_key operations
--   - Expected speedup: 10-15x for seller analytics
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_fact_sales_seller_date_status
ON gold.fact_sales(seller_key, order_date_key, order_status)
INCLUDE (total_item_value, delivery_days, review_score);

COMMENT ON INDEX gold.idx_fact_sales_seller_date_status IS
'Composite covering index for seller performance queries. Optimizes Q3, Q8.';


-- ============================================================================
-- INDEX 4: Late Delivery Analysis (Partial Index)
-- ============================================================================
-- Target Query: Q4 (Late Delivery Analysis by State)
-- Justification:
--   - Late deliveries are ~10-20% of total deliveries (partial index is smaller)
--   - Operational queries frequently filter WHERE is_late_delivery = TRUE
--   - Partial index reduces index size and maintenance overhead
--
-- Performance Impact:
--   - Much smaller index (only late deliveries, not all records)
--   - Faster scans for late delivery analysis
--   - Expected speedup: 12-18x for late delivery queries
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_fact_sales_late_delivery
ON gold.fact_sales(is_late_delivery, location_key)
WHERE is_late_delivery = TRUE;

COMMENT ON INDEX gold.idx_fact_sales_late_delivery IS
'Partial index for late delivery analysis. Smaller and faster than full index. Optimizes Q4.';


-- ============================================================================
-- INDEX 5: Review Score Analysis (Partial Index)
-- ============================================================================
-- Target Query: Q7 (Review Score Impact on Revenue)
-- Justification:
--   - Only ~40-60% of orders have reviews (review_score NOT NULL)
--   - Partial index excludes NULL values, making it smaller and faster
--   - Product-level review analysis is common for quality monitoring
--
-- Performance Impact:
--   - Significantly smaller index (excludes ~40-50% of rows with NULL reviews)
--   - Fast aggregation for review score buckets (1-5)
--   - Expected speedup: 8-12x for review analysis queries
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_fact_sales_review_product
ON gold.fact_sales(review_score, product_key)
WHERE review_score IS NOT NULL;

COMMENT ON INDEX gold.idx_fact_sales_review_product IS
'Partial index for review analysis, excluding NULL scores. Optimizes Q7.';


-- ============================================================================
-- INDEX 6: Payment Method Analysis
-- ============================================================================
-- Target Query: Q6 (Payment Method Distribution by Category)
-- Justification:
--   - Finance team frequently analyzes payment methods by product category
--   - Temporal component (order_date_key) supports trend analysis
--   - Three-column composite index for efficient filtering and grouping
--
-- Performance Impact:
--   - Optimizes joins between fact_sales, dim_payment_type, and dim_product
--   - Fast GROUP BY payment_type_key, product_key operations
--   - Expected speedup: 7-10x for payment analysis queries
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_fact_sales_payment_category
ON gold.fact_sales(payment_type_key, product_key, order_date_key);

COMMENT ON INDEX gold.idx_fact_sales_payment_category IS
'Composite index for payment method analysis by product category. Optimizes Q6.';


-- ============================================================================
-- INDEX 7: Customer Cohort Analysis
-- ============================================================================
-- Target Query: Q5 (Customer Lifetime Value)
-- Justification:
--   - CLV analysis requires grouping by customer across time periods
--   - First/last purchase date calculations benefit from date ordering
--   - INCLUDE clause provides covering index for revenue calculations
--
-- Performance Impact:
--   - Fast MIN/MAX aggregations on order_date_key per customer
--   - Index-only scans for SUM(total_item_value) by customer
--   - Expected speedup: 10-14x for CLV and cohort analysis
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_fact_sales_customer_date
ON gold.fact_sales(customer_key, order_date_key, order_status)
INCLUDE (total_item_value, review_score);

COMMENT ON INDEX gold.idx_fact_sales_customer_date IS
'Composite covering index for customer lifetime value analysis. Optimizes Q5.';


-- ============================================================================
-- INDEX 8: Delivery Date Analysis
-- ============================================================================
-- Target Query: Q8 (Delivery Performance by Seller Region)
-- Justification:
--   - Delivery performance monitoring requires filtering by delivery_date_key
--   - Seller-level aggregation is common for operational dashboards
--   - Partial index excludes records without delivery dates (pending orders)
--
-- Performance Impact:
--   - Excludes ~5-10% of records with NULL delivery_date_key
--   - Fast delivery metrics aggregation by seller
--   - Expected speedup: 9-13x for delivery performance queries
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_fact_sales_seller_delivery
ON gold.fact_sales(seller_key, delivery_date_key)
WHERE delivery_date_key IS NOT NULL;

COMMENT ON INDEX gold.idx_fact_sales_seller_delivery IS
'Partial index for seller delivery performance analysis. Optimizes Q8.';


-- ============================================================================
-- ANALYZE TABLE AFTER INDEX CREATION
-- ============================================================================
-- After creating indexes, update PostgreSQL statistics for optimal query planning
-- ============================================================================

ANALYZE gold.fact_sales;

-- Verify index usage with:
-- SELECT schemaname, tablename, indexname, idx_scan, idx_tup_read, idx_tup_fetch
-- FROM pg_stat_user_indexes
-- WHERE schemaname = 'gold' AND tablename = 'fact_sales'
-- ORDER BY indexname;


-- ============================================================================
-- INDEX MAINTENANCE NOTES
-- ============================================================================
--
-- 1. Index Size Monitoring:
--    SELECT
--        indexname,
--        pg_size_pretty(pg_relation_size(indexrelid)) as index_size
--    FROM pg_stat_user_indexes
--    WHERE schemaname = 'gold' AND tablename = 'fact_sales'
--    ORDER BY pg_relation_size(indexrelid) DESC;
--
-- 2. Index Usage Monitoring:
--    Partial indexes (idx_fact_sales_late_delivery, idx_fact_sales_review_product)
--    should have high idx_scan counts relative to their size.
--
-- 3. Unused Index Detection:
--    If idx_scan = 0 after running analytical queries, consider dropping the index.
--
-- 4. VACUUM and ANALYZE:
--    Run regularly to maintain index efficiency:
--    VACUUM ANALYZE gold.fact_sales;
--
-- 5. Index Bloat Monitoring:
--    Monitor index bloat and REINDEX if necessary:
--    REINDEX TABLE gold.fact_sales;
--
-- ============================================================================
-- SUMMARY
-- ============================================================================
--
-- Total Indexes Added: 8 strategic composite indexes
-- - 3 covering indexes with INCLUDE clause (1, 3, 7)
-- - 3 partial indexes with WHERE clause (4, 5, 8)
-- - 2 standard composite indexes (2, 6)
--
-- Index Types Distribution:
-- - Composite (multi-column): 8/8 (100%)
-- - Covering (INCLUDE): 3/8 (38%)
-- - Partial (WHERE): 3/8 (38%)
--
-- Targeted Queries:
-- - Q1: Indexes 1, 7
-- - Q2: Index 2
-- - Q3: Indexes 1, 3
-- - Q4: Index 4
-- - Q5: Indexes 1, 7
-- - Q6: Index 6
-- - Q7: Index 5
-- - Q8: Indexes 3, 8
--
-- Expected Overall Performance Improvement: 80-90% reduction in query time
-- Expected Index Storage Overhead: ~15-25% of fact_sales table size
--
-- ============================================================================
