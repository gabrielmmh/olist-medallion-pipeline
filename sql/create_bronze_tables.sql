-- ========================================
-- Bronze Layer Tables - Olist E-Commerce
-- ========================================
-- Raw data tables (unchanged from source)
-- Created: 2025-11-14
-- Author: Colaborador A

-- Drop existing tables if they exist (for development)
DROP TABLE IF EXISTS bronze.raw_customers CASCADE;
DROP TABLE IF EXISTS bronze.raw_geolocation CASCADE;
DROP TABLE IF EXISTS bronze.raw_order_items CASCADE;
DROP TABLE IF EXISTS bronze.raw_order_payments CASCADE;
DROP TABLE IF EXISTS bronze.raw_order_reviews CASCADE;
DROP TABLE IF EXISTS bronze.raw_orders CASCADE;
DROP TABLE IF EXISTS bronze.raw_products CASCADE;
DROP TABLE IF EXISTS bronze.raw_sellers CASCADE;
DROP TABLE IF EXISTS bronze.raw_category_translation CASCADE;

-- ========================================
-- 1. raw_customers
-- ========================================
CREATE TABLE bronze.raw_customers (
    customer_id VARCHAR(255) PRIMARY KEY,
    customer_unique_id VARCHAR(255) NOT NULL,
    customer_zip_code_prefix VARCHAR(10) NOT NULL,
    customer_city VARCHAR(255) NOT NULL,
    customer_state VARCHAR(2) NOT NULL,

    -- Metadata columns
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(255) DEFAULT 'olist_customers_dataset.csv'
);

CREATE INDEX idx_bronze_customers_unique_id ON bronze.raw_customers(customer_unique_id);
CREATE INDEX idx_bronze_customers_zip ON bronze.raw_customers(customer_zip_code_prefix);
CREATE INDEX idx_bronze_customers_state ON bronze.raw_customers(customer_state);

COMMENT ON TABLE bronze.raw_customers IS 'Raw customer data from Olist';

-- ========================================
-- 2. raw_geolocation
-- ========================================
CREATE TABLE bronze.raw_geolocation (
    id SERIAL PRIMARY KEY,
    geolocation_zip_code_prefix VARCHAR(10) NOT NULL,
    geolocation_lat DECIMAL(10, 8),
    geolocation_lng DECIMAL(11, 8),
    geolocation_city VARCHAR(255),
    geolocation_state VARCHAR(2),

    -- Metadata columns
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(255) DEFAULT 'olist_geolocation_dataset.csv'
);

CREATE INDEX idx_bronze_geo_zip ON bronze.raw_geolocation(geolocation_zip_code_prefix);
CREATE INDEX idx_bronze_geo_state ON bronze.raw_geolocation(geolocation_state);

COMMENT ON TABLE bronze.raw_geolocation IS 'Raw geolocation data for Brazilian ZIP codes';

-- ========================================
-- 3. raw_order_items
-- ========================================
CREATE TABLE bronze.raw_order_items (
    order_id VARCHAR(255) NOT NULL,
    order_item_id INTEGER NOT NULL,
    product_id VARCHAR(255) NOT NULL,
    seller_id VARCHAR(255) NOT NULL,
    shipping_limit_date TIMESTAMP,
    price DECIMAL(10, 2),
    freight_value DECIMAL(10, 2),

    -- Metadata columns
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(255) DEFAULT 'olist_order_items_dataset.csv',

    PRIMARY KEY (order_id, order_item_id)
);

CREATE INDEX idx_bronze_order_items_order ON bronze.raw_order_items(order_id);
CREATE INDEX idx_bronze_order_items_product ON bronze.raw_order_items(product_id);
CREATE INDEX idx_bronze_order_items_seller ON bronze.raw_order_items(seller_id);

COMMENT ON TABLE bronze.raw_order_items IS 'Raw order items data (products in each order)';

-- ========================================
-- 4. raw_order_payments
-- ========================================
CREATE TABLE bronze.raw_order_payments (
    order_id VARCHAR(255) NOT NULL,
    payment_sequential INTEGER NOT NULL,
    payment_type VARCHAR(50),
    payment_installments INTEGER,
    payment_value DECIMAL(10, 2),

    -- Metadata columns
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(255) DEFAULT 'olist_order_payments_dataset.csv',

    PRIMARY KEY (order_id, payment_sequential)
);

CREATE INDEX idx_bronze_payments_order ON bronze.raw_order_payments(order_id);
CREATE INDEX idx_bronze_payments_type ON bronze.raw_order_payments(payment_type);

COMMENT ON TABLE bronze.raw_order_payments IS 'Raw payment data for orders';

-- ========================================
-- 5. raw_order_reviews
-- ========================================
CREATE TABLE bronze.raw_order_reviews (
    review_id VARCHAR(255) PRIMARY KEY,
    order_id VARCHAR(255) NOT NULL,
    review_score INTEGER,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TIMESTAMP,
    review_answer_timestamp TIMESTAMP,

    -- Metadata columns
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(255) DEFAULT 'olist_order_reviews_dataset.csv'
);

CREATE INDEX idx_bronze_reviews_order ON bronze.raw_order_reviews(order_id);
CREATE INDEX idx_bronze_reviews_score ON bronze.raw_order_reviews(review_score);

COMMENT ON TABLE bronze.raw_order_reviews IS 'Raw customer reviews data';

-- ========================================
-- 6. raw_orders
-- ========================================
CREATE TABLE bronze.raw_orders (
    order_id VARCHAR(255) PRIMARY KEY,
    customer_id VARCHAR(255) NOT NULL,
    order_status VARCHAR(50),
    order_purchase_timestamp TIMESTAMP,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,

    -- Metadata columns
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(255) DEFAULT 'olist_orders_dataset.csv'
);

CREATE INDEX idx_bronze_orders_customer ON bronze.raw_orders(customer_id);
CREATE INDEX idx_bronze_orders_status ON bronze.raw_orders(order_status);
CREATE INDEX idx_bronze_orders_purchase_date ON bronze.raw_orders(order_purchase_timestamp);

COMMENT ON TABLE bronze.raw_orders IS 'Raw orders data (main fact table)';

-- ========================================
-- 7. raw_products
-- ========================================
CREATE TABLE bronze.raw_products (
    product_id VARCHAR(255) PRIMARY KEY,
    product_category_name VARCHAR(255),
    product_name_lenght INTEGER,
    product_description_lenght INTEGER,
    product_photos_qty INTEGER,
    product_weight_g INTEGER,
    product_length_cm INTEGER,
    product_height_cm INTEGER,
    product_width_cm INTEGER,

    -- Metadata columns
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(255) DEFAULT 'olist_products_dataset.csv'
);

CREATE INDEX idx_bronze_products_category ON bronze.raw_products(product_category_name);

COMMENT ON TABLE bronze.raw_products IS 'Raw products catalog data';

-- ========================================
-- 8. raw_sellers
-- ========================================
CREATE TABLE bronze.raw_sellers (
    seller_id VARCHAR(255) PRIMARY KEY,
    seller_zip_code_prefix VARCHAR(10),
    seller_city VARCHAR(255),
    seller_state VARCHAR(2),

    -- Metadata columns
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(255) DEFAULT 'olist_sellers_dataset.csv'
);

CREATE INDEX idx_bronze_sellers_zip ON bronze.raw_sellers(seller_zip_code_prefix);
CREATE INDEX idx_bronze_sellers_state ON bronze.raw_sellers(seller_state);

COMMENT ON TABLE bronze.raw_sellers IS 'Raw sellers data';

-- ========================================
-- 9. raw_category_translation
-- ========================================
CREATE TABLE bronze.raw_category_translation (
    product_category_name VARCHAR(255) PRIMARY KEY,
    product_category_name_english VARCHAR(255) NOT NULL,

    -- Metadata columns
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file VARCHAR(255) DEFAULT 'product_category_name_translation.csv'
);

COMMENT ON TABLE bronze.raw_category_translation IS 'Product category translations (PT -> EN)';

-- ========================================
-- Grant permissions
-- ========================================
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA bronze TO olist;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA bronze TO olist;

-- ========================================
-- Summary
-- ========================================
DO $$
DECLARE
    table_count INTEGER;
BEGIN
    SELECT COUNT(*) INTO table_count
    FROM information_schema.tables
    WHERE table_schema = 'bronze';

    RAISE NOTICE '========================================';
    RAISE NOTICE 'Bronze Layer Tables Created Successfully!';
    RAISE NOTICE 'Total tables: %', table_count;
    RAISE NOTICE '========================================';
END $$;
