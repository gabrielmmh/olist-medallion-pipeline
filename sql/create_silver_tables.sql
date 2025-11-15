-- ========================================
-- Silver Layer Tables - Olist E-Commerce
-- ========================================
-- Tabelas limpas, normalizadas e enriquecidas

-- Drop tables if exists (para re-execução)
DROP TABLE IF EXISTS silver.customers CASCADE;
DROP TABLE IF EXISTS silver.sellers CASCADE;
DROP TABLE IF EXISTS silver.products CASCADE;
DROP TABLE IF EXISTS silver.orders CASCADE;
DROP TABLE IF EXISTS silver.order_items CASCADE;
DROP TABLE IF EXISTS silver.order_payments CASCADE;
DROP TABLE IF EXISTS silver.order_reviews CASCADE;

-- ========================================
-- Customers (Clientes)
-- ========================================
CREATE TABLE silver.customers (
    customer_id VARCHAR(255) PRIMARY KEY,
    customer_unique_id VARCHAR(255) NOT NULL,
    customer_zip_code VARCHAR(10) NOT NULL,           -- Formato normalizado XXXXX-XXX
    customer_city VARCHAR(255) NOT NULL,              -- Nome padronizado
    customer_state CHAR(2) NOT NULL,                  -- Código UF padronizado
    customer_region VARCHAR(50),                      -- Norte, Nordeste, Sul, Sudeste, Centro-Oeste

    -- Metadata
    first_order_date TIMESTAMP,
    total_orders INTEGER DEFAULT 0,
    total_spent DECIMAL(10, 2) DEFAULT 0,

    -- Audit
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    -- Constraints
    CONSTRAINT chk_state_length CHECK (LENGTH(customer_state) = 2)
);

CREATE INDEX idx_silver_customers_state ON silver.customers(customer_state);
CREATE INDEX idx_silver_customers_city ON silver.customers(customer_city);
CREATE INDEX idx_silver_customers_unique ON silver.customers(customer_unique_id);

-- ========================================
-- Sellers (Vendedores)
-- ========================================
CREATE TABLE silver.sellers (
    seller_id VARCHAR(255) PRIMARY KEY,
    seller_zip_code VARCHAR(10) NOT NULL,
    seller_city VARCHAR(255) NOT NULL,
    seller_state CHAR(2) NOT NULL,
    seller_region VARCHAR(50),

    -- Metadata agregada
    total_items_sold INTEGER DEFAULT 0,
    total_revenue DECIMAL(10, 2) DEFAULT 0,
    avg_review_score DECIMAL(3, 2),
    total_orders INTEGER DEFAULT 0,

    -- Audit
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_silver_sellers_state ON silver.sellers(seller_state);

-- ========================================
-- Products (Produtos)
-- ========================================
CREATE TABLE silver.products (
    product_id VARCHAR(255) PRIMARY KEY,
    product_category_name VARCHAR(255),
    product_category_name_english VARCHAR(255),      -- Categoria traduzida
    product_name_length INTEGER,
    product_description_length INTEGER,
    product_photos_qty INTEGER,
    product_weight_g INTEGER,
    product_length_cm INTEGER,
    product_height_cm INTEGER,
    product_width_cm INTEGER,

    -- Calculated fields
    product_volume_cm3 INTEGER,                      -- length * height * width
    product_weight_kg DECIMAL(10, 3),                -- weight_g / 1000
    price_category VARCHAR(50),                      -- 'budget', 'mid', 'premium'

    -- Metadata
    total_sales INTEGER DEFAULT 0,
    avg_price DECIMAL(10, 2),
    avg_review_score DECIMAL(3, 2),

    -- Audit
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_silver_products_category ON silver.products(product_category_name_english);
CREATE INDEX idx_silver_products_price_category ON silver.products(price_category);

-- ========================================
-- Orders (Pedidos)
-- ========================================
CREATE TABLE silver.orders (
    order_id VARCHAR(255) PRIMARY KEY,
    customer_id VARCHAR(255) NOT NULL REFERENCES silver.customers(customer_id),
    order_status VARCHAR(50) NOT NULL,

    -- Timestamps normalizados (UTC)
    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,

    -- Calculated fields
    days_to_carrier INTEGER,                         -- delivered_carrier - purchase
    days_to_delivery INTEGER,                        -- delivered_customer - purchase
    delivery_vs_estimate INTEGER,                    -- delivered_customer - estimated (negativo = antecipado)
    is_late_delivery BOOLEAN,                        -- delivered > estimated

    -- Order year/month for partitioning queries
    order_year INTEGER,
    order_month INTEGER,
    order_quarter INTEGER,
    order_day_of_week INTEGER,                       -- 0=Monday, 6=Sunday

    -- Metadata
    total_items INTEGER DEFAULT 0,
    total_value DECIMAL(10, 2) DEFAULT 0,
    total_freight DECIMAL(10, 2) DEFAULT 0,
    payment_type VARCHAR(50),
    payment_installments INTEGER,

    -- Audit
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    -- Constraints
    CONSTRAINT chk_order_status CHECK (order_status IN (
        'delivered', 'shipped', 'canceled', 'unavailable',
        'processing', 'approved', 'invoiced', 'created'
    ))
);

CREATE INDEX idx_silver_orders_customer ON silver.orders(customer_id);
CREATE INDEX idx_silver_orders_status ON silver.orders(order_status);
CREATE INDEX idx_silver_orders_purchase_date ON silver.orders(order_purchase_timestamp);
CREATE INDEX idx_silver_orders_year_month ON silver.orders(order_year, order_month);

-- ========================================
-- Order Items (Itens de Pedido)
-- ========================================
CREATE TABLE silver.order_items (
    order_id VARCHAR(255) NOT NULL REFERENCES silver.orders(order_id),
    order_item_id INTEGER NOT NULL,
    product_id VARCHAR(255) NOT NULL REFERENCES silver.products(product_id),
    seller_id VARCHAR(255) NOT NULL REFERENCES silver.sellers(seller_id),

    shipping_limit_date TIMESTAMP,
    price DECIMAL(10, 2) NOT NULL,
    freight_value DECIMAL(10, 2) NOT NULL,

    -- Calculated fields
    total_value DECIMAL(10, 2) NOT NULL,             -- price + freight_value

    -- Audit
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (order_id, order_item_id),

    -- Constraints
    CONSTRAINT chk_price_positive CHECK (price >= 0),
    CONSTRAINT chk_freight_positive CHECK (freight_value >= 0)
);

CREATE INDEX idx_silver_order_items_product ON silver.order_items(product_id);
CREATE INDEX idx_silver_order_items_seller ON silver.order_items(seller_id);

-- ========================================
-- Order Payments (Pagamentos)
-- ========================================
CREATE TABLE silver.order_payments (
    payment_id SERIAL PRIMARY KEY,
    order_id VARCHAR(255) NOT NULL REFERENCES silver.orders(order_id),
    payment_sequential INTEGER NOT NULL,
    payment_type VARCHAR(50) NOT NULL,
    payment_installments INTEGER NOT NULL DEFAULT 1,
    payment_value DECIMAL(10, 2) NOT NULL,

    -- Audit
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    -- Constraints
    CONSTRAINT chk_payment_type CHECK (payment_type IN (
        'credit_card', 'boleto', 'voucher', 'debit_card', 'not_defined'
    )),
    CONSTRAINT chk_installments_positive CHECK (payment_installments > 0),
    CONSTRAINT chk_payment_value_positive CHECK (payment_value > 0)
);

CREATE INDEX idx_silver_payments_order ON silver.order_payments(order_id);
CREATE INDEX idx_silver_payments_type ON silver.order_payments(payment_type);

-- ========================================
-- Order Reviews (Avaliações)
-- ========================================
CREATE TABLE silver.order_reviews (
    review_id VARCHAR(255) PRIMARY KEY,
    order_id VARCHAR(255) NOT NULL REFERENCES silver.orders(order_id),
    review_score INTEGER NOT NULL,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TIMESTAMP NOT NULL,
    review_answer_timestamp TIMESTAMP NOT NULL,

    -- Calculated fields
    has_comment BOOLEAN,                              -- TRUE if has title or message
    comment_length INTEGER,                           -- Length of comment message
    days_to_review INTEGER,                          -- Days between delivery and review

    -- Audit
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    -- Constraints
    CONSTRAINT chk_review_score CHECK (review_score BETWEEN 1 AND 5)
);

CREATE INDEX idx_silver_reviews_order ON silver.order_reviews(order_id);
CREATE INDEX idx_silver_reviews_score ON silver.order_reviews(review_score);
CREATE INDEX idx_silver_reviews_creation_date ON silver.order_reviews(review_creation_date);

-- ========================================
-- Data Quality Metadata Table
-- ========================================
CREATE TABLE IF NOT EXISTS silver.data_quality_metrics (
    metric_id SERIAL PRIMARY KEY,
    table_name VARCHAR(100) NOT NULL,
    metric_name VARCHAR(100) NOT NULL,
    metric_value DECIMAL(10, 2),
    metric_description TEXT,
    measured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_silver_dq_table ON silver.data_quality_metrics(table_name);
CREATE INDEX idx_silver_dq_date ON silver.data_quality_metrics(measured_at);

-- ========================================
-- Transformation Log Table
-- ========================================
CREATE TABLE IF NOT EXISTS silver.transformation_log (
    log_id SERIAL PRIMARY KEY,
    transformation_name VARCHAR(100) NOT NULL,
    source_table VARCHAR(100),
    target_table VARCHAR(100),
    records_read INTEGER,
    records_written INTEGER,
    records_rejected INTEGER,
    execution_time_seconds DECIMAL(10, 2),
    status VARCHAR(20),
    error_message TEXT,
    started_at TIMESTAMP,
    completed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_silver_transform_log_name ON silver.transformation_log(transformation_name);
CREATE INDEX idx_silver_transform_log_date ON silver.transformation_log(completed_at);

-- ========================================
-- Grant permissions
-- ========================================
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA silver TO olist;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA silver TO olist;
