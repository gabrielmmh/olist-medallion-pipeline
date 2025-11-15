-- ========================================
-- Gold Layer Tables - Olist E-Commerce
-- Star Schema para Análises OLAP
-- ========================================
-- Modelo dimensional otimizado para análises de vendas

-- Drop tables if exists (para re-execução)
DROP TABLE IF EXISTS gold.fact_sales CASCADE;
DROP TABLE IF EXISTS gold.dim_customer CASCADE;
DROP TABLE IF EXISTS gold.dim_product CASCADE;
DROP TABLE IF EXISTS gold.dim_seller CASCADE;
DROP TABLE IF EXISTS gold.dim_date CASCADE;
DROP TABLE IF EXISTS gold.dim_location CASCADE;
DROP TABLE IF EXISTS gold.dim_payment_type CASCADE;

-- ========================================
-- Dimensão: Clientes
-- ========================================
CREATE TABLE gold.dim_customer (
    customer_key SERIAL PRIMARY KEY,           -- Surrogate key
    customer_id VARCHAR(255) NOT NULL,         -- Natural key
    customer_unique_id VARCHAR(255),
    customer_zip_code VARCHAR(10),
    customer_city VARCHAR(255),
    customer_state CHAR(2),
    customer_region VARCHAR(50),

    -- SCD Type 1 (sempre sobrescreve)
    first_order_date TIMESTAMP,
    total_orders INTEGER DEFAULT 0,
    total_spent DECIMAL(10, 2) DEFAULT 0,

    -- Metadata
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    -- Unique constraint no natural key
    CONSTRAINT uq_gold_customer_nk UNIQUE (customer_id)
);

CREATE INDEX idx_gold_dim_customer_state ON gold.dim_customer(customer_state);
CREATE INDEX idx_gold_dim_customer_region ON gold.dim_customer(customer_region);
CREATE INDEX idx_gold_dim_customer_city ON gold.dim_customer(customer_city);

-- ========================================
-- Dimensão: Produtos
-- ========================================
CREATE TABLE gold.dim_product (
    product_key SERIAL PRIMARY KEY,            -- Surrogate key
    product_id VARCHAR(255) NOT NULL,          -- Natural key
    product_category_name VARCHAR(255),
    product_category_name_english VARCHAR(255),
    product_weight_g INTEGER,
    product_length_cm INTEGER,
    product_height_cm INTEGER,
    product_width_cm INTEGER,
    product_volume_cm3 INTEGER,
    product_weight_kg DECIMAL(10, 3),

    -- Aggregated metrics
    total_sales INTEGER DEFAULT 0,
    avg_price DECIMAL(10, 2),
    avg_review_score DECIMAL(3, 2),

    -- Metadata
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_gold_product_nk UNIQUE (product_id)
);

CREATE INDEX idx_gold_dim_product_category ON gold.dim_product(product_category_name_english);

-- ========================================
-- Dimensão: Vendedores
-- ========================================
CREATE TABLE gold.dim_seller (
    seller_key SERIAL PRIMARY KEY,             -- Surrogate key
    seller_id VARCHAR(255) NOT NULL,           -- Natural key
    seller_zip_code VARCHAR(10),
    seller_city VARCHAR(255),
    seller_state CHAR(2),
    seller_region VARCHAR(50),

    -- Aggregated metrics
    total_items_sold INTEGER DEFAULT 0,
    total_revenue DECIMAL(10, 2) DEFAULT 0,
    avg_review_score DECIMAL(3, 2),

    -- Metadata
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_gold_seller_nk UNIQUE (seller_id)
);

CREATE INDEX idx_gold_dim_seller_state ON gold.dim_seller(seller_state);
CREATE INDEX idx_gold_dim_seller_region ON gold.dim_seller(seller_region);

-- ========================================
-- Dimensão: Data (Tempo)
-- ========================================
CREATE TABLE gold.dim_date (
    date_key INTEGER PRIMARY KEY,              -- YYYYMMDD format
    full_date DATE NOT NULL,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    month INTEGER NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    week INTEGER NOT NULL,
    day_of_month INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,              -- 0=Monday, 6=Sunday
    day_name VARCHAR(20) NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    is_holiday BOOLEAN DEFAULT FALSE,

    -- Metadata
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_gold_date_full_date UNIQUE (full_date)
);

CREATE INDEX idx_gold_dim_date_year_month ON gold.dim_date(year, month);
CREATE INDEX idx_gold_dim_date_quarter ON gold.dim_date(year, quarter);

-- ========================================
-- Dimensão: Localização
-- ========================================
CREATE TABLE gold.dim_location (
    location_key SERIAL PRIMARY KEY,           -- Surrogate key
    city VARCHAR(255) NOT NULL,
    state CHAR(2) NOT NULL,
    region VARCHAR(50) NOT NULL,
    zip_code_prefix VARCHAR(10),

    -- Metadata
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_gold_location_nk UNIQUE (city, state)
);

CREATE INDEX idx_gold_dim_location_state ON gold.dim_location(state);
CREATE INDEX idx_gold_dim_location_region ON gold.dim_location(region);

-- ========================================
-- Dimensão: Tipo de Pagamento
-- ========================================
CREATE TABLE gold.dim_payment_type (
    payment_type_key SERIAL PRIMARY KEY,       -- Surrogate key
    payment_type VARCHAR(50) NOT NULL,
    payment_installments INTEGER NOT NULL DEFAULT 1,

    -- Descriptive attributes
    payment_type_description VARCHAR(255),
    is_credit BOOLEAN,
    allows_installments BOOLEAN,

    -- Metadata
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_gold_payment_type_nk UNIQUE (payment_type, payment_installments)
);

CREATE INDEX idx_gold_dim_payment_type ON gold.dim_payment_type(payment_type);

-- ========================================
-- Tabela Fato: Vendas
-- ========================================
CREATE TABLE gold.fact_sales (
    sale_key BIGSERIAL PRIMARY KEY,            -- Surrogate key

    -- Foreign keys para dimensões
    customer_key INTEGER NOT NULL REFERENCES gold.dim_customer(customer_key),
    product_key INTEGER NOT NULL REFERENCES gold.dim_product(product_key),
    seller_key INTEGER NOT NULL REFERENCES gold.dim_seller(seller_key),
    order_date_key INTEGER NOT NULL REFERENCES gold.dim_date(date_key),
    delivery_date_key INTEGER REFERENCES gold.dim_date(date_key),
    location_key INTEGER NOT NULL REFERENCES gold.dim_location(location_key),
    payment_type_key INTEGER NOT NULL REFERENCES gold.dim_payment_type(payment_type_key),

    -- Degenerate dimensions (não justificam dimensão própria)
    order_id VARCHAR(255) NOT NULL,
    order_item_id INTEGER NOT NULL,
    order_status VARCHAR(50) NOT NULL,

    -- Métricas aditivas (podem ser somadas)
    item_quantity INTEGER DEFAULT 1,            -- Quantidade (geralmente 1 no Olist)
    item_price DECIMAL(10, 2) NOT NULL,
    freight_value DECIMAL(10, 2) NOT NULL,
    total_item_value DECIMAL(10, 2) NOT NULL,   -- price + freight
    payment_value DECIMAL(10, 2) NOT NULL,

    -- Métricas semi-aditivas (não podem ser somadas em todas dimensões)
    review_score INTEGER,                       -- 1-5 ou NULL

    -- Métricas não-aditivas (derivadas, não podem ser somadas)
    delivery_days INTEGER,                      -- Dias para entrega
    delivery_vs_estimate_days INTEGER,          -- Diferença vs. estimativa
    is_late_delivery BOOLEAN,                   -- Entrega atrasada?

    -- Timestamps (para drill-down temporal)
    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_delivered_timestamp TIMESTAMP,

    -- Metadata
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    -- Constraints
    CONSTRAINT chk_gold_item_price_positive CHECK (item_price >= 0),
    CONSTRAINT chk_gold_freight_positive CHECK (freight_value >= 0),
    CONSTRAINT chk_gold_payment_positive CHECK (payment_value > 0),
    CONSTRAINT chk_gold_review_score CHECK (review_score IS NULL OR review_score BETWEEN 1 AND 5),
    CONSTRAINT uq_gold_fact_sales_nk UNIQUE (order_id, order_item_id)
);

-- Índices para otimizar queries OLAP
CREATE INDEX idx_gold_fact_sales_customer ON gold.fact_sales(customer_key);
CREATE INDEX idx_gold_fact_sales_product ON gold.fact_sales(product_key);
CREATE INDEX idx_gold_fact_sales_seller ON gold.fact_sales(seller_key);
CREATE INDEX idx_gold_fact_sales_order_date ON gold.fact_sales(order_date_key);
CREATE INDEX idx_gold_fact_sales_delivery_date ON gold.fact_sales(delivery_date_key);
CREATE INDEX idx_gold_fact_sales_location ON gold.fact_sales(location_key);
CREATE INDEX idx_gold_fact_sales_payment ON gold.fact_sales(payment_type_key);
CREATE INDEX idx_gold_fact_sales_status ON gold.fact_sales(order_status);

-- Índice composto para queries temporais comuns
CREATE INDEX idx_gold_fact_sales_date_customer ON gold.fact_sales(order_date_key, customer_key);
CREATE INDEX idx_gold_fact_sales_date_product ON gold.fact_sales(order_date_key, product_key);

-- ========================================
-- Metadata Tables
-- ========================================

-- Tabela de log de carga Gold
CREATE TABLE IF NOT EXISTS gold.load_log (
    load_id SERIAL PRIMARY KEY,
    table_name VARCHAR(100) NOT NULL,
    records_loaded INTEGER,
    records_updated INTEGER,
    records_rejected INTEGER,
    execution_time_seconds DECIMAL(10, 2),
    status VARCHAR(20),
    error_message TEXT,
    started_at TIMESTAMP,
    completed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_gold_load_log_table ON gold.load_log(table_name);
CREATE INDEX idx_gold_load_log_date ON gold.load_log(completed_at);

-- Tabela de qualidade de dados Gold
CREATE TABLE IF NOT EXISTS gold.data_quality_metrics (
    metric_id SERIAL PRIMARY KEY,
    table_name VARCHAR(100) NOT NULL,
    metric_name VARCHAR(100) NOT NULL,
    metric_value DECIMAL(10, 2),
    metric_description TEXT,
    measured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_gold_dq_table ON gold.data_quality_metrics(table_name);
CREATE INDEX idx_gold_dq_date ON gold.data_quality_metrics(measured_at);

-- ========================================
-- Grant permissions
-- ========================================
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA gold TO olist;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA gold TO olist;

-- ========================================
-- Comentários descritivos
-- ========================================

COMMENT ON TABLE gold.dim_customer IS 'Dimensão de clientes com SCD Type 1';
COMMENT ON TABLE gold.dim_product IS 'Dimensão de produtos com métricas agregadas';
COMMENT ON TABLE gold.dim_seller IS 'Dimensão de vendedores com métricas agregadas';
COMMENT ON TABLE gold.dim_date IS 'Dimensão de tempo pré-populada';
COMMENT ON TABLE gold.dim_location IS 'Dimensão de localização geográfica';
COMMENT ON TABLE gold.dim_payment_type IS 'Dimensão de tipos de pagamento';
COMMENT ON TABLE gold.fact_sales IS 'Tabela fato de vendas (grain: um item de pedido)';

COMMENT ON COLUMN gold.fact_sales.sale_key IS 'Chave surrogate da venda';
COMMENT ON COLUMN gold.fact_sales.order_id IS 'Degenerate dimension: ID do pedido';
COMMENT ON COLUMN gold.fact_sales.item_quantity IS 'Quantidade do item (geralmente 1)';
COMMENT ON COLUMN gold.fact_sales.total_item_value IS 'Valor total = price + freight';
COMMENT ON COLUMN gold.fact_sales.review_score IS 'Score de avaliação (1-5 ou NULL)';
