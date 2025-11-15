-- ========================================
-- Database Initialization Script
-- Olist E-Commerce Pipeline
-- ========================================

-- Create schemas for Medallion Architecture
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- Create extension for UUID generation (if needed)
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Create extension for advanced indexing (if needed)
CREATE EXTENSION IF NOT EXISTS btree_gin;

-- Grant permissions
GRANT ALL PRIVILEGES ON SCHEMA bronze TO olist;
GRANT ALL PRIVILEGES ON SCHEMA silver TO olist;
GRANT ALL PRIVILEGES ON SCHEMA gold TO olist;

-- Grant usage on schemas
GRANT USAGE ON SCHEMA bronze TO olist;
GRANT USAGE ON SCHEMA silver TO olist;
GRANT USAGE ON SCHEMA gold TO olist;

-- Set default privileges for future tables
ALTER DEFAULT PRIVILEGES IN SCHEMA bronze GRANT ALL ON TABLES TO olist;
ALTER DEFAULT PRIVILEGES IN SCHEMA silver GRANT ALL ON TABLES TO olist;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT ALL ON TABLES TO olist;

-- Create metadata table to track pipeline executions
CREATE TABLE IF NOT EXISTS public.pipeline_metadata (
    id SERIAL PRIMARY KEY,
    pipeline_name VARCHAR(100) NOT NULL,
    execution_id UUID DEFAULT uuid_generate_v4(),
    status VARCHAR(50) NOT NULL,
    start_time TIMESTAMP NOT NULL DEFAULT NOW(),
    end_time TIMESTAMP,
    records_processed INTEGER,
    error_message TEXT,
    metadata JSONB,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_pipeline_metadata_execution_id ON public.pipeline_metadata(execution_id);
CREATE INDEX idx_pipeline_metadata_status ON public.pipeline_metadata(status);
CREATE INDEX idx_pipeline_metadata_start_time ON public.pipeline_metadata(start_time DESC);

-- Log initialization
INSERT INTO public.pipeline_metadata (pipeline_name, status, records_processed, metadata)
VALUES ('database_init', 'completed', 0, '{"message": "Database initialized successfully"}');

-- Print success message
DO $$
BEGIN
    RAISE NOTICE '✅ Database initialized successfully!';
    RAISE NOTICE '✅ Schemas created: bronze, silver, gold';
    RAISE NOTICE '✅ Extensions enabled: uuid-ossp, btree_gin';
    RAISE NOTICE '✅ Permissions granted to user: olist';
END $$;
