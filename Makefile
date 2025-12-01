# ==========================================
# Olist E-Commerce Data Pipeline - Makefile
# ==========================================

.PHONY: help setup up down restart logs clean test pipeline db-shell db-reset create-indexes validate-data init-rabbitmq workers-up workers-down pipeline-rabbitmq

# Default target
.DEFAULT_GOAL := help

# Colors
BLUE := \033[0;34m
GREEN := \033[0;32m
YELLOW := \033[0;33m
RED := \033[0;31m
NC := \033[0m

# ==========================================
# Help
# ==========================================

help: ## Show this help message
	@echo "$(BLUE)Olist E-Commerce Data Pipeline - Available Commands$(NC)"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  $(GREEN)%-20s$(NC) %s\n", $$1, $$2}'
	@echo ""

# ==========================================
# Setup & Docker
# ==========================================

setup: ## Initial setup (create .env from example)
	@if [ ! -f .env ]; then \
		cp .env.example .env; \
		echo "$(GREEN)✓ Created .env file$(NC)"; \
	else \
		echo "$(YELLOW)⚠ .env already exists$(NC)"; \
	fi

build: ## Build Docker images
	@echo "$(BLUE)Building Docker images...$(NC)"
	@docker compose build

up: ## Start all services (including RabbitMQ)
	@echo "$(BLUE)Starting services...$(NC)"
	@docker compose up -d postgres prefect-server prefect-agent prometheus grafana rabbitmq pushgateway
	@echo "$(GREEN)✓ Services started$(NC)"
	@echo ""
	@echo "$(BLUE)Access services at:$(NC)"
	@echo "  Prefect UI:    http://localhost:4200"
	@echo "  Grafana:       http://localhost:3000 (admin/admin123)"
	@echo "  Prometheus:    http://localhost:9090"
	@echo "  RabbitMQ:      http://localhost:15672 (olist/olist123)"
	@echo "  PostgreSQL:    localhost:5432 (olist/olist123)"

down: ## Stop all services
	@echo "$(BLUE)Stopping services...$(NC)"
	@docker compose down
	@echo "$(GREEN)✓ Services stopped$(NC)"

restart: down up ## Restart all services

ps: ## Show running containers
	@docker compose ps

logs: ## Show logs from all services (use: make logs SERVICE=postgres for specific service)
	@docker compose logs -f $(SERVICE)

# ==========================================
# Database
# ==========================================

db-shell: ## Open PostgreSQL shell
	@docker compose exec postgres psql -U olist -d olist_db

db-reset: ## Reset database (⚠️ DELETES ALL DATA!)
	@echo "$(RED)⚠️  WARNING: This will DELETE ALL DATA!$(NC)"
	@echo -n "Are you sure? [y/N] " && read ans && [ $${ans:-N} = y ]
	@echo "$(BLUE)Resetting database...$(NC)"
	@docker compose exec -T postgres psql -U olist -d olist_db < scripts/init_db.sql
	@echo "$(GREEN)✓ Database reset complete$(NC)"

create-tables: ## Create all database tables (Bronze, Silver, Gold)
	@echo "$(BLUE)Creating database tables...$(NC)"
	@docker compose exec -T postgres psql -U olist -d olist_db < sql/create_bronze_tables.sql
	@docker compose exec -T postgres psql -U olist -d olist_db < sql/create_silver_tables.sql
	@docker compose exec -T postgres psql -U olist -d olist_db < sql/create_gold_tables.sql
	@echo "$(GREEN)✓ All tables created$(NC)"

create-indexes: ## Create optimization indexes for Gold layer
	@echo "$(BLUE)Creating optimization indexes...$(NC)"
	@docker compose exec -T postgres psql -U olist -d olist_db < sql/optimization_indexes.sql
	@echo "$(GREEN)✓ Indexes created$(NC)"

validate-data: ## Validate data integrity across all layers
	@echo "$(BLUE)Validating data integrity...$(NC)"
	@docker compose exec -T postgres psql -U olist -d olist_db -c "\
		SELECT 'Bronze' as layer, \
			(SELECT COUNT(*) FROM bronze.raw_customers) + \
			(SELECT COUNT(*) FROM bronze.raw_sellers) + \
			(SELECT COUNT(*) FROM bronze.raw_products) + \
			(SELECT COUNT(*) FROM bronze.raw_orders) + \
			(SELECT COUNT(*) FROM bronze.raw_order_items) + \
			(SELECT COUNT(*) FROM bronze.raw_order_payments) + \
			(SELECT COUNT(*) FROM bronze.raw_order_reviews) as total_records \
		UNION ALL \
		SELECT 'Silver', \
			(SELECT COUNT(*) FROM silver.customers) + \
			(SELECT COUNT(*) FROM silver.sellers) + \
			(SELECT COUNT(*) FROM silver.products) + \
			(SELECT COUNT(*) FROM silver.orders) + \
			(SELECT COUNT(*) FROM silver.order_items) + \
			(SELECT COUNT(*) FROM silver.order_payments) + \
			(SELECT COUNT(*) FROM silver.order_reviews) \
		UNION ALL \
		SELECT 'Gold', \
			(SELECT COUNT(*) FROM gold.fact_sales) + \
			(SELECT COUNT(*) FROM gold.dim_customer) + \
			(SELECT COUNT(*) FROM gold.dim_product) + \
			(SELECT COUNT(*) FROM gold.dim_seller) + \
			(SELECT COUNT(*) FROM gold.dim_date) + \
			(SELECT COUNT(*) FROM gold.dim_location) + \
			(SELECT COUNT(*) FROM gold.dim_payment_type);"
	@echo "$(GREEN)✓ Validation complete$(NC)"

# ==========================================
# Pipeline (Prefect Flows)
# ==========================================

pipeline: ## Run complete pipeline (Bronze → Silver → Gold) with Prefect
	@echo "$(BLUE)Running complete pipeline with Prefect...$(NC)"
	@docker compose run --rm pipeline python -m src.orchestration.flows --flow full

bronze: ## Run Bronze layer only (Prefect)
	@echo "$(BLUE)Running Bronze layer...$(NC)"
	@docker compose run --rm pipeline python -m src.orchestration.flows --flow bronze

silver: ## Run Silver layer only (Prefect)
	@echo "$(BLUE)Running Silver layer...$(NC)"
	@docker compose run --rm pipeline python -m src.orchestration.flows --flow silver

gold: ## Run Gold layer only (Prefect)
	@echo "$(BLUE)Running Gold layer...$(NC)"
	@docker compose run --rm pipeline python -m src.orchestration.flows --flow gold

shell: ## Open shell in pipeline container
	@docker compose run --rm pipeline bash

# ==========================================
# RabbitMQ & Hybrid Pipeline
# ==========================================

init-rabbitmq: ## Initialize RabbitMQ topology (exchanges, queues, bindings)
	@echo "$(BLUE)Initializing RabbitMQ topology...$(NC)"
	@docker compose run --rm pipeline python scripts/init_rabbitmq.py
	@echo "$(GREEN)✓ RabbitMQ topology initialized$(NC)"

workers-up: ## Start RabbitMQ workers (bronze x3, silver x2, gold x2)
	@echo "$(BLUE)Starting RabbitMQ workers...$(NC)"
	@docker compose up -d bronze-worker silver-worker gold-worker
	@echo "$(GREEN)✓ Workers started$(NC)"
	@docker compose ps | grep worker

workers-down: ## Stop RabbitMQ workers
	@echo "$(BLUE)Stopping RabbitMQ workers...$(NC)"
	@docker compose stop bronze-worker silver-worker gold-worker
	@echo "$(GREEN)✓ Workers stopped$(NC)"

workers-logs: ## Show workers logs
	@docker compose logs -f bronze-worker silver-worker gold-worker

pipeline-rabbitmq: ## Run hybrid pipeline (Prefect + RabbitMQ workers)
	@echo "$(BLUE)Running hybrid pipeline (Prefect + RabbitMQ)...$(NC)"
	@docker compose run --rm pipeline python -m src.orchestration.flows --flow rabbitmq

# ==========================================
# Development
# ==========================================

test: ## Run all tests
	@echo "$(BLUE)Running tests...$(NC)"
	@docker compose run --rm pipeline pytest tests/ -v

lint: ## Run code linting
	@echo "$(BLUE)Running linter...$(NC)"
	@docker compose run --rm pipeline flake8 src/ tests/ --max-line-length=100

format: ## Format code with Black
	@echo "$(BLUE)Formatting code...$(NC)"
	@docker compose run --rm pipeline black src/ tests/

clean: ## Clean temporary files
	@echo "$(BLUE)Cleaning temporary files...$(NC)"
	@find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	@find . -type f -name "*.pyc" -delete 2>/dev/null || true
	@find . -type f -name "*.pyo" -delete 2>/dev/null || true
	@find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
	@find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	@echo "$(GREEN)✓ Cleaned$(NC)"

# ==========================================
# Quick Workflows
# ==========================================

run-all: db-reset create-tables pipeline test ## Full workflow: reset DB, create tables, run pipeline, test
	@echo "$(GREEN)✓ Complete workflow finished!$(NC)"

fresh-start: down up db-reset create-tables ## Fresh start: restart services, reset DB, create tables
	@echo "$(GREEN)✓ Fresh start complete! Ready to run pipeline.$(NC)"
