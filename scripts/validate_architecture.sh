#!/bin/bash

# ============================================================================
# Olist Data Pipeline - Automated Architecture Validation Script
# ============================================================================
# Este script valida automaticamente toda a arquitetura do projeto
#
# Uso: ./scripts/validate_architecture.sh
# ============================================================================

set -e  # Exit on error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Counters
TESTS_PASSED=0
TESTS_FAILED=0
TESTS_WARNING=0

# Helper functions
print_header() {
    echo -e "\n${BLUE}============================================${NC}"
    echo -e "${BLUE}$1${NC}"
    echo -e "${BLUE}============================================${NC}\n"
}

print_test() {
    echo -e "${YELLOW}[TEST]${NC} $1"
}

print_pass() {
    echo -e "${GREEN}[PASS]${NC} $1"
    ((TESTS_PASSED++))
}

print_fail() {
    echo -e "${RED}[FAIL]${NC} $1"
    ((TESTS_FAILED++))
}

print_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
    ((TESTS_WARNING++))
}

print_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

# ============================================================================
# TEST 1: Docker Services
# ============================================================================
test_docker_services() {
    print_header "TEST 1: Docker Services Health"

    print_test "Checking if Docker is running..."
    if docker info > /dev/null 2>&1; then
        print_pass "Docker is running"
    else
        print_fail "Docker is not running"
        return 1
    fi

    print_test "Checking if Docker Compose is available..."
    if docker compose version > /dev/null 2>&1; then
        print_pass "Docker Compose is available"
    else
        print_fail "Docker Compose is not available"
        return 1
    fi

    print_test "Checking PostgreSQL container..."
    if docker compose ps postgres | grep -q "Up"; then
        print_pass "PostgreSQL is running"
    else
        print_fail "PostgreSQL is not running"
    fi

    print_test "Checking Grafana container..."
    if docker compose ps grafana | grep -q "Up"; then
        print_pass "Grafana is running"
    else
        print_fail "Grafana is not running"
    fi

    print_test "Checking Prometheus container..."
    if docker compose ps prometheus | grep -q "Up"; then
        print_pass "Prometheus is running"
    else
        print_fail "Prometheus is not running"
    fi

    print_test "Checking RabbitMQ container..."
    if docker compose ps rabbitmq | grep -q "Up"; then
        print_pass "RabbitMQ is running"
    else
        print_fail "RabbitMQ is not running"
    fi
}

# ============================================================================
# TEST 2: PostgreSQL Database
# ============================================================================
test_postgresql() {
    print_header "TEST 2: PostgreSQL Database"

    print_test "Testing PostgreSQL connection..."
    if docker compose exec -T postgres psql -U olist_user -d olist_db -c "SELECT 1;" > /dev/null 2>&1; then
        print_pass "PostgreSQL connection successful"
    else
        print_fail "Cannot connect to PostgreSQL"
        return 1
    fi

    print_test "Checking Bronze schema..."
    if docker compose exec -T postgres psql -U olist_user -d olist_db -c "\dn" | grep -q "bronze"; then
        print_pass "Bronze schema exists"
    else
        print_fail "Bronze schema missing"
    fi

    print_test "Checking Silver schema..."
    if docker compose exec -T postgres psql -U olist_user -d olist_db -c "\dn" | grep -q "silver"; then
        print_pass "Silver schema exists"
    else
        print_fail "Silver schema missing"
    fi

    print_test "Checking Gold schema..."
    if docker compose exec -T postgres psql -U olist_user -d olist_db -c "\dn" | grep -q "gold"; then
        print_pass "Gold schema exists"
    else
        print_fail "Gold schema missing"
    fi

    print_test "Checking Bronze tables..."
    BRONZE_TABLES=$(docker compose exec -T postgres psql -U olist_user -d olist_db -t -c "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'bronze';")
    if [ "$BRONZE_TABLES" -ge 7 ]; then
        print_pass "Bronze tables exist ($BRONZE_TABLES tables)"
    else
        print_warn "Bronze tables incomplete ($BRONZE_TABLES/7)"
    fi

    print_test "Checking Silver tables..."
    SILVER_TABLES=$(docker compose exec -T postgres psql -U olist_user -d olist_db -t -c "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'silver';")
    if [ "$SILVER_TABLES" -ge 7 ]; then
        print_pass "Silver tables exist ($SILVER_TABLES tables)"
    else
        print_warn "Silver tables incomplete ($SILVER_TABLES/7)"
    fi

    print_test "Checking Gold tables..."
    GOLD_TABLES=$(docker compose exec -T postgres psql -U olist_user -d olist_db -t -c "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'gold';")
    if [ "$GOLD_TABLES" -ge 7 ]; then
        print_pass "Gold tables exist ($GOLD_TABLES tables)"
    else
        print_warn "Gold tables incomplete ($GOLD_TABLES/7)"
    fi
}

# ============================================================================
# TEST 3: Data Validation
# ============================================================================
test_data_validation() {
    print_header "TEST 3: Data Validation"

    print_test "Checking Bronze data..."
    BRONZE_COUNT=$(docker compose exec -T postgres psql -U olist_user -d olist_db -t -c "SELECT COUNT(*) FROM bronze.raw_orders;" 2>/dev/null || echo "0")
    BRONZE_COUNT=$(echo $BRONZE_COUNT | tr -d ' ')
    if [ "$BRONZE_COUNT" -gt 0 ]; then
        print_pass "Bronze layer has data ($BRONZE_COUNT records in raw_orders)"
    else
        print_warn "Bronze layer is empty (run pipeline first)"
    fi

    print_test "Checking Silver data..."
    SILVER_COUNT=$(docker compose exec -T postgres psql -U olist_user -d olist_db -t -c "SELECT COUNT(*) FROM silver.orders;" 2>/dev/null || echo "0")
    SILVER_COUNT=$(echo $SILVER_COUNT | tr -d ' ')
    if [ "$SILVER_COUNT" -gt 0 ]; then
        print_pass "Silver layer has data ($SILVER_COUNT records in orders)"
    else
        print_warn "Silver layer is empty (run pipeline first)"
    fi

    print_test "Checking Gold fact_sales..."
    GOLD_COUNT=$(docker compose exec -T postgres psql -U olist_user -d olist_db -t -c "SELECT COUNT(*) FROM gold.fact_sales;" 2>/dev/null || echo "0")
    GOLD_COUNT=$(echo $GOLD_COUNT | tr -d ' ')
    if [ "$GOLD_COUNT" -gt 0 ]; then
        print_pass "Gold layer has data ($GOLD_COUNT records in fact_sales)"
    else
        print_warn "Gold layer is empty (run pipeline first)"
    fi

    if [ "$GOLD_COUNT" -gt 0 ]; then
        print_test "Validating referential integrity (customer_key)..."
        ORPHAN_COUNT=$(docker compose exec -T postgres psql -U olist_user -d olist_db -t -c "SELECT COUNT(*) FROM gold.fact_sales f WHERE NOT EXISTS (SELECT 1 FROM gold.dim_customer c WHERE c.customer_key = f.customer_key);" 2>/dev/null || echo "0")
        ORPHAN_COUNT=$(echo $ORPHAN_COUNT | tr -d ' ')
        if [ "$ORPHAN_COUNT" -eq 0 ]; then
            print_pass "No orphan customer_key foreign keys"
        else
            print_fail "Found $ORPHAN_COUNT orphan customer_key foreign keys"
        fi

        print_test "Validating referential integrity (product_key)..."
        ORPHAN_COUNT=$(docker compose exec -T postgres psql -U olist_user -d olist_db -t -c "SELECT COUNT(*) FROM gold.fact_sales f WHERE NOT EXISTS (SELECT 1 FROM gold.dim_product p WHERE p.product_key = f.product_key);" 2>/dev/null || echo "0")
        ORPHAN_COUNT=$(echo $ORPHAN_COUNT | tr -d ' ')
        if [ "$ORPHAN_COUNT" -eq 0 ]; then
            print_pass "No orphan product_key foreign keys"
        else
            print_fail "Found $ORPHAN_COUNT orphan product_key foreign keys"
        fi
    fi
}

# ============================================================================
# TEST 4: Prometheus Metrics
# ============================================================================
test_prometheus() {
    print_header "TEST 4: Prometheus Metrics"

    print_test "Checking Prometheus accessibility..."
    if curl -s http://localhost:9090/-/healthy > /dev/null 2>&1; then
        print_pass "Prometheus is accessible"
    else
        print_fail "Cannot access Prometheus"
        return 1
    fi

    print_test "Checking Prometheus targets..."
    TARGETS=$(curl -s http://localhost:9090/api/v1/targets 2>/dev/null | grep -o '"health":"up"' | wc -l || echo "0")
    if [ "$TARGETS" -gt 0 ]; then
        print_pass "Prometheus has $TARGETS healthy targets"
    else
        print_warn "Prometheus has no healthy targets (pipeline may not be running)"
    fi

    print_test "Checking if pipeline metrics exist..."
    METRICS=$(curl -s http://localhost:9090/api/v1/label/__name__/values 2>/dev/null | grep -o "olist_" | wc -l || echo "0")
    if [ "$METRICS" -gt 0 ]; then
        print_pass "Pipeline metrics exist ($METRICS olist_* metrics)"
    else
        print_warn "No pipeline metrics found (run pipeline first)"
    fi
}

# ============================================================================
# TEST 5: Grafana Dashboards
# ============================================================================
test_grafana() {
    print_header "TEST 5: Grafana Dashboards"

    print_test "Checking Grafana accessibility..."
    if curl -s http://localhost:3000/api/health > /dev/null 2>&1; then
        print_pass "Grafana is accessible"
    else
        print_fail "Cannot access Grafana"
        return 1
    fi

    print_test "Checking dashboard files..."
    DASHBOARD_COUNT=$(ls -1 docker/grafana/dashboards/*.json 2>/dev/null | wc -l || echo "0")
    if [ "$DASHBOARD_COUNT" -eq 4 ]; then
        print_pass "4 dashboard JSON files exist"
    else
        print_fail "Expected 4 dashboards, found $DASHBOARD_COUNT"
    fi

    print_test "Validating dashboard JSON syntax..."
    VALID_DASHBOARDS=0
    for dashboard in docker/grafana/dashboards/*.json; do
        if python3 -c "import json; json.load(open('$dashboard'))" 2>/dev/null; then
            ((VALID_DASHBOARDS++))
        fi
    done
    if [ "$VALID_DASHBOARDS" -eq "$DASHBOARD_COUNT" ]; then
        print_pass "All dashboard JSON files are valid"
    else
        print_fail "Some dashboard JSON files are invalid"
    fi
}

# ============================================================================
# TEST 6: RabbitMQ
# ============================================================================
test_rabbitmq() {
    print_header "TEST 6: RabbitMQ"

    print_test "Checking RabbitMQ accessibility..."
    if curl -s http://localhost:15672/api/overview > /dev/null 2>&1; then
        print_pass "RabbitMQ Management UI is accessible"
    else
        print_fail "Cannot access RabbitMQ Management UI"
        return 1
    fi

    print_test "Checking RabbitMQ queues..."
    # This requires rabbitmqadmin or API credentials
    # For now, just check if the service is up
    if docker compose exec -T rabbitmq rabbitmqctl list_queues > /dev/null 2>&1; then
        QUEUE_COUNT=$(docker compose exec -T rabbitmq rabbitmqctl list_queues 2>/dev/null | wc -l || echo "0")
        if [ "$QUEUE_COUNT" -gt 1 ]; then
            print_pass "RabbitMQ has queues configured ($QUEUE_COUNT queues)"
        else
            print_warn "RabbitMQ has no queues (run init_rabbitmq.py first)"
        fi
    else
        print_warn "Cannot query RabbitMQ queues"
    fi
}

# ============================================================================
# TEST 7: SQL Optimizations
# ============================================================================
test_sql_optimizations() {
    print_header "TEST 7: SQL Optimizations"

    print_test "Checking if optimization files exist..."
    if [ -f "sql/analytical_queries.sql" ]; then
        print_pass "analytical_queries.sql exists"
    else
        print_fail "analytical_queries.sql missing"
    fi

    if [ -f "sql/optimization_indexes.sql" ]; then
        print_pass "optimization_indexes.sql exists"
    else
        print_fail "optimization_indexes.sql missing"
    fi

    if [ -f "sql/materialized_views.sql" ]; then
        print_pass "materialized_views.sql exists"
    else
        print_fail "materialized_views.sql missing"
    fi

    print_test "Checking if indexes are created..."
    INDEX_COUNT=$(docker compose exec -T postgres psql -U olist_user -d olist_db -t -c "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = 'gold' AND indexname LIKE 'idx_%';" 2>/dev/null || echo "0")
    INDEX_COUNT=$(echo $INDEX_COUNT | tr -d ' ')
    if [ "$INDEX_COUNT" -ge 8 ]; then
        print_pass "Optimization indexes exist ($INDEX_COUNT indexes)"
    else
        print_warn "Optimization indexes not created ($INDEX_COUNT/8, run optimization_indexes.sql)"
    fi

    print_test "Checking if materialized views are created..."
    MV_COUNT=$(docker compose exec -T postgres psql -U olist_user -d olist_db -t -c "SELECT COUNT(*) FROM pg_matviews WHERE schemaname = 'gold';" 2>/dev/null || echo "0")
    MV_COUNT=$(echo $MV_COUNT | tr -d ' ')
    if [ "$MV_COUNT" -ge 3 ]; then
        print_pass "Materialized views exist ($MV_COUNT MVs)"
    else
        print_warn "Materialized views not created ($MV_COUNT/3, run materialized_views.sql)"
    fi
}

# ============================================================================
# TEST 8: Configuration Files
# ============================================================================
test_configuration() {
    print_header "TEST 8: Configuration Files"

    print_test "Checking .env file..."
    if [ -f ".env" ]; then
        print_pass ".env file exists"
    else
        print_fail ".env file missing (copy from .env.example)"
    fi

    print_test "Checking RabbitMQ queue config..."
    if [ -f "config/queues.yaml" ]; then
        print_pass "config/queues.yaml exists"
    else
        print_fail "config/queues.yaml missing"
    fi

    print_test "Checking Prometheus config..."
    if [ -f "docker/prometheus/prometheus.yml" ]; then
        print_pass "prometheus.yml exists"
    else
        print_fail "prometheus.yml missing"
    fi

    print_test "Checking Grafana provisioning..."
    if [ -f "docker/grafana/provisioning/datasources/datasources.yml" ]; then
        print_pass "Grafana datasources.yml exists"
    else
        print_fail "Grafana datasources.yml missing"
    fi
}

# ============================================================================
# TEST 9: Python Dependencies
# ============================================================================
test_python_dependencies() {
    print_header "TEST 9: Python Dependencies"

    print_test "Checking if requirements.txt exists..."
    if [ -f "requirements.txt" ]; then
        print_pass "requirements.txt exists"
    else
        print_fail "requirements.txt missing"
    fi

    print_test "Checking critical Python files..."
    CRITICAL_FILES=(
        "src/observability/metrics.py"
        "src/common/rabbitmq.py"
        "src/orchestration/bronze_consumer.py"
        "src/orchestration/silver_consumer.py"
        "src/orchestration/gold_consumer.py"
        "src/orchestration/pipeline_dispatcher.py"
        "scripts/init_rabbitmq.py"
    )

    MISSING_FILES=0
    for file in "${CRITICAL_FILES[@]}"; do
        if [ -f "$file" ]; then
            print_pass "$file exists"
        else
            print_fail "$file missing"
            ((MISSING_FILES++))
        fi
    done

    if [ "$MISSING_FILES" -eq 0 ]; then
        print_info "All critical Python files exist"
    else
        print_warn "$MISSING_FILES critical files missing"
    fi
}

# ============================================================================
# SUMMARY
# ============================================================================
print_summary() {
    print_header "VALIDATION SUMMARY"

    TOTAL_TESTS=$((TESTS_PASSED + TESTS_FAILED + TESTS_WARNING))

    echo -e "${GREEN}Passed:  $TESTS_PASSED${NC}"
    echo -e "${RED}Failed:  $TESTS_FAILED${NC}"
    echo -e "${YELLOW}Warnings: $TESTS_WARNING${NC}"
    echo -e "Total:   $TOTAL_TESTS\n"

    if [ "$TESTS_FAILED" -eq 0 ]; then
        echo -e "${GREEN}✅ Architecture validation PASSED!${NC}\n"
        return 0
    else
        echo -e "${RED}❌ Architecture validation FAILED!${NC}\n"
        echo -e "${YELLOW}Please fix the issues above and run the script again.${NC}\n"
        return 1
    fi
}

# ============================================================================
# MAIN EXECUTION
# ============================================================================
main() {
    echo -e "${BLUE}"
    echo "============================================"
    echo "  Olist Data Pipeline - Architecture Validation"
    echo "============================================"
    echo -e "${NC}\n"

    print_info "Starting validation..."
    echo ""

    # Run all tests
    test_docker_services
    test_postgresql
    test_data_validation
    test_prometheus
    test_grafana
    test_rabbitmq
    test_sql_optimizations
    test_configuration
    test_python_dependencies

    # Print summary
    print_summary

    # Return exit code based on failures
    if [ "$TESTS_FAILED" -eq 0 ]; then
        exit 0
    else
        exit 1
    fi
}

# Run main function
main
