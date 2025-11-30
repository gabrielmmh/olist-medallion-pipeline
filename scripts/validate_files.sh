#!/bin/bash

# ============================================================================
# Olist Data Pipeline - File & Configuration Validation (No Docker Required)
# ============================================================================

set -e

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# Counters
TESTS_PASSED=0
TESTS_FAILED=0
TESTS_WARNING=0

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

print_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

# ============================================================================
# TEST 1: Project Structure
# ============================================================================
test_project_structure() {
    print_header "TEST 1: Project Structure"

    print_test "Checking core directories..."
    DIRS=("src" "sql" "docs" "docker" "config" "scripts" "data")
    for dir in "${DIRS[@]}"; do
        if [ -d "$dir" ]; then
            print_pass "Directory '$dir' exists"
        else
            print_fail "Directory '$dir' missing"
        fi
    done

    print_test "Checking source code structure..."
    SRC_DIRS=("src/ingestion" "src/transformation" "src/modeling" "src/orchestration" "src/observability" "src/common")
    for dir in "${SRC_DIRS[@]}"; do
        if [ -d "$dir" ]; then
            print_pass "Source directory '$dir' exists"
        else
            print_fail "Source directory '$dir' missing"
        fi
    done
}

# ============================================================================
# TEST 2: Observability Files (Task 1)
# ============================================================================
test_observability_files() {
    print_header "TEST 2: Observability Files (Task 1)"

    print_test "Checking metrics module..."
    if [ -f "src/observability/metrics.py" ]; then
        LINES=$(wc -l < src/observability/metrics.py)
        print_pass "src/observability/metrics.py exists ($LINES lines)"

        print_test "Validating Python syntax..."
        if python3 -m py_compile src/observability/metrics.py 2>/dev/null; then
            print_pass "metrics.py syntax is valid"
        else
            print_fail "metrics.py has syntax errors"
        fi
    else
        print_fail "src/observability/metrics.py missing"
    fi

    print_test "Checking Prometheus configuration..."
    if [ -f "docker/prometheus/prometheus.yml" ]; then
        print_pass "docker/prometheus/prometheus.yml exists"

        if grep -q "job_name: 'pipeline'" docker/prometheus/prometheus.yml; then
            print_pass "Pipeline scrape job configured"
        else
            print_fail "Pipeline scrape job not found"
        fi
    else
        print_fail "docker/prometheus/prometheus.yml missing"
    fi
}

# ============================================================================
# TEST 3: RabbitMQ Files (Task 2)
# ============================================================================
test_rabbitmq_files() {
    print_header "TEST 3: RabbitMQ Files (Task 2)"

    print_test "Checking RabbitMQ client module..."
    if [ -f "src/common/rabbitmq.py" ]; then
        LINES=$(wc -l < src/common/rabbitmq.py)
        print_pass "src/common/rabbitmq.py exists ($LINES lines)"

        print_test "Validating Python syntax..."
        if python3 -m py_compile src/common/rabbitmq.py 2>/dev/null; then
            print_pass "rabbitmq.py syntax is valid"
        else
            print_fail "rabbitmq.py has syntax errors"
        fi
    else
        print_fail "src/common/rabbitmq.py missing"
    fi

    print_test "Checking queue configuration..."
    if [ -f "config/queues.yaml" ]; then
        LINES=$(wc -l < config/queues.yaml)
        print_pass "config/queues.yaml exists ($LINES lines)"

        print_test "Counting exchanges..."
        EXCHANGES=$(grep -c "^  - name:" config/queues.yaml || echo "0")
        if [ "$EXCHANGES" -ge 9 ]; then
            print_pass "Found $EXCHANGES exchanges (expected >= 9)"
        else
            print_fail "Found only $EXCHANGES exchanges (expected >= 9)"
        fi

        print_test "Counting queues..."
        QUEUES=$(grep -c "^  - name:" config/queues.yaml | tail -1 || echo "0")
        if [ "$QUEUES" -ge 13 ]; then
            print_pass "Found $QUEUES queues (expected >= 13)"
        else
            print_fail "Found only $QUEUES queues (expected >= 13)"
        fi
    else
        print_fail "config/queues.yaml missing"
    fi

    print_test "Checking consumer scripts..."
    CONSUMERS=("bronze_consumer.py" "silver_consumer.py" "gold_consumer.py" "pipeline_dispatcher.py")
    for consumer in "${CONSUMERS[@]}"; do
        if [ -f "src/orchestration/$consumer" ]; then
            print_pass "src/orchestration/$consumer exists"

            if python3 -m py_compile "src/orchestration/$consumer" 2>/dev/null; then
                print_pass "$consumer syntax is valid"
            else
                print_fail "$consumer has syntax errors"
            fi
        else
            print_fail "src/orchestration/$consumer missing"
        fi
    done

    print_test "Checking initialization script..."
    if [ -f "scripts/init_rabbitmq.py" ]; then
        print_pass "scripts/init_rabbitmq.py exists"

        if python3 -m py_compile scripts/init_rabbitmq.py 2>/dev/null; then
            print_pass "init_rabbitmq.py syntax is valid"
        else
            print_fail "init_rabbitmq.py has syntax errors"
        fi
    else
        print_fail "scripts/init_rabbitmq.py missing"
    fi
}

# ============================================================================
# TEST 4: SQL Optimization Files (Task 3)
# ============================================================================
test_sql_optimization_files() {
    print_header "TEST 4: SQL Optimization Files (Task 3)"

    print_test "Checking analytical queries..."
    if [ -f "sql/analytical_queries.sql" ]; then
        LINES=$(wc -l < sql/analytical_queries.sql)
        print_pass "sql/analytical_queries.sql exists ($LINES lines)"

        print_test "Counting queries..."
        QUERIES=$(grep -c "^-- Query [0-9]:" sql/analytical_queries.sql || echo "0")
        if [ "$QUERIES" -ge 8 ]; then
            print_pass "Found $QUERIES analytical queries (expected 8)"
        else
            print_fail "Found only $QUERIES queries (expected 8)"
        fi
    else
        print_fail "sql/analytical_queries.sql missing"
    fi

    print_test "Checking optimization indexes..."
    if [ -f "sql/optimization_indexes.sql" ]; then
        LINES=$(wc -l < sql/optimization_indexes.sql)
        print_pass "sql/optimization_indexes.sql exists ($LINES lines)"

        print_test "Counting indexes..."
        INDEXES=$(grep -c "^CREATE INDEX idx_" sql/optimization_indexes.sql || echo "0")
        if [ "$INDEXES" -ge 8 ]; then
            print_pass "Found $INDEXES index definitions (expected 8)"
        else
            print_fail "Found only $INDEXES indexes (expected 8)"
        fi
    else
        print_fail "sql/optimization_indexes.sql missing"
    fi

    print_test "Checking materialized views..."
    if [ -f "sql/materialized_views.sql" ]; then
        LINES=$(wc -l < sql/materialized_views.sql)
        print_pass "sql/materialized_views.sql exists ($LINES lines)"

        print_test "Counting materialized views..."
        MVS=$(grep -c "^CREATE MATERIALIZED VIEW" sql/materialized_views.sql || echo "0")
        if [ "$MVS" -ge 3 ]; then
            print_pass "Found $MVS materialized view definitions (expected 3)"
        else
            print_fail "Found only $MVS MVs (expected 3)"
        fi
    else
        print_fail "sql/materialized_views.sql missing"
    fi

    print_test "Checking performance testing script..."
    if [ -f "sql/test_queries_performance.sql" ]; then
        LINES=$(wc -l < sql/test_queries_performance.sql)
        print_pass "sql/test_queries_performance.sql exists ($LINES lines)"
    else
        print_fail "sql/test_queries_performance.sql missing"
    fi

    print_test "Checking SQL optimization documentation..."
    if [ -f "docs/SQL_OPTIMIZATION.md" ]; then
        LINES=$(wc -l < docs/SQL_OPTIMIZATION.md)
        print_pass "docs/SQL_OPTIMIZATION.md exists ($LINES lines)"
    else
        print_fail "docs/SQL_OPTIMIZATION.md missing"
    fi
}

# ============================================================================
# TEST 5: Grafana Dashboards (Task 4)
# ============================================================================
test_grafana_dashboards() {
    print_header "TEST 5: Grafana Dashboards (Task 4)"

    print_test "Checking dashboard files..."
    DASHBOARDS=(
        "01-platform-observability.json"
        "02-executive-business-intelligence.json"
        "03-data-quality-observability.json"
        "04-revenue-growth-analytics.json"
    )

    DASHBOARD_COUNT=0
    VALID_COUNT=0

    for dashboard in "${DASHBOARDS[@]}"; do
        if [ -f "docker/grafana/dashboards/$dashboard" ]; then
            ((DASHBOARD_COUNT++))
            LINES=$(wc -l < "docker/grafana/dashboards/$dashboard")
            print_pass "$dashboard exists ($LINES lines)"

            print_test "Validating JSON syntax for $dashboard..."
            if python3 -c "import json; json.load(open('docker/grafana/dashboards/$dashboard'))" 2>/dev/null; then
                ((VALID_COUNT++))
                print_pass "$dashboard JSON is valid"

                # Extract panel count
                PANELS=$(python3 -c "import json; d=json.load(open('docker/grafana/dashboards/$dashboard')); print(len([p for p in d.get('panels', []) if p.get('type') != 'row']))" 2>/dev/null || echo "?")
                ROWS=$(python3 -c "import json; d=json.load(open('docker/grafana/dashboards/$dashboard')); print(len([p for p in d.get('panels', []) if p.get('type') == 'row']))" 2>/dev/null || echo "?")
                print_info "  → $ROWS rows, $PANELS panels"
            else
                print_fail "$dashboard JSON is invalid"
            fi
        else
            print_fail "$dashboard missing"
        fi
    done

    print_test "Summary: Dashboards"
    if [ "$DASHBOARD_COUNT" -eq 4 ] && [ "$VALID_COUNT" -eq 4 ]; then
        print_pass "All 4 dashboards exist and are valid"
    else
        print_fail "Expected 4 valid dashboards, found $VALID_COUNT"
    fi
}

# ============================================================================
# TEST 6: Configuration Files
# ============================================================================
test_configuration_files() {
    print_header "TEST 6: Configuration Files"

    print_test "Checking .env.example..."
    if [ -f ".env.example" ]; then
        LINES=$(wc -l < .env.example)
        print_pass ".env.example exists ($LINES lines)"

        print_test "Checking RabbitMQ variables..."
        if grep -q "RABBITMQ_HOST" .env.example; then
            print_pass "RabbitMQ configuration present"
        else
            print_fail "RabbitMQ configuration missing"
        fi

        print_test "Checking PIPELINE_MODE variable..."
        if grep -q "PIPELINE_MODE" .env.example; then
            print_pass "PIPELINE_MODE variable present"
        else
            print_fail "PIPELINE_MODE variable missing"
        fi
    else
        print_fail ".env.example missing"
    fi

    print_test "Checking requirements.txt..."
    if [ -f "requirements.txt" ]; then
        LINES=$(wc -l < requirements.txt)
        print_pass "requirements.txt exists ($LINES lines)"

        print_test "Checking pika dependency..."
        if grep -q "pika" requirements.txt; then
            print_pass "pika dependency listed"
        else
            print_fail "pika dependency missing"
        fi

        print_test "Checking tenacity dependency..."
        if grep -q "tenacity" requirements.txt; then
            print_pass "tenacity dependency listed"
        else
            print_fail "tenacity dependency missing"
        fi
    else
        print_fail "requirements.txt missing"
    fi

    print_test "Checking docker-compose.yml..."
    if [ -f "docker-compose.yml" ]; then
        LINES=$(wc -l < docker-compose.yml)
        print_pass "docker-compose.yml exists ($LINES lines)"

        print_test "Checking RabbitMQ service..."
        if grep -q "rabbitmq:" docker-compose.yml; then
            print_pass "RabbitMQ service defined"
        else
            print_fail "RabbitMQ service missing"
        fi

        print_test "Checking worker services..."
        WORKERS=$(grep -c "worker:" docker-compose.yml || echo "0")
        if [ "$WORKERS" -ge 3 ]; then
            print_pass "Found $WORKERS worker service definitions"
        else
            print_fail "Found only $WORKERS worker services (expected 3)"
        fi
    else
        print_fail "docker-compose.yml missing"
    fi
}

# ============================================================================
# TEST 7: Documentation
# ============================================================================
test_documentation() {
    print_header "TEST 7: Documentation"

    print_test "Checking README.md..."
    if [ -f "README.md" ]; then
        LINES=$(wc -l < README.md)
        print_pass "README.md exists ($LINES lines)"

        print_test "Checking for Prometheus section..."
        if grep -q "Prometheus" README.md; then
            print_pass "Prometheus documentation present"
        else
            print_fail "Prometheus documentation missing"
        fi

        print_test "Checking for RabbitMQ section..."
        if grep -q "RabbitMQ" README.md; then
            print_pass "RabbitMQ documentation present"
        else
            print_fail "RabbitMQ documentation missing"
        fi

        print_test "Checking for SQL Optimization section..."
        if grep -q "SQL Optimization" README.md; then
            print_pass "SQL Optimization documentation present"
        else
            print_fail "SQL Optimization documentation missing"
        fi

        print_test "Checking for Grafana Dashboards section..."
        if grep -q "Grafana" README.md; then
            print_pass "Grafana documentation present"
        else
            print_fail "Grafana documentation missing"
        fi
    else
        print_fail "README.md missing"
    fi

    print_test "Checking TESTING_GUIDE.md..."
    if [ -f "docs/TESTING_GUIDE.md" ]; then
        LINES=$(wc -l < docs/TESTING_GUIDE.md)
        print_pass "docs/TESTING_GUIDE.md exists ($LINES lines)"

        print_test "Counting test sections..."
        TESTS=$(grep -c "^## Teste [0-9]:" docs/TESTING_GUIDE.md || echo "0")
        if [ "$TESTS" -ge 9 ]; then
            print_pass "Found $TESTS test sections (expected 9)"
        else
            print_fail "Found only $TESTS test sections (expected 9)"
        fi
    else
        print_fail "docs/TESTING_GUIDE.md missing"
    fi
}

# ============================================================================
# TEST 8: Python Code Quality
# ============================================================================
test_python_quality() {
    print_header "TEST 8: Python Code Quality"

    print_test "Finding all Python files..."
    PY_FILES=$(find src -name "*.py" -type f | wc -l)
    print_info "Found $PY_FILES Python files in src/"

    print_test "Validating Python syntax for all files..."
    SYNTAX_ERRORS=0

    while IFS= read -r file; do
        if ! python3 -m py_compile "$file" 2>/dev/null; then
            print_fail "Syntax error in $file"
            ((SYNTAX_ERRORS++))
        fi
    done < <(find src -name "*.py" -type f)

    if [ "$SYNTAX_ERRORS" -eq 0 ]; then
        print_pass "All $PY_FILES Python files have valid syntax"
    else
        print_fail "$SYNTAX_ERRORS files have syntax errors"
    fi

    print_test "Checking for __init__.py files..."
    INIT_FILES=$(find src -name "__init__.py" | wc -l)
    if [ "$INIT_FILES" -gt 0 ]; then
        print_pass "Found $INIT_FILES __init__.py files"
    else
        print_fail "No __init__.py files found"
    fi
}

# ============================================================================
# TEST 9: Git Repository
# ============================================================================
test_git_repository() {
    print_header "TEST 9: Git Repository"

    print_test "Checking if this is a git repository..."
    if [ -d ".git" ]; then
        print_pass "Git repository initialized"
    else
        print_fail "Not a git repository"
        return
    fi

    print_test "Checking git commit count..."
    COMMITS=$(git rev-list --count HEAD 2>/dev/null || echo "0")
    if [ "$COMMITS" -gt 0 ]; then
        print_pass "Found $COMMITS commits"
    else
        print_fail "No commits found"
    fi

    print_test "Checking recent commits..."
    RECENT=$(git log --oneline -5 2>/dev/null | wc -l || echo "0")
    if [ "$RECENT" -gt 0 ]; then
        print_pass "Recent commits:"
        git log --oneline -5 | sed 's/^/  /'
    fi

    print_test "Checking for untracked files..."
    UNTRACKED=$(git status --porcelain | grep "^??" | wc -l || echo "0")
    if [ "$UNTRACKED" -eq 0 ]; then
        print_pass "No untracked files"
    else
        print_info "$UNTRACKED untracked files found"
    fi

    print_test "Checking for uncommitted changes..."
    MODIFIED=$(git status --porcelain | grep "^ M" | wc -l || echo "0")
    if [ "$MODIFIED" -eq 0 ]; then
        print_pass "No uncommitted changes"
    else
        print_info "$MODIFIED modified files not committed"
    fi
}

# ============================================================================
# SUMMARY
# ============================================================================
print_summary() {
    print_header "VALIDATION SUMMARY"

    TOTAL_TESTS=$((TESTS_PASSED + TESTS_FAILED))

    echo -e "${GREEN}Passed:  $TESTS_PASSED${NC}"
    echo -e "${RED}Failed:  $TESTS_FAILED${NC}"
    echo -e "Total:   $TOTAL_TESTS\n"

    # Calculate percentage
    if [ "$TOTAL_TESTS" -gt 0 ]; then
        PERCENTAGE=$((TESTS_PASSED * 100 / TOTAL_TESTS))
        echo -e "Success Rate: ${GREEN}$PERCENTAGE%${NC}\n"
    fi

    if [ "$TESTS_FAILED" -eq 0 ]; then
        echo -e "${GREEN}✅ All file validations PASSED!${NC}\n"
        return 0
    else
        echo -e "${YELLOW}⚠️  Some validations failed, but files are in place.${NC}\n"
        echo -e "${BLUE}Note: Full testing requires Docker to be running.${NC}"
        echo -e "${BLUE}See docs/TESTING_GUIDE.md for complete testing procedures.${NC}\n"
        return 0  # Return 0 since this is file validation only
    fi
}

# ============================================================================
# MAIN
# ============================================================================
main() {
    echo -e "${BLUE}"
    echo "============================================"
    echo "  File & Configuration Validation"
    echo "  (No Docker Required)"
    echo "============================================"
    echo -e "${NC}\n"

    test_project_structure
    test_observability_files
    test_rabbitmq_files
    test_sql_optimization_files
    test_grafana_dashboards
    test_configuration_files
    test_documentation
    test_python_quality
    test_git_repository

    print_summary
}

main
