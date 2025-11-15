#!/bin/bash

# ========================================
# Health Check Script
# Olist E-Commerce Pipeline
# ========================================

set -e

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}Olist Pipeline - Health Check${NC}"
echo -e "${BLUE}========================================${NC}"
echo ""

# Function to check service
check_service() {
    local service_name=$1
    local check_command=$2

    echo -n "Checking $service_name... "
    if eval "$check_command" > /dev/null 2>&1; then
        echo -e "${GREEN}✓ OK${NC}"
        return 0
    else
        echo -e "${RED}✗ FAILED${NC}"
        return 1
    fi
}

# Check Docker
echo -e "${YELLOW}Docker Status:${NC}"
check_service "Docker daemon" "docker ps"
echo ""

# Check Docker Compose
echo -e "${YELLOW}Docker Compose Services:${NC}"
docker-compose ps
echo ""

# Check PostgreSQL
echo -e "${YELLOW}Database Status:${NC}"
check_service "PostgreSQL connection" "docker-compose exec -T postgres pg_isready -U olist"
check_service "Bronze schema" "docker-compose exec -T postgres psql -U olist -d olist_db -c '\dn' | grep bronze"
check_service "Silver schema" "docker-compose exec -T postgres psql -U olist -d olist_db -c '\dn' | grep silver"
check_service "Gold schema" "docker-compose exec -T postgres psql -U olist -d olist_db -c '\dn' | grep gold"
echo ""

# Check Prefect
echo -e "${YELLOW}Prefect Status:${NC}"
check_service "Prefect Server (port 4200)" "curl -sf http://localhost:4200 -o /dev/null"
echo ""

# Check Prometheus
echo -e "${YELLOW}Prometheus Status:${NC}"
check_service "Prometheus (port 9090)" "curl -sf http://localhost:9090/-/healthy -o /dev/null"
echo ""

# Check Grafana
echo -e "${YELLOW}Grafana Status:${NC}"
check_service "Grafana (port 3000)" "curl -sf http://localhost:3000/api/health -o /dev/null"
echo ""

# Check data directory
echo -e "${YELLOW}Data Directory:${NC}"
if [ -d "data/raw" ]; then
    file_count=$(ls -1 data/raw/*.csv 2>/dev/null | wc -l)
    if [ "$file_count" -gt 0 ]; then
        echo -e "${GREEN}✓ Found $file_count CSV files in data/raw/${NC}"
    else
        echo -e "${YELLOW}⚠ No CSV files found in data/raw/${NC}"
    fi
else
    echo -e "${RED}✗ data/raw directory not found${NC}"
fi
echo ""

echo -e "${BLUE}========================================${NC}"
echo -e "${GREEN}Health check complete!${NC}"
echo -e "${BLUE}========================================${NC}"
