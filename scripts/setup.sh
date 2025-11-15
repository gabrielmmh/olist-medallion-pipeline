#!/bin/bash

# ========================================
# Setup Script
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
echo -e "${BLUE}Olist Pipeline - Initial Setup${NC}"
echo -e "${BLUE}========================================${NC}"
echo ""

# Check prerequisites
echo -e "${YELLOW}1. Checking prerequisites...${NC}"

# Check Docker
if ! command -v docker &> /dev/null; then
    echo -e "${RED}✗ Docker is not installed${NC}"
    exit 1
fi
echo -e "${GREEN}✓ Docker installed: $(docker --version)${NC}"

# Check Docker Compose
if ! command -v docker-compose &> /dev/null; then
    echo -e "${RED}✗ Docker Compose is not installed${NC}"
    exit 1
fi
echo -e "${GREEN}✓ Docker Compose installed: $(docker-compose --version)${NC}"

# Check Python
if ! command -v python &> /dev/null && ! command -v python3 &> /dev/null; then
    echo -e "${YELLOW}⚠ Python is not installed (optional for local development)${NC}"
else
    if command -v python3 &> /dev/null; then
        echo -e "${GREEN}✓ Python installed: $(python3 --version)${NC}"
    else
        echo -e "${GREEN}✓ Python installed: $(python --version)${NC}"
    fi
fi

echo ""

# Create .env file
echo -e "${YELLOW}2. Setting up environment variables...${NC}"
if [ ! -f ".env" ]; then
    cp .env.example .env
    echo -e "${GREEN}✓ Created .env file${NC}"
else
    echo -e "${BLUE}• .env file already exists${NC}"
fi
echo ""

# Create necessary directories
echo -e "${YELLOW}3. Creating project directories...${NC}"
mkdir -p data/raw
mkdir -p data/processed
mkdir -p logs
mkdir -p config
mkdir -p sql
echo -e "${GREEN}✓ Directories created${NC}"
echo ""

# Check dataset
echo -e "${YELLOW}4. Checking dataset...${NC}"
if [ -d "data/raw" ] && [ "$(ls -A data/raw/*.csv 2>/dev/null | wc -l)" -gt 0 ]; then
    file_count=$(ls -1 data/raw/*.csv 2>/dev/null | wc -l)
    echo -e "${GREEN}✓ Found $file_count CSV files in data/raw/${NC}"
else
    echo -e "${YELLOW}⚠ No CSV files found in data/raw/${NC}"
    echo -e "${YELLOW}  Please download the dataset:${NC}"
    echo -e "${YELLOW}    cd data/raw${NC}"
    echo -e "${YELLOW}    kaggle datasets download olistbr/brazilian-ecommerce${NC}"
    echo -e "${YELLOW}    unzip brazilian-ecommerce.zip${NC}"
    echo -e "${YELLOW}    rm brazilian-ecommerce.zip${NC}"
fi
echo ""

# Build Docker images
echo -e "${YELLOW}5. Building Docker images...${NC}"
docker-compose build
echo -e "${GREEN}✓ Docker images built${NC}"
echo ""

# Start services
echo -e "${YELLOW}6. Starting services...${NC}"
docker-compose up -d
echo -e "${GREEN}✓ Services started${NC}"
echo ""

# Wait for services to be ready
echo -e "${YELLOW}7. Waiting for services to be ready (30s)...${NC}"
sleep 30
echo -e "${GREEN}✓ Services should be ready${NC}"
echo ""

# Show service status
echo -e "${YELLOW}8. Service status:${NC}"
docker-compose ps
echo ""

# Final instructions
echo -e "${BLUE}========================================${NC}"
echo -e "${GREEN}✓ Setup complete!${NC}"
echo -e "${BLUE}========================================${NC}"
echo ""
echo -e "${YELLOW}Next steps:${NC}"
echo -e "1. Access Prefect UI:     http://localhost:4200"
echo -e "2. Access Grafana:        http://localhost:3000 (admin/admin123)"
echo -e "3. Access Prometheus:     http://localhost:9090"
echo -e "4. Run health check:      bash scripts/check_health.sh"
echo -e "5. Run pipeline:          docker-compose exec pipeline python -m src.orchestration.prefect_pipeline"
echo ""
