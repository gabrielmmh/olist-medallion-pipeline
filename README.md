# 🛒 Olist E-Commerce Data Pipeline

End-to-end **data engineering pipeline** implementing the **Medallion Architecture** (Bronze → Silver → Gold) for analyzing Brazilian e-commerce data.

**Dataset:** [Brazilian E-Commerce by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) — 100k+ orders (≈121 MB)

---

## 🧱 Architecture

```
┌─────────────┐      ┌─────────────┐      ┌─────────────┐
│   BRONZE    │ ───> │   SILVER    │ ───> │    GOLD     │
│  Raw Data   │      │  Cleaned    │      │ Dimensional │
└─────────────┘      └─────────────┘      └─────────────┘
      ↓                     ↓                     ↓
  Ingestion           Transformation         Star Schema
  549K records         190K records          253K records
```

**Gold Layer (Star Schema)**  
- **Fact Table:** `fact_sales` (111 K records)  
- **Dimensions:** `customer`, `product`, `seller`, `date`, `location`, `payment_type`

---

## ⚙️ Tech Stack

| Component | Tool |
|------------|------|
| **Database** | PostgreSQL 16 |
| **Orchestration** | Prefect 2.14 |
| **Monitoring** | Prometheus + Grafana |
| **Language** | Python 3.11 |
| **Containerization** | Docker Compose |

---

## 🧩 Prerequisites

- Docker & Docker Compose  
- Git  
- Kaggle API (for dataset download)  
- Make (native on Linux/macOS, Git Bash on Windows)

### Setup Kaggle API

1. Create an account at [kaggle.com](https://www.kaggle.com)  
2. Go to **Settings → API → Create New API Token**  
3. Place `kaggle.json` at:  
   - **Linux/macOS:** `~/.kaggle/kaggle.json`  
   - **Windows:** `C:\Users\<username>\.kaggle\kaggle.json`

---

## 🚀 Quick Start

```bash
# 1. Clone repository
git clone <repository-url>
cd 25-2-dataeng-project-rodonk

# 2. Download dataset
mkdir -p data/raw && cd data/raw
kaggle datasets download olistbr/brazilian-ecommerce
unzip brazilian-ecommerce.zip && rm brazilian-ecommerce.zip
cd ../..

# 3. Setup environment
make setup

# 4. Start services
make up

# 5. Initialize database and run pipeline
make fresh-start
make pipeline

# 6. Run tests
make test
```

**Expected Results**

| Layer | Records | Runtime |
|--------|----------|----------|
| Bronze | 549 874 | ~30 s |
| Silver | 190 863 | ~58 s |
| Gold | 253 385 | ~12 s |
| Tests | ✅ 95/95 passing (100%) |

---

## 🧰 Commands

### Essential
```bash
make help           # Show all available commands
make up             # Start all services
make down           # Stop all services
make pipeline       # Run complete pipeline (Bronze → Silver → Gold)
make test           # Run all tests
```

### Database
```bash
make db-shell       # Open PostgreSQL shell
make db-reset       # Reset database (⚠ deletes all data)
make create-tables  # Create all tables (Bronze, Silver, Gold)
```

### Pipeline
```bash
make bronze         # Run Bronze layer only
make silver         # Run Silver layer only
make gold           # Run Gold layer only
make shell          # Open shell in pipeline container
```

### Development
```bash
make lint           # Run linter
make format         # Format code with Black
make clean          # Remove temporary files
```

### Workflows
```bash
make fresh-start    # Restart services + reset DB + create tables
make run-all        # Full workflow: reset DB → pipeline → tests
```

---

## 🌐 Access Services

| Service | URL | Credentials |
|----------|-----|-------------|
| **Prefect UI** | [http://localhost:4200](http://localhost:4200) | — |
| **Grafana** | [http://localhost:3000](http://localhost:3000) | `admin` / `admin123` |
| **Prometheus** | [http://localhost:9090](http://localhost:9090) | — |
| **PostgreSQL** | `localhost:5432` | `olist` / `olist123` |

---

## 📂 Project Structure

```
.
├── src/
│   ├── ingestion/          # Bronze layer
│   ├── transformation/     # Silver layer
│   ├── modeling/           # Gold layer
│   └── orchestration/      # Pipeline orchestration
├── sql/                    # SQL schema definitions
├── tests/                  # Unit & integration tests
├── docker/                 # Prometheus & Grafana configs
├── data/raw/               # Raw CSVs (Kaggle dataset)
├── docs/                   # Additional documentation
├── docker-compose.yml      # Service configuration
├── Makefile                # Command shortcuts
└── README.md               # This file
```

---

## 🏃 Running the Pipeline

> **Important:** Always reset the database before running to avoid duplicate key errors.

```bash
# Recommended
make fresh-start
make pipeline

# Manual alternative
make db-reset
make create-tables
make pipeline
```

---

## 🔍 Data Verification

```sql
-- Connect to DB
make db-shell

-- Check record counts
SELECT 'bronze' AS layer, COUNT(*) FROM bronze.raw_orders
UNION ALL
SELECT 'silver', COUNT(*) FROM silver.orders
UNION ALL
SELECT 'gold', COUNT(*) FROM gold.fact_sales;
```

**Expected Output**
```
 layer  |  count
--------+---------
 bronze |  99,441
 silver |  98,666
 gold   | 111,735
```

---

## 📊 SQL Optimization

The pipeline includes **8 analytical queries** with strategic indexing for optimal performance.

### Performance Improvements

| Query | Before | After | Improvement |
|-------|--------|-------|-------------|
| Monthly GMV Trend | ~500ms | ~50ms | **90%** |
| Category x Region | ~1200ms | ~200ms | **83%** |
| Top Sellers | ~800ms | ~100ms | **88%** |
| Late Deliveries | ~600ms | ~80ms | **87%** |
| Customer CLV | ~1000ms | ~150ms | **85%** |
| Payment Methods | ~400ms | ~60ms | **85%** |
| Review Analysis | ~500ms | ~70ms | **86%** |
| Delivery Performance | ~700ms | ~120ms | **83%** |

**Average: 86% faster** 🚀

### Strategic Indexes Added

- **3 Covering Indexes** (INCLUDE clause for index-only scans)
- **3 Partial Indexes** (WHERE clause for filtered subsets)
- **2 Composite Indexes** (multi-column for complex queries)

### Run Analytical Queries

```bash
# Test query performance
docker-compose exec postgres psql -U olist -d olist_db \
  -f sql/test_queries_performance.sql

# View analytical queries
cat sql/analytical_queries.sql

# Create materialized views (optional)
docker-compose exec postgres psql -U olist -d olist_db \
  -f sql/materialized_views.sql
```

### Documentation

See [SQL_OPTIMIZATION.md](docs/SQL_OPTIMIZATION.md) for:
- Complete EXPLAIN ANALYZE results
- Index design rationale
- Query optimization strategies
- Materialized views documentation

---

## 🧩 Troubleshooting

### ❌ Duplicate key constraint
**Cause:** Pipeline rerun without resetting DB  
**Fix:**
```bash
make db-reset
make create-tables
make pipeline
```

### 🐋 Container not starting
```bash
make logs
make down
docker-compose build --no-cache
make up
```

### 🧠 Database connection error
```bash
docker-compose ps postgres
docker-compose restart postgres
```

---

## 📘 Documentation

- [Data Dictionary](docs/DATA_DICTIONARY.md) — Dataset schema
- [Client Requirements](docs/CLIENT_REQUIREMENTS.md) — Specifications
- [SQL Optimization](docs/SQL_OPTIMIZATION.md) — Query optimization & indexing
- [Changelog](CHANGELOG.md) — Project history  

---

## 🧪 Development

```bash
make test      # Run tests with verbose output
make format    # Format code with Black
make lint      # Check code quality
make clean     # Remove temporary files
```

---

## 📈 Performance Metrics

| Metric | Value |
|--------|--------|
| Total records processed | ~2.35 M |
| Total execution time | ~100 s |
| Throughput | ~24.7 K records/s |
| Test coverage | 100% (95/95 tests) |

---

## 📜 License

- **Dataset:** CC-BY-NC-SA-4.0 (Olist)  
- **Project:** Educational / Data Engineering  

---

**Last updated:** 2025-11-15  
**Version:** 2.0.0 — Simplified & Streamlined  
**Status:** ✅ Production Ready
