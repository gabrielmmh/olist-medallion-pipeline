# Guia de Testes - Olist Data Pipeline

Procedimentos para testar e validar a arquitetura do projeto.

---

## Pré-requisitos

### Dataset Kaggle

```bash
# Verificar se o dataset está no local correto
ls -lh data/raw/

# Deve conter:
# - olist_customers_dataset.csv
# - olist_sellers_dataset.csv
# - olist_products_dataset.csv
# - olist_orders_dataset.csv
# - olist_order_items_dataset.csv
# - olist_order_payments_dataset.csv
# - olist_order_reviews_dataset.csv
# - product_category_name_translation.csv
```

### Ambiente Docker

```bash
docker --version          # >= 20.10
docker compose version    # >= 2.0
```

### Variáveis de Ambiente

```bash
cp .env.example .env
```

---

## 1. Teste de Infraestrutura

### 1.1 Subir Serviços

```bash
# Parar e limpar tudo (CUIDADO: -v remove os dados!)
docker compose down -v

# Subir infraestrutura (via Makefile - recomendado)
make up

# Ou manualmente:
docker compose up -d postgres prefect-server prefect-agent prometheus grafana rabbitmq

# Criar tabelas do banco (Bronze, Silver, Gold)
make create-tables

# Verificar status
make ps
# ou: docker compose ps
```

**Resultado esperado:**
```
NAME            STATUS    PORTS
postgres        Up        0.0.0.0:5432->5432/tcp
grafana         Up        0.0.0.0:3000->3000/tcp
prometheus      Up        0.0.0.0:9090->9090/tcp
prefect-server  Up        0.0.0.0:4200->4200/tcp
prefect-agent   Up        -
rabbitmq        Up        0.0.0.0:5672->5672/tcp, 0.0.0.0:15672->15672/tcp
```

### 1.2 Testar PostgreSQL

```bash
docker compose exec postgres psql -U olist -d olist_db -c "\dn"
```

**Resultado esperado:** Schemas `bronze`, `silver`, `gold` existem.

### 1.3 Testar Prefect UI

1. Acesse http://localhost:4200
2. Verifique que o Prefect Server está rodando

### 1.4 Testar Grafana

1. Acesse http://localhost:3000
2. Login: `admin` / `admin123`
3. Verifique: **Connections → Data sources** (Prometheus e PostgreSQL conectados)

### 1.5 Testar RabbitMQ

1. Acesse http://localhost:15672
2. Login: `olist` / `olist123`
3. Verifique: **Overview → Nodes** (1 node ativo)

---

## 2. Teste do Pipeline (Prefect)

### 2.1 Executar Pipeline

```bash
# Opção 1: Via Makefile (recomendado)
make pipeline

# Opção 2: Via Docker Compose
docker compose run --rm pipeline python -m src.orchestration.flows --flow full
```

**Tempo esperado:** 2-5 minutos (Gold layer pode levar ~10-15 min na primeira execução)

**Acompanhar execução:** Acesse http://localhost:4200 para ver o Prefect UI

**Resultado esperado:**
```
🚀 Running full flow...

================================================================================
🚀 STARTING OLIST E-COMMERCE DATA PIPELINE
================================================================================
📥 STEP 1: Bronze Layer Ingestion
🔵 Starting Bronze Layer Ingestion Flow
✅ Bronze ingestion completed in 14.23s

🔄 STEP 2: Silver Layer Transformation
🥈 Starting Silver Layer Transformation Flow
✅ Silver transformation completed in 41.56s

⭐ STEP 3: Gold Layer Modeling
🌟 Starting Gold Layer Modeling Flow
✅ Gold modeling completed in 623.45s

================================================================================
✅ PIPELINE COMPLETED SUCCESSFULLY!
================================================================================
```

### 2.2 Validar Dados no Banco

```bash
docker compose exec postgres psql -U olist -d olist_db
```

```sql
-- Contagem Bronze
SELECT 'raw_customers' as tabela, COUNT(*) FROM bronze.raw_customers
UNION ALL SELECT 'raw_sellers', COUNT(*) FROM bronze.raw_sellers
UNION ALL SELECT 'raw_products', COUNT(*) FROM bronze.raw_products
UNION ALL SELECT 'raw_orders', COUNT(*) FROM bronze.raw_orders
UNION ALL SELECT 'raw_order_items', COUNT(*) FROM bronze.raw_order_items
UNION ALL SELECT 'raw_order_payments', COUNT(*) FROM bronze.raw_order_payments
UNION ALL SELECT 'raw_order_reviews', COUNT(*) FROM bronze.raw_order_reviews;

-- Contagem Silver
SELECT 'customers' as tabela, COUNT(*) FROM silver.customers
UNION ALL SELECT 'sellers', COUNT(*) FROM silver.sellers
UNION ALL SELECT 'products', COUNT(*) FROM silver.products
UNION ALL SELECT 'orders', COUNT(*) FROM silver.orders
UNION ALL SELECT 'order_items', COUNT(*) FROM silver.order_items
UNION ALL SELECT 'order_payments', COUNT(*) FROM silver.order_payments
UNION ALL SELECT 'order_reviews', COUNT(*) FROM silver.order_reviews;

-- Contagem Gold
SELECT 'fact_sales' as tabela, COUNT(*) FROM gold.fact_sales
UNION ALL SELECT 'dim_customer', COUNT(*) FROM gold.dim_customer
UNION ALL SELECT 'dim_product', COUNT(*) FROM gold.dim_product
UNION ALL SELECT 'dim_seller', COUNT(*) FROM gold.dim_seller
UNION ALL SELECT 'dim_date', COUNT(*) FROM gold.dim_date
UNION ALL SELECT 'dim_location', COUNT(*) FROM gold.dim_location
UNION ALL SELECT 'dim_payment_type', COUNT(*) FROM gold.dim_payment_type;
```

**Resultado esperado:**
```
Bronze:  549.874 registros total (7 tabelas)
Silver:  549.863 registros total (7 tabelas)
Gold:    253.385 registros total (7 tabelas)
  - fact_sales: 111.735 registros
  - dim_customer: 99.441 registros
  - dim_product: 32.951 registros
  - dim_seller: 3.095 registros
  - dim_date: 1.827 registros
  - dim_location: 4.310 registros
  - dim_payment_type: 26 registros
```

### 2.3 Validar Idempotência

```bash
# Executar pipeline 2x seguidas (resetar antes de cada execução)
make db-reset
make create-tables
make pipeline

make db-reset
make create-tables
make pipeline

# Verificar que contagens permanecem iguais
make db-shell
# No shell SQL:
SELECT COUNT(*) FROM gold.fact_sales;
```

---

## 3. Teste do Pipeline Assíncrono

### 3.1 Configurar Modo Assíncrono

```bash
# Editar .env (alterar sync para async)
sed -i 's/PIPELINE_MODE=sync/PIPELINE_MODE=async/' .env
```

### 3.2 Inicializar Topologia RabbitMQ

```bash
# Criar filas e exchanges no RabbitMQ
docker compose run --rm pipeline python scripts/init_rabbitmq.py
```

### 3.3 Subir Workers

```bash
docker compose up -d bronze-worker silver-worker gold-worker
docker compose ps | grep worker
```

**Resultado esperado:**
```
bronze-worker-1  Up
bronze-worker-2  Up
bronze-worker-3  Up
silver-worker-1  Up
silver-worker-2  Up
gold-worker-1    Up
gold-worker-2    Up
```

### 3.4 Executar Pipeline

```bash
make pipeline
# ou
docker compose run --rm pipeline python -m src.orchestration.flows --flow full
```

### 3.5 Monitorar RabbitMQ

1. Acesse http://localhost:15672/#/queues
2. Observe mensagens fluindo pelas filas
3. Todas as filas devem voltar a 0 (vazias)

---

## 4. Teste de Qualidade de Dados

### 4.1 Validar Integridade Referencial

```sql
-- Verificar FKs órfãs (deve retornar 0)
SELECT COUNT(*) FROM gold.fact_sales f
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_customer c WHERE c.customer_key = f.customer_key);

SELECT COUNT(*) FROM gold.fact_sales f
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_product p WHERE p.product_key = f.product_key);

SELECT COUNT(*) FROM gold.fact_sales f
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_seller s WHERE s.seller_key = f.seller_key);

SELECT COUNT(*) FROM gold.fact_sales f
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_date d WHERE d.date_key = f.order_date_key);
```

### 4.2 Validar Deduplicação

```sql
-- Verificar duplicatas em dimensões (deve retornar 0 linhas)
SELECT customer_id, COUNT(*) FROM gold.dim_customer
GROUP BY customer_id HAVING COUNT(*) > 1;

SELECT product_id, COUNT(*) FROM gold.dim_product
GROUP BY product_id HAVING COUNT(*) > 1;

SELECT seller_id, COUNT(*) FROM gold.dim_seller
GROUP BY seller_id HAVING COUNT(*) > 1;
```

### 4.3 Validar Valores Nulos

```sql
-- NULLs em campos obrigatórios (deve retornar todos 0)
SELECT
  COUNT(*) FILTER (WHERE order_id IS NULL) as null_order_id,
  COUNT(*) FILTER (WHERE customer_key IS NULL) as null_customer_key,
  COUNT(*) FILTER (WHERE product_key IS NULL) as null_product_key,
  COUNT(*) FILTER (WHERE seller_key IS NULL) as null_seller_key,
  COUNT(*) FILTER (WHERE order_date_key IS NULL) as null_order_date_key,
  COUNT(*) FILTER (WHERE total_item_value IS NULL) as null_total_value
FROM gold.fact_sales;
```

---

## 5. Teste de Performance

### 5.1 Criar Índices

```bash
docker compose exec -T postgres psql -U olist -d olist_db < sql/optimization_indexes.sql
```

### 5.2 Benchmark de Queries

```bash
make db-shell

\timing on

-- Query 1: GMV Mensal
SELECT d.year, d.month, SUM(f.total_item_value) as gmv
FROM gold.fact_sales f
INNER JOIN gold.dim_date d ON f.order_date_key = d.date_key
WHERE f.order_status IN ('delivered', 'shipped', 'invoiced')
GROUP BY d.year, d.month
ORDER BY d.year, d.month;

-- Query 2: Top 10 Vendedores
SELECT s.seller_id, s.seller_state, SUM(f.total_item_value) as revenue
FROM gold.fact_sales f
INNER JOIN gold.dim_seller s ON f.seller_key = s.seller_key
WHERE f.order_status IN ('delivered', 'shipped')
GROUP BY s.seller_id, s.seller_state
ORDER BY revenue DESC
LIMIT 10;

\timing off
```

**Resultado esperado (com índices):**
- Query 1: < 50ms
- Query 2: < 100ms

---

## 6. Teste de Dashboards Grafana

### 6.1 Verificar Dashboards

1. Acesse http://localhost:3000
2. Navegue para **Dashboards → Browse → Olist E-Commerce**
3. Verifique que existem 4 dashboards

### 6.2 Testar Cada Dashboard

| Dashboard | Validar |
|-----------|---------|
| Platform Observability | Pipeline Status = SUCCESS, métricas carregando |
| Executive Business Intelligence | GMV, pedidos, clientes com valores |
| Data Quality & Observability | Taxa de rejeição < 1% |
| Revenue & Growth Analytics | Top categorias e vendedores carregando |

### 6.3 Testar Filtros

- Selecione diferentes valores nos dropdowns (Layer, Region, Category)
- Verifique que os painéis atualizam corretamente

---

## Checklist Final

### Infraestrutura
- [ ] PostgreSQL rodando, schemas criados
- [ ] Grafana acessível, data sources conectados
- [ ] Prometheus acessível, targets visíveis
- [ ] RabbitMQ acessível, topology criada

### Pipeline
- [ ] Pipeline síncrono executa sem erros
- [ ] Pipeline assíncrono executa sem erros
- [ ] Idempotência validada

### Dados
- [ ] Bronze: 549.874 registros
- [ ] Silver: 549.863 registros
- [ ] Gold: 253.385 registros
- [ ] Integridade referencial válida
- [ ] Sem duplicatas em dimensões

### Performance
- [ ] Índices criados
- [ ] Queries < 50ms
- [ ] Dashboards carregam < 2s

### Qualidade
- [ ] Taxa de rejeição < 1%
- [ ] Nenhuma FK órfã
- [ ] Nenhum NULL em campos obrigatórios

---

## Troubleshooting

### Container não sobe

```bash
docker compose logs <service_name>
docker compose build --no-cache <service_name>
docker compose up -d <service_name>
```

### Prometheus não scrape pipeline

```bash
docker compose exec pipeline curl http://localhost:8000/metrics
docker compose restart prometheus
```

### RabbitMQ - Mensagens não consumidas

```bash
docker compose logs bronze-worker-1
docker compose restart bronze-worker silver-worker gold-worker
```

### Grafana - Dashboard vazio

1. Verifique data sources em **Connections → Data sources**
2. Teste conexão com botão "Test"
3. Mude time range para "Last 30 days"

### Índices não melhoram performance

```bash
docker compose exec postgres psql -U olist -d olist_db <<EOF
ANALYZE gold.fact_sales;
ANALYZE gold.dim_customer;
ANALYZE gold.dim_product;
ANALYZE gold.dim_seller;
ANALYZE gold.dim_date;
ANALYZE gold.dim_location;
ANALYZE gold.dim_payment_type;
EOF
```
