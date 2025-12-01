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

## 1. Infraestrutura

### 1.1 Subir Serviços

```bash
# Parar e limpar tudo (CUIDADO: -v remove os dados!)
docker compose down -v

# Subir infraestrutura
make up

# Criar tabelas do banco (Bronze, Silver, Gold)
make create-tables

# Verificar status
make ps
```

**Resultado esperado:**
```
NAME             STATUS    PORTS
olist-postgres   Up        0.0.0.0:5432->5432/tcp
olist-grafana    Up        0.0.0.0:3000->3000/tcp
olist-prometheus Up        0.0.0.0:9090->9090/tcp
olist-prefect-server Up    0.0.0.0:4200->4200/tcp
olist-prefect-agent  Up    -
```

### 1.2 Verificar Conexões

| Serviço | URL | Credenciais |
|---------|-----|-------------|
| PostgreSQL | `localhost:5432` | olist / olist123 |
| Prefect UI | http://localhost:4200 | - |
| Grafana | http://localhost:3000 | admin / admin123 |
| Prometheus | http://localhost:9090 | - |

```bash
# Testar PostgreSQL
docker compose exec postgres psql -U olist -d olist_db -c "\dn"
# Resultado: Schemas bronze, silver, gold existem
```

---

## 2. Pipeline

### 2.1 Executar Pipeline Completo

```bash
make pipeline
```

**Tempo esperado:** ~5 minutos (Bronze ~22s, Silver ~232s, Gold ~31s)

**Acompanhar execução:** Acesse http://localhost:4200 para ver o Prefect UI

**Resultado esperado:**
```
🚀 STARTING OLIST E-COMMERCE DATA PIPELINE
================================================================================
📥 STEP 1: Bronze Layer Ingestion
✅ Bronze ingestion completed in ~22s

🔄 STEP 2: Silver Layer Transformation
✅ Silver transformation completed in ~232s

⭐ STEP 3: Gold Layer Modeling
✅ Gold modeling completed in ~31s

================================================================================
✅ PIPELINE COMPLETED SUCCESSFULLY!
================================================================================
```

### 2.2 Validar Dados

```bash
make validate-data
```

**Resultado esperado:**
```
 layer  | total_records
--------+---------------
 Bronze |        549874
 Silver |        549863
 Gold   |        253385
```

### 2.3 Contagem Detalhada por Tabela

```bash
make db-shell
```

```sql
-- Bronze Layer (549.874 registros)
SELECT 'raw_customers' as tabela, COUNT(*) FROM bronze.raw_customers
UNION ALL SELECT 'raw_sellers', COUNT(*) FROM bronze.raw_sellers
UNION ALL SELECT 'raw_products', COUNT(*) FROM bronze.raw_products
UNION ALL SELECT 'raw_orders', COUNT(*) FROM bronze.raw_orders
UNION ALL SELECT 'raw_order_items', COUNT(*) FROM bronze.raw_order_items
UNION ALL SELECT 'raw_order_payments', COUNT(*) FROM bronze.raw_order_payments
UNION ALL SELECT 'raw_order_reviews', COUNT(*) FROM bronze.raw_order_reviews;
```

| Tabela | Registros |
|--------|-----------|
| raw_customers | 99.441 |
| raw_sellers | 3.095 |
| raw_products | 32.951 |
| raw_orders | 99.441 |
| raw_order_items | 112.650 |
| raw_order_payments | 103.886 |
| raw_order_reviews | 98.410 |

```sql
-- Silver Layer (549.863 registros)
SELECT 'customers' as tabela, COUNT(*) FROM silver.customers
UNION ALL SELECT 'sellers', COUNT(*) FROM silver.sellers
UNION ALL SELECT 'products', COUNT(*) FROM silver.products
UNION ALL SELECT 'orders', COUNT(*) FROM silver.orders
UNION ALL SELECT 'order_items', COUNT(*) FROM silver.order_items
UNION ALL SELECT 'order_payments', COUNT(*) FROM silver.order_payments
UNION ALL SELECT 'order_reviews', COUNT(*) FROM silver.order_reviews;
```

| Tabela | Registros |
|--------|-----------|
| customers | 99.441 |
| sellers | 3.095 |
| products | 32.951 |
| orders | 99.441 |
| order_items | 112.650 |
| order_payments | 103.875 |
| order_reviews | 98.410 |

```sql
-- Gold Layer (253.385 registros)
SELECT 'fact_sales' as tabela, COUNT(*) FROM gold.fact_sales
UNION ALL SELECT 'dim_customer', COUNT(*) FROM gold.dim_customer
UNION ALL SELECT 'dim_product', COUNT(*) FROM gold.dim_product
UNION ALL SELECT 'dim_seller', COUNT(*) FROM gold.dim_seller
UNION ALL SELECT 'dim_date', COUNT(*) FROM gold.dim_date
UNION ALL SELECT 'dim_location', COUNT(*) FROM gold.dim_location
UNION ALL SELECT 'dim_payment_type', COUNT(*) FROM gold.dim_payment_type;
```

| Tabela | Registros |
|--------|-----------|
| fact_sales | 111.735 |
| dim_customer | 99.441 |
| dim_product | 32.951 |
| dim_seller | 3.095 |
| dim_date | 1.827 |
| dim_location | 4.310 |
| dim_payment_type | 26 |

### 2.4 Validar Idempotência

```bash
# Executar pipeline 2x seguidas
docker compose down -v
make up && make create-tables && make pipeline

docker compose down -v
make up && make create-tables && make pipeline

# Verificar que contagens permanecem iguais
make validate-data
```

---

## 3. Pipeline Híbrido (Prefect + RabbitMQ)

O projeto suporta dois modos de execução:
- **`make pipeline`**: Pipeline síncrono (Prefect apenas)
- **`make pipeline-rabbitmq`**: Pipeline híbrido (Prefect + RabbitMQ workers)

### 3.1 Executar Pipeline Híbrido

```bash
# 1. Subir infraestrutura (inclui RabbitMQ)
make up

# 2. Inicializar topologia RabbitMQ
make init-rabbitmq

# 3. Criar tabelas
make create-tables

# 4. Subir workers RabbitMQ
make workers-up

# 5. Executar pipeline híbrido
make pipeline-rabbitmq
```

**Tempo esperado:** ~97s (Bronze RabbitMQ ~11s, Silver ~47s, Gold ~38s)

**Resultado esperado:**
```
🚀 STARTING OLIST PIPELINE (Prefect + RabbitMQ)
================================================================================
📥 STEP 1: Bronze Layer (via RabbitMQ workers - parallel)
✅ Bronze dispatch completed: 7/7 in 11.18s

🔄 STEP 2: Silver Layer (direct Prefect - ordered for FK)
✅ Silver transformation completed in 46.97s

⭐ STEP 3: Gold Layer (direct Prefect - dimensional)
✅ Gold modeling completed in 37.84s

================================================================================
✅ HYBRID PIPELINE COMPLETED SUCCESSFULLY!
================================================================================
Bronze Layer (RabbitMQ): 11.18s
Silver Layer (Prefect):  46.97s
Gold Layer (Prefect):    38.02s
Total Time: 97.11s
================================================================================
```

### 3.2 Verificar RabbitMQ

Acesse http://localhost:15672 (olist / olist123)

| Queue | Expected |
|-------|----------|
| `bronze.ingestion.tasks` | 0 mensagens (consumidas) |
| `bronze.completed.events` | 0 mensagens (consumidas) |
| Consumers | 3 bronze-workers |

### 3.3 Monitorar Workers

```bash
# Ver status dos workers
docker compose ps | grep worker

# Ver logs dos workers
make workers-logs

# Parar workers
make workers-down
```

### 3.4 Arquitetura Híbrida

```
┌─────────────────────────────────────────────────────────────────┐
│                      PREFECT FLOW                               │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐         │
│  │ Bronze Task │ →  │ Silver Flow │ →  │  Gold Flow  │         │
│  │  (dispatch) │    │  (direct)   │    │  (direct)   │         │
│  └──────┬──────┘    └─────────────┘    └─────────────┘         │
└─────────┼──────────────────────────────────────────────────────┘
          ↓
┌─────────────────────────────────────────────────────────────────┐
│                      RABBITMQ                                   │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ bronze.ingestion.tasks → bronze-workers (x3) → DB       │   │
│  │ bronze.completed.events ← workers notify completion     │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

**Nota:** Silver e Gold usam execução direta (não workers) porque possuem foreign keys que requerem processamento ordenado.

---

## 4. Qualidade de Dados

### 4.1 Integridade Referencial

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

### 4.2 Deduplicação

```sql
-- Verificar duplicatas em dimensões (deve retornar 0 linhas)
SELECT customer_id, COUNT(*) FROM gold.dim_customer
GROUP BY customer_id HAVING COUNT(*) > 1;

SELECT product_id, COUNT(*) FROM gold.dim_product
GROUP BY product_id HAVING COUNT(*) > 1;

SELECT seller_id, COUNT(*) FROM gold.dim_seller
GROUP BY seller_id HAVING COUNT(*) > 1;
```

### 4.3 Valores Nulos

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

## 5. Performance

### 5.1 Criar Índices

```bash
make create-indexes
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

## 6. Dashboards Grafana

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

## 7. Testes Automatizados

```bash
make test
```

**Resultado esperado:** Todos os testes passam.

---

## Checklist Final

### Infraestrutura
- [ ] PostgreSQL rodando, schemas criados
- [ ] Grafana acessível, data sources conectados
- [ ] Prometheus acessível, targets visíveis
- [ ] Prefect UI acessível
- [ ] RabbitMQ acessível (http://localhost:15672)

### Pipeline
- [ ] Pipeline síncrono executa sem erros (`make pipeline`)
- [ ] Pipeline híbrido executa sem erros (`make pipeline-rabbitmq`)
- [ ] Idempotência validada

### Dados
- [ ] Bronze: 549.874 registros
- [ ] Silver: 549.863 registros
- [ ] Gold: 253.385 registros
- [ ] Integridade referencial válida
- [ ] Sem duplicatas em dimensões

### Performance
- [ ] Índices criados
- [ ] Queries < 100ms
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

### Grafana - Dashboard vazio

1. Verifique data sources em **Connections → Data sources**
2. Teste conexão com botão "Test"
3. Mude time range para "Last 7 years" (dados são de 2016-2018)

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

### Pipeline falha na Silver layer

Verifique se todas as tabelas Bronze foram populadas:
```bash
make validate-data
```

Se Bronze mostrar 0 registros, execute novamente:
```bash
make create-tables && make pipeline
```
