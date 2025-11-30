# 🧪 Guia Completo de Testes - Olist Data Pipeline

Este guia fornece procedimentos detalhados para testar e validar toda a arquitetura do projeto.

---

## 📋 Índice

1. [Pré-requisitos](#pré-requisitos)
2. [Teste 1: Infraestrutura Base](#teste-1-infraestrutura-base)
3. [Teste 2: Prometheus & Métricas](#teste-2-prometheus--métricas)
4. [Teste 3: RabbitMQ & Filas](#teste-3-rabbitmq--filas)
5. [Teste 4: Pipeline Síncrono](#teste-4-pipeline-síncrono)
6. [Teste 5: Pipeline Assíncrono](#teste-5-pipeline-assíncrono)
7. [Teste 6: Otimizações SQL](#teste-6-otimizações-sql)
8. [Teste 7: Dashboards Grafana](#teste-7-dashboards-grafana)
9. [Teste 8: Qualidade de Dados](#teste-8-qualidade-de-dados)
10. [Teste 9: Performance & Carga](#teste-9-performance--carga)
11. [Troubleshooting](#troubleshooting)

---

## Pré-requisitos

### 1. Dataset Kaggle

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

### 2. Ambiente Docker

```bash
# Verificar Docker e Docker Compose
docker --version  # >= 20.10
docker compose version  # >= 2.0

# Verificar recursos disponíveis
docker system df
docker system info | grep -E "CPUs|Total Memory"

# Recomendado: 4+ CPUs, 8+ GB RAM
```

### 3. Variáveis de Ambiente

```bash
# Criar arquivo .env a partir do exemplo
cp .env.example .env

# Editar .env e configurar:
# - POSTGRES_PASSWORD (senha do banco)
# - RABBITMQ_PASSWORD (senha do RabbitMQ)
# - PIPELINE_MODE (sync ou async)

# Validar formato
cat .env | grep -v "^#" | grep "="
```

---

## Teste 1: Infraestrutura Base

### 1.1. Subir Serviços

```bash
# Parar e limpar containers antigos (CUIDADO: remove volumes!)
docker compose down -v

# Subir serviços em modo detached
docker compose up -d postgres grafana prometheus rabbitmq

# Aguardar inicialização (30-60 segundos)
sleep 60

# Verificar status de todos os serviços
docker compose ps
```

**✅ Resultado esperado:**
```
NAME                STATUS      PORTS
postgres            Up          0.0.0.0:5432->5432/tcp
grafana             Up          0.0.0.0:3000->3000/tcp
prometheus          Up          0.0.0.0:9090->9090/tcp
rabbitmq            Up          0.0.0.0:5672->5672/tcp, 0.0.0.0:15672->15672/tcp
```

### 1.2. Testar PostgreSQL

```bash
# Conectar ao banco via psql
docker compose exec postgres psql -U olist_user -d olist_db

# Dentro do psql, executar:
\l                           # Listar databases
\dn                          # Listar schemas (bronze, silver, gold)
\dt bronze.*                 # Listar tabelas Bronze (vazio inicialmente)
\q                           # Sair
```

**✅ Resultado esperado:** Schemas `bronze`, `silver`, `gold` existem (vazios).

### 1.3. Testar Grafana

```bash
# Acessar via navegador
open http://localhost:3000

# Credenciais padrão:
# Usuário: admin
# Senha: admin

# Verificar:
# 1. Connections > Data sources > Prometheus (deve estar conectado)
# 2. Connections > Data sources > PostgreSQL (deve estar conectado)
# 3. Dashboards > Browse > Olist E-Commerce (pasta vazia inicialmente)
```

**✅ Resultado esperado:** Grafana carrega, data sources conectados, pasta de dashboards existe.

### 1.4. Testar Prometheus

```bash
# Acessar via navegador
open http://localhost:9090

# Ir para Status > Targets
# Verificar targets:
# - pipeline (será "down" até executar pipeline)
# - prefect-agent (será "down" até executar pipeline)

# Executar query de teste:
up

# Deve retornar métricas do próprio Prometheus
```

**✅ Resultado esperado:** Prometheus carrega, targets visíveis (podem estar down).

### 1.5. Testar RabbitMQ

```bash
# Acessar Management UI via navegador
open http://localhost:15672

# Credenciais padrão:
# Usuário: olist_user
# Senha: (valor de RABBITMQ_PASSWORD em .env)

# Verificar:
# 1. Overview > Nodes (1 node: rabbit@rabbitmq)
# 2. Queues (vazio inicialmente)
# 3. Exchanges (apenas defaults: amq.*)
```

**✅ Resultado esperado:** RabbitMQ Management UI carrega, cluster saudável.

---

## Teste 2: Prometheus & Métricas

### 2.1. Inicializar Topologia RabbitMQ

```bash
# Subir container temporário para inicializar filas
docker compose run --rm pipeline python scripts/init_rabbitmq.py

# Verificar output:
# ✓ Loaded queue configuration from config/queues.yaml
# ✓ Declared exchange: bronze.exchange
# ✓ Declared exchange: silver.exchange
# ...
# ✓ Declared queue: bronze.ingestion.tasks
# ✓ Declared queue: silver.transformation.tasks
# ...
# ✓ Created binding: bronze.ingestion.tasks -> bronze.exchange (bronze.ingest.#)
# ...
# ✓ RabbitMQ topology initialized successfully
```

**✅ Verificar no RabbitMQ Management UI:**
- Exchanges: 9 exchanges criados (bronze.exchange, silver.exchange, etc.)
- Queues: 13 queues criados (bronze.ingestion.tasks, etc.)
- Bindings: Routing keys configurados

### 2.2. Executar Pipeline em Modo Síncrono (1ª execução)

```bash
# Garantir que PIPELINE_MODE=sync no .env
grep PIPELINE_MODE .env

# Subir pipeline em foreground para observar logs
docker compose up pipeline

# Observar logs em tempo real:
# - "Starting Bronze ingestion..."
# - "Starting Silver transformation..."
# - "Starting Gold modeling..."
# - "Pipeline completed successfully"
```

**⏱️ Tempo esperado:** 2-5 minutos (primeira execução, sem dados cached).

**✅ Resultado esperado:**
```
pipeline  | [INFO] Starting Bronze ingestion...
pipeline  | [INFO] Ingested 99441 records from customers
pipeline  | [INFO] Ingested 3095 records from sellers
pipeline  | ...
pipeline  | [INFO] Starting Silver transformation...
pipeline  | [INFO] Transformed 99441 records (customers)
pipeline  | ...
pipeline  | [INFO] Starting Gold modeling...
pipeline  | [INFO] Built dimension: dim_customer (99441 records)
pipeline  | ...
pipeline  | [INFO] Built fact: fact_sales (111615 records)
pipeline  | [INFO] Pipeline completed successfully in 183.45 seconds
```

### 2.3. Validar Métricas no Prometheus

```bash
# Acessar Prometheus
open http://localhost:9090

# Ir para Graph
# Executar queries de validação:

# 1. Verificar status do pipeline
olist_pipeline_current_status{layer="bronze"}
# Esperado: 2 (success)

# 2. Verificar registros ingeridos (Bronze)
sum(olist_bronze_records_ingested_total)
# Esperado: ~549,874 (total de 7 datasets)

# 3. Verificar registros transformados (Silver)
sum(olist_silver_records_transformed_total)
# Esperado: ~549,874

# 4. Verificar registros carregados (Gold)
sum(olist_gold_records_loaded_total)
# Esperado: ~253,385 (6 dims + 1 fact)

# 5. Verificar duração da execução
olist_pipeline_duration_seconds{layer="gold"}
# Esperado: 10-60 segundos

# 6. Verificar taxa de erro (deve ser baixa)
rate(olist_bronze_ingestion_errors_total[5m])
# Esperado: 0 ou muito baixo
```

**✅ Resultado esperado:** Todas as métricas retornam valores, sem erros significativos.

### 2.4. Validar Dados no Banco

```bash
# Conectar ao PostgreSQL
docker compose exec postgres psql -U olist_user -d olist_db

# Verificar contagem de registros Bronze
SELECT 'raw_customers' as table_name, COUNT(*) FROM bronze.raw_customers
UNION ALL
SELECT 'raw_sellers', COUNT(*) FROM bronze.raw_sellers
UNION ALL
SELECT 'raw_products', COUNT(*) FROM bronze.raw_products
UNION ALL
SELECT 'raw_orders', COUNT(*) FROM bronze.raw_orders
UNION ALL
SELECT 'raw_order_items', COUNT(*) FROM bronze.raw_order_items
UNION ALL
SELECT 'raw_order_payments', COUNT(*) FROM bronze.raw_order_payments
UNION ALL
SELECT 'raw_order_reviews', COUNT(*) FROM bronze.raw_order_reviews;

# Verificar contagem de registros Silver
SELECT 'customers' as table_name, COUNT(*) FROM silver.customers
UNION ALL
SELECT 'sellers', COUNT(*) FROM silver.sellers
UNION ALL
SELECT 'products', COUNT(*) FROM silver.products
UNION ALL
SELECT 'orders', COUNT(*) FROM silver.orders
UNION ALL
SELECT 'order_items', COUNT(*) FROM silver.order_items
UNION ALL
SELECT 'order_payments', COUNT(*) FROM silver.order_payments
UNION ALL
SELECT 'order_reviews', COUNT(*) FROM silver.order_reviews;

# Verificar contagem de registros Gold
SELECT 'fact_sales' as table_name, COUNT(*) FROM gold.fact_sales
UNION ALL
SELECT 'dim_customer', COUNT(*) FROM gold.dim_customer
UNION ALL
SELECT 'dim_product', COUNT(*) FROM gold.dim_product
UNION ALL
SELECT 'dim_seller', COUNT(*) FROM gold.dim_seller
UNION ALL
SELECT 'dim_date', COUNT(*) FROM gold.dim_date
UNION ALL
SELECT 'dim_location', COUNT(*) FROM gold.dim_location
UNION ALL
SELECT 'dim_payment_type', COUNT(*) FROM gold.dim_payment_type;

\q
```

**✅ Resultado esperado:**
```
Bronze:  ~549,874 registros total (7 tabelas)
Silver:  ~549,874 registros total (7 tabelas)
Gold:    ~253,385 registros total (7 tabelas)
  - fact_sales: ~111,615 registros
  - dim_customer: ~99,441 registros
  - dim_product: ~32,951 registros
  - dim_seller: ~3,095 registros
  - dim_date: ~1,095 registros (3 anos)
  - dim_location: ~8,011 registros
  - dim_payment_type: ~4 registros
```

---

## Teste 3: RabbitMQ & Filas

### 3.1. Verificar Filas Criadas

```bash
# Acessar RabbitMQ Management UI
open http://localhost:15672

# Ir para Queues > All queues
# Verificar que existem 13 queues:

# Task Queues (4):
# - bronze.ingestion.tasks
# - silver.transformation.tasks
# - gold.dimension.tasks
# - gold.fact.tasks

# Event Queues (3):
# - bronze.completed.events
# - silver.completed.events
# - gold.completed.events

# Notification Queue (1):
# - notifications.pipeline.events

# Dead Letter Queues (5):
# - bronze.ingestion.tasks.dlq
# - silver.transformation.tasks.dlq
# - gold.dimension.tasks.dlq
# - gold.fact.tasks.dlq
# - notifications.pipeline.events.dlq
```

**✅ Resultado esperado:** 13 queues declaradas, todas vazias (Ready: 0, Unacked: 0).

### 3.2. Verificar Exchanges

```bash
# No RabbitMQ Management UI, ir para Exchanges

# Verificar exchanges criados (9 + defaults):
# - bronze.exchange (topic)
# - silver.exchange (topic)
# - gold.exchange (topic)
# - notifications.exchange (topic)
# - bronze.dlx (topic)
# - silver.dlx (topic)
# - gold.dlx (topic)
# - notifications.dlx (topic)
# - global.dlx (fanout)
```

**✅ Resultado esperado:** 9 exchanges customizados + exchanges padrão do RabbitMQ.

### 3.3. Verificar Bindings

```bash
# No RabbitMQ Management UI, clicar em um exchange (ex: bronze.exchange)

# Ir para a aba "Bindings"

# Verificar bindings:
# From: bronze.exchange -> To: bronze.ingestion.tasks
#   Routing key: bronze.ingest.#
#
# From: bronze.exchange -> To: bronze.completed.events
#   Routing key: bronze.completed.#
```

**✅ Resultado esperado:** Cada exchange tem bindings corretos para suas queues.

### 3.4. Testar Publicação Manual de Mensagem

```bash
# No RabbitMQ Management UI, ir para Queues > bronze.ingestion.tasks

# Clicar em "Publish message"
# Payload (JSON):
{
  "dataset": "customers"
}

# Properties:
# - delivery_mode: 2 (persistent)

# Clicar em "Publish message"

# Verificar que a mensagem aparece em "Queued messages"
# Ready: 1
```

**✅ Resultado esperado:** Mensagem publicada com sucesso, aparece na fila.

### 3.5. Limpar Fila de Teste

```bash
# Ainda no RabbitMQ Management UI, em bronze.ingestion.tasks
# Clicar em "Purge Messages" para remover a mensagem de teste
```

---

## Teste 4: Pipeline Síncrono

### 4.1. Limpar Dados Anteriores

```bash
# Parar pipeline
docker compose down pipeline

# Limpar banco de dados
docker compose exec postgres psql -U olist_user -d olist_db <<EOF
TRUNCATE TABLE bronze.raw_customers CASCADE;
TRUNCATE TABLE bronze.raw_sellers CASCADE;
TRUNCATE TABLE bronze.raw_products CASCADE;
TRUNCATE TABLE bronze.raw_orders CASCADE;
TRUNCATE TABLE bronze.raw_order_items CASCADE;
TRUNCATE TABLE bronze.raw_order_payments CASCADE;
TRUNCATE TABLE bronze.raw_order_reviews CASCADE;
TRUNCATE TABLE silver.customers CASCADE;
TRUNCATE TABLE silver.sellers CASCADE;
TRUNCATE TABLE silver.products CASCADE;
TRUNCATE TABLE silver.orders CASCADE;
TRUNCATE TABLE silver.order_items CASCADE;
TRUNCATE TABLE silver.order_payments CASCADE;
TRUNCATE TABLE silver.order_reviews CASCADE;
TRUNCATE TABLE gold.fact_sales CASCADE;
TRUNCATE TABLE gold.dim_customer CASCADE;
TRUNCATE TABLE gold.dim_product CASCADE;
TRUNCATE TABLE gold.dim_seller CASCADE;
TRUNCATE TABLE gold.dim_date CASCADE;
TRUNCATE TABLE gold.dim_location CASCADE;
TRUNCATE TABLE gold.dim_payment_type CASCADE;
EOF
```

### 4.2. Configurar Modo Síncrono

```bash
# Editar .env
nano .env

# Garantir que:
PIPELINE_MODE=sync

# Salvar e sair (Ctrl+O, Enter, Ctrl+X)
```

### 4.3. Executar Pipeline

```bash
# Subir pipeline em foreground
docker compose up pipeline

# Observar logs sequenciais:
# 1. Bronze ingestion (7 datasets em sequência)
# 2. Silver transformation (7 datasets em sequência)
# 3. Gold modeling (6 dimensions + 1 fact em sequência)
```

**⏱️ Tempo esperado:** 2-5 minutos.

**✅ Resultado esperado:**
- Nenhum erro nos logs
- Mensagem final: "Pipeline completed successfully"
- Prometheus metrics atualizados

### 4.4. Validar Idempotência

```bash
# Executar pipeline novamente SEM limpar dados
docker compose up pipeline

# Observar logs:
# - "Duplicate records detected" (esperado)
# - Contagens de registros devem permanecer iguais
# - Nenhum erro

# Verificar contagens no banco (devem ser iguais à primeira execução)
docker compose exec postgres psql -U olist_user -d olist_db -c "SELECT COUNT(*) FROM gold.fact_sales;"
```

**✅ Resultado esperado:** Pipeline executa sem erros, contagens permanecem iguais (idempotente).

---

## Teste 5: Pipeline Assíncrono

### 5.1. Limpar Dados

```bash
# Seguir mesmos passos de Teste 4.1 para limpar dados
docker compose down

# Executar TRUNCATE em todas as tabelas (script do Teste 4.1)
```

### 5.2. Configurar Modo Assíncrono

```bash
# Editar .env
nano .env

# Alterar para:
PIPELINE_MODE=async

# Salvar e sair
```

### 5.3. Inicializar RabbitMQ Topology

```bash
# Subir apenas RabbitMQ
docker compose up -d rabbitmq

# Aguardar 30 segundos
sleep 30

# Inicializar topology
docker compose run --rm pipeline python scripts/init_rabbitmq.py
```

**✅ Verificar:** Mensagem "RabbitMQ topology initialized successfully".

### 5.4. Subir Workers

```bash
# Subir todos os workers em background
docker compose up -d bronze-worker silver-worker gold-worker

# Verificar status
docker compose ps | grep worker

# Deve mostrar:
# bronze-worker-1  Up
# bronze-worker-2  Up
# bronze-worker-3  Up
# silver-worker-1  Up
# silver-worker-2  Up
# gold-worker-1    Up
# gold-worker-2    Up
```

### 5.5. Executar Pipeline Dispatcher

```bash
# Subir dispatcher em foreground para observar logs
docker compose up pipeline

# Observar logs:
# - "Publishing Bronze ingestion tasks..."
# - "Published task: bronze.ingest.customers"
# - "Published task: bronze.ingest.sellers"
# - ...
# - "Listening for Bronze completion events..."

# Em paralelo, observar logs dos workers em outro terminal:
docker compose logs -f bronze-worker-1
```

**✅ Resultado esperado:**
- Dispatcher publica 7 tarefas Bronze
- Workers consomem tarefas em paralelo
- Eventos de conclusão são publicados
- Dispatcher recebe eventos e dispara Silver quando Bronze completa
- Processo se repete para Silver → Gold

### 5.6. Monitorar Filas no RabbitMQ

```bash
# Acessar RabbitMQ Management UI
open http://localhost:15672

# Ir para Queues

# Observar em tempo real:
# 1. bronze.ingestion.tasks: Messages vão de 7 → 0
# 2. bronze.completed.events: Messages aparecem (7 eventos)
# 3. silver.transformation.tasks: Messages vão de 7 → 0
# 4. silver.completed.events: Messages aparecem (7 eventos)
# 5. gold.dimension.tasks: Messages vão de 6 → 0
# 6. gold.fact.tasks: Messages vão de 1 → 0
# 7. gold.completed.events: Messages aparecem (7 eventos)

# Ir para Connections
# Verificar 7 conexões ativas (1 dispatcher + 7 workers - 1 para cada réplica)
```

**✅ Resultado esperado:**
- Mensagens fluem pelas filas
- Todas as filas voltam a 0 (vazias)
- 7 conexões ativas durante execução

### 5.7. Validar Performance Paralela

```bash
# Comparar tempo de execução:

# Síncrono (Teste 4.3): ~2-5 minutos
# Assíncrono (Teste 5.5): ~1-3 minutos (30-50% mais rápido)

# Verificar métricas no Prometheus
open http://localhost:9090

# Query:
histogram_quantile(0.95, rate(olist_pipeline_duration_seconds_bucket[5m]))

# Comparar p95 latency entre execuções síncronas e assíncronas
```

**✅ Resultado esperado:** Pipeline assíncrono é mais rápido devido ao paralelismo.

---

## Teste 6: Otimizações SQL

### 6.1. Executar Queries ANTES dos Índices

```bash
# Conectar ao banco
docker compose exec postgres psql -U olist_user -d olist_db

# Executar script de teste de performance (BASELINE)
\i sql/test_queries_performance.sql

# Observar output de EXPLAIN ANALYZE:
# - Planning Time: 0.XXX ms
# - Execution Time: XXX ms (anotar valores)
# - Seq Scan aparece em muitos nodes
# - Buffers: shared hit=XXXX read=XXXX
```

**📝 Anotar tempos de baseline:**
```
Q1 (Monthly GMV):          ____ ms
Q2 (Category/Region):      ____ ms
Q3 (Seller Performance):   ____ ms
Q4 (Late Delivery):        ____ ms
Q5 (CLV):                  ____ ms
Q6 (Payment Distribution): ____ ms
Q7 (Review Score):         ____ ms
Q8 (Delivery Performance): ____ ms
```

### 6.2. Criar Índices

```bash
# Ainda no psql, executar script de índices
\i sql/optimization_indexes.sql

# Observar output:
# CREATE INDEX idx_fact_sales_status_date...
# CREATE INDEX idx_fact_sales_customer_product...
# ...
# (8 índices criados)

# Verificar índices criados
\di gold.*

# Deve listar 8 índices novos + índices de PK/FK
```

**✅ Resultado esperado:** 8 índices criados sem erros.

### 6.3. Executar Queries DEPOIS dos Índices

```bash
# Executar novamente o script de teste
\i sql/test_queries_performance.sql

# Observar diferenças no EXPLAIN ANALYZE:
# - Execution Time: Reduzido em 80-90%
# - Index Scan / Index Only Scan aparece (em vez de Seq Scan)
# - Bitmap Index Scan para índices parciais
# - Buffers: shared hit maior (menos disk I/O)
```

**📝 Anotar tempos otimizados:**
```
Q1 (Monthly GMV):          ____ ms (melhoria: ___%)
Q2 (Category/Region):      ____ ms (melhoria: ___%)
Q3 (Seller Performance):   ____ ms (melhoria: ___%)
Q4 (Late Delivery):        ____ ms (melhoria: ___%)
Q5 (CLV):                  ____ ms (melhoria: ___%)
Q6 (Payment Distribution): ____ ms (melhoria: ___%)
Q7 (Review Score):         ____ ms (melhoria: ___%)
Q8 (Delivery Performance): ____ ms (melhoria: ___%)
```

**✅ Resultado esperado:** Redução de 80-90% no tempo de execução.

### 6.4. Criar Materialized Views

```bash
# Executar script de MV
\i sql/materialized_views.sql

# Observar output:
# CREATE MATERIALIZED VIEW mv_monthly_sales...
# CREATE MATERIALIZED VIEW mv_seller_performance...
# CREATE MATERIALIZED VIEW mv_category_performance...
# CREATE FUNCTION refresh_all_materialized_views()...

# Verificar MVs criadas
\dv gold.*

# Deve listar 3 MVs

# Verificar conteúdo
SELECT COUNT(*) FROM gold.mv_monthly_sales;
SELECT COUNT(*) FROM gold.mv_seller_performance;
SELECT COUNT(*) FROM gold.mv_category_performance;
```

**✅ Resultado esperado:**
- 3 MVs criadas
- mv_monthly_sales: ~24 linhas (2 anos * 12 meses)
- mv_seller_performance: ~3,095 linhas (1 por seller)
- mv_category_performance: ~70 linhas (categorias)

### 6.5. Testar Refresh de MVs

```bash
# Executar função de refresh
SELECT gold.refresh_all_materialized_views();

# Observar output:
# NOTICE: Refreshing mv_monthly_sales...
# NOTICE: Refreshing mv_seller_performance...
# NOTICE: Refreshing mv_category_performance...
# refresh_all_materialized_views
# --------------------------------
# (1 row)

# Verificar tempo de refresh (deve ser < 30 segundos)
\timing on
SELECT gold.refresh_all_materialized_views();
\timing off

\q
```

**✅ Resultado esperado:** Refresh completa em < 30 segundos.

---

## Teste 7: Dashboards Grafana

### 7.1. Acessar Grafana

```bash
# Abrir Grafana
open http://localhost:3000

# Login: admin / admin
# (trocar senha se solicitado)
```

### 7.2. Verificar Dashboards Provisionados

```bash
# Ir para Dashboards > Browse

# Verificar que a pasta "Olist E-Commerce" existe

# Expandir pasta, deve conter 4 dashboards:
# 1. 01 - Platform Observability
# 2. 02 - Executive Business Intelligence
# 3. 03 - Data Quality & Observability
# 4. 04 - Revenue & Growth Analytics
```

**✅ Resultado esperado:** 4 dashboards visíveis na pasta.

### 7.3. Testar Dashboard 1 - Platform Observability

```bash
# Clicar em "01 - Platform Observability"

# Verificar:
# Row 1 - Pipeline Status Overview:
#   - Pipeline Status: SUCCESS (verde)
#   - Success Rate: 100% (ou próximo)
#   - Last Successful Run: "X minutes ago"
#   - Records Processed: ~549,874
#   - Total Errors: 0 (ou muito baixo)

# Row 2 - Golden Signals: Latency:
#   - Pipeline Execution Duration: Gráfico com 3 linhas (bronze/silver/gold)
#   - Valores típicos: Bronze ~30s, Silver ~60s, Gold ~15s

# Row 3 - Golden Signals: Traffic:
#   - Records Processing Rate: Gráfico de área
#   - Pipeline Executions: Barras mostrando execuções

# Row 4 - Golden Signals: Errors:
#   - Error Rate by Layer: Deve estar próximo de 0%
#   - Top Error Types: Vazio ou com poucos erros
#   - Failed Operations: Vazio

# Row 5 - Layer-Specific Metrics:
#   - Bronze: 7 barras (1 por dataset)
#   - Silver: 7 barras
#   - Gold: 7 barras

# Row 6 - Resource Utilization:
#   - Database Connections: Gauge mostrando ~1-5 conexões
#   - Service Health: Pipeline = 1 (UP)
#   - Scrape Duration: Baixo (< 1s)
```

**✅ Resultado esperado:** Todos os painéis carregam com dados, sem erros.

### 7.4. Testar Dashboard 2 - Executive Business Intelligence

```bash
# Clicar em "02 - Executive Business Intelligence"

# Verificar:
# Row 1 - Business KPIs:
#   - GMV (24h): Valor em R$ (ex: R$ 123.456,78)
#   - Total Orders: Número de pedidos
#   - Avg Order Value: R$ por pedido
#   - Customer Satisfaction: Gauge (1-5 estrelas, tipicamente ~4.0)
#   - Active Customers: Número de clientes

# Row 2 - Temporal Trends:
#   - Daily GMV Trend: Gráfico de linha/área mostrando tendência
#   - Orders by Status: Áreas empilhadas (delivered/shipped/invoiced)
#   - Active Customers Trend: Linha mostrando evolução

# Row 3 - Geographic & Category:
#   - Revenue by Region: 5 barras (Norte, Nordeste, Centro-Oeste, Sudeste, Sul)
#   - Top 10 Categories: Barras horizontais
#   - Top States by GMV: Tabela com SP, RJ, MG no topo

# Row 4 - Operational Health:
#   - Delivery Performance: Tabela com late %, avg days
#   - Payment Method Distribution: Donut (credit_card ~70%)
#   - Review Score Distribution: Barras (score 5 > 4 > 3 > 2 > 1)
```

**✅ Resultado esperado:** Dados de negócio carregam, valores coerentes.

### 7.5. Testar Dashboard 3 - Data Quality & Observability

```bash
# Clicar em "03 - Data Quality & Observability"

# Verificar:
# Row 1 - Data Quality Overview:
#   - Total Records Rejected: Baixo (< 1000)
#   - Rejection Rate %: Gauge mostrando < 1% (verde)
#   - Validation Errors: Baixo
#   - Duplicate Records: Pode ter valores (se rodou 2x)

# Row 2 - Bronze Layer Quality:
#   - Ingested vs Rejected: Ingested >> Rejected
#   - Validation Errors by Type: Donut (se houver erros)
#   - Records Rejected by Reason: Barras (ex: duplicate)
#   - File Processing Status: Tabela vazia (sem falhas)

# Row 3 - Silver Layer Quality:
#   - Transformation Success Rate: Gauge ~100% (verde)
#   - Records Rejected by Transformer: Vazio ou mínimo
#   - Transformation Errors: Tabela vazia

# Row 4 - Gold Layer Quality:
#   - Dimension & Fact Build Status: Tabela com 7 linhas
#     Todas com "Records Loaded" > 0, "Records Rejected" baixo
#   - Fact Table Load Quality: Gráfico mostrando loaded >> rejected

# Row 5 - Schema Validation:
#   - Database Record Counts: Tabela com todas as 21 tabelas
#     Bronze (7), Silver (7), Gold (7), todas com contagens
#   - Data Freshness: "X minutes ago" (recente)
```

**✅ Resultado esperado:** Qualidade alta (>99%), poucos erros/rejeições.

### 7.6. Testar Dashboard 4 - Revenue & Growth Analytics

```bash
# Clicar em "04 - Revenue & Growth Analytics"

# Verificar:
# Row 1 - Sales Performance:
#   - GMV (This Month): Valor em R$
#   - Total Orders: Número de pedidos
#   - Avg Order Value: R$ por pedido
#   - Active Customers: Número de clientes
#   - Revenue by Payment Type: Donut (credit_card dominante)

# Row 2 - Temporal Analysis:
#   - Monthly GMV Trend: Linha mostrando evolução temporal
#   - Orders by Day of Week: Barras (segunda-feira a domingo)

# Row 3 - Customer Analytics:
#   - CLV Distribution: Histograma com 6 buckets (0-100, 100-250, ...)
#   - Customer Segmentation: Donut (One-time Buyer > Low > Medium > High)
#   - Customer Metrics by Region: Tabela com Avg CLV por região

# Row 4 - Seller Performance:
#   - Top 20 Sellers by Revenue: Tabela detalhada
#     Colunas: Seller ID, State, Orders, Revenue, Avg Item Value, Delivery Days, Review Score, Late %
#     Valores color-coded (verde = bom, vermelho = ruim)

# Row 5 - Product Analytics:
#   - Top 10 Categories by Revenue: Barras horizontais
#     Tipicamente: bed_bath_table, health_beauty, sports_leisure no topo
#   - Review Score Distribution: Barras (5 > 4 > 3 > 2 > 1)

# Row 6 - Delivery & Operations:
#   - Late Delivery Analysis by State: Tabela
#     Estados com late % color-coded
#   - Delivery Days Distribution: Histograma
#     Maior concentração em 6-15 dias
```

**✅ Resultado esperado:** Insights de negócio claros, drill-downs funcionando.

### 7.7. Testar Variáveis Interativas

```bash
# No Dashboard 1 (Platform Observability):
# Topo da página, testar dropdown "Layer"
# - Selecionar "bronze" → painéis filtram para bronze
# - Selecionar "All" → painéis voltam a mostrar todas as layers

# No Dashboard 2 (Executive BI):
# Testar dropdown "Region"
# - Selecionar "Sudeste" → GMV e métricas filtram para Sudeste
# - Selecionar "All" → volta a mostrar todas as regiões

# No Dashboard 4 (Revenue & Growth):
# Testar dropdown "Category"
# - Selecionar "health_beauty" → Top 10 Categories filtra
# - Selecionar "All" → volta a mostrar todas
```

**✅ Resultado esperado:** Filtros funcionam, painéis atualizam instantaneamente.

### 7.8. Testar Time Range

```bash
# Em qualquer dashboard, no canto superior direito
# Clicar no seletor de tempo (ex: "Last 6 hours")

# Testar diferentes ranges:
# - Last 15 minutes
# - Last 1 hour
# - Last 6 hours
# - Last 24 hours
# - Last 7 days
# - Last 30 days

# Observar que:
# - Gráficos atualizam para o período selecionado
# - Stat panels recalculam valores
# - Tabelas filtram dados
```

**✅ Resultado esperado:** Time range funciona corretamente em todos os dashboards.

---

## Teste 8: Qualidade de Dados

### 8.1. Validar Integridade Referencial

```bash
# Conectar ao banco
docker compose exec postgres psql -U olist_user -d olist_db

# Verificar FKs na fact_sales
-- Todos os customer_key devem existir em dim_customer
SELECT COUNT(*) FROM gold.fact_sales f
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_customer c WHERE c.customer_key = f.customer_key);
-- Esperado: 0

-- Todos os product_key devem existir em dim_product
SELECT COUNT(*) FROM gold.fact_sales f
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_product p WHERE p.product_key = f.product_key);
-- Esperado: 0

-- Todos os seller_key devem existir em dim_seller
SELECT COUNT(*) FROM gold.fact_sales f
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_seller s WHERE s.seller_key = f.seller_key);
-- Esperado: 0

-- Todos os order_date_key devem existir em dim_date
SELECT COUNT(*) FROM gold.fact_sales f
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_date d WHERE d.date_key = f.order_date_key);
-- Esperado: 0
```

**✅ Resultado esperado:** Todas as queries retornam 0 (nenhuma FK órfã).

### 8.2. Validar Cálculos de Agregação

```bash
# Verificar GMV total
SELECT
  SUM(total_item_value) as gmv_fact,
  (SELECT SUM(price * quantity) FROM silver.order_items) as gmv_silver
FROM gold.fact_sales;
-- Esperado: gmv_fact ≈ gmv_silver (diferença < 0.01%)

# Verificar contagem de pedidos
SELECT
  COUNT(DISTINCT order_id) as orders_fact,
  (SELECT COUNT(DISTINCT order_id) FROM silver.orders) as orders_silver
FROM gold.fact_sales;
-- Esperado: orders_fact = orders_silver
```

**✅ Resultado esperado:** Agregações consistentes entre Silver e Gold.

### 8.3. Validar Deduplicação

```bash
# Verificar se há duplicatas em dimensões (não deveria)
SELECT customer_id, COUNT(*)
FROM gold.dim_customer
GROUP BY customer_id
HAVING COUNT(*) > 1;
-- Esperado: 0 linhas

SELECT product_id, COUNT(*)
FROM gold.dim_product
GROUP BY product_id
HAVING COUNT(*) > 1;
-- Esperado: 0 linhas

SELECT seller_id, COUNT(*)
FROM gold.dim_seller
GROUP BY seller_id
HAVING COUNT(*) > 1;
-- Esperado: 0 linhas
```

**✅ Resultado esperado:** Nenhuma duplicata em dimensões.

### 8.4. Validar Valores Nulos Críticos

```bash
# Verificar NULLs em colunas obrigatórias da fact_sales
SELECT
  COUNT(*) FILTER (WHERE order_id IS NULL) as null_order_id,
  COUNT(*) FILTER (WHERE customer_key IS NULL) as null_customer_key,
  COUNT(*) FILTER (WHERE product_key IS NULL) as null_product_key,
  COUNT(*) FILTER (WHERE seller_key IS NULL) as null_seller_key,
  COUNT(*) FILTER (WHERE order_date_key IS NULL) as null_order_date_key,
  COUNT(*) FILTER (WHERE total_item_value IS NULL) as null_total_value
FROM gold.fact_sales;
-- Esperado: Todos 0 (exceto campos opcionais como review_score)

\q
```

**✅ Resultado esperado:** Nenhum NULL em campos obrigatórios.

---

## Teste 9: Performance & Carga

### 9.1. Testar Múltiplas Execuções Concorrentes (Async)

```bash
# Configurar modo async
echo "PIPELINE_MODE=async" >> .env

# Subir workers
docker compose up -d bronze-worker silver-worker gold-worker

# Em 3 terminais diferentes, executar:
# Terminal 1:
docker compose run --rm pipeline python -c "from src.orchestration.pipeline_dispatcher import PipelineDispatcher; PipelineDispatcher().start_pipeline()"

# Terminal 2 (aguardar 5 segundos):
docker compose run --rm pipeline python -c "from src.orchestration.pipeline_dispatcher import PipelineDispatcher; PipelineDispatcher().start_pipeline()"

# Terminal 3 (aguardar 5 segundos):
docker compose run --rm pipeline python -c "from src.orchestration.pipeline_dispatcher import PipelineDispatcher; PipelineDispatcher().start_pipeline()"

# Observar RabbitMQ:
# - Queues devem processar mensagens em paralelo
# - Conexões: ~7 workers + 3 dispatchers = 10 conexões
# - Mensagens são distribuídas entre workers (load balancing)
```

**✅ Resultado esperado:**
- 3 execuções concorrentes sem erros
- Workers processam mensagens em paralelo
- Nenhuma mensagem perdida

### 9.2. Testar Recuperação de Falha (DLQ)

```bash
# Simular falha forçada em um worker

# Editar src/orchestration/bronze_consumer.py temporariamente
nano src/orchestration/bronze_consumer.py

# Adicionar após linha 40 (dentro de process_message):
# if message['dataset'] == 'customers':
#     raise Exception("Simulated failure")

# Salvar e reiniciar bronze-worker
docker compose restart bronze-worker

# Executar pipeline
docker compose run --rm pipeline python -c "from src.orchestration.pipeline_dispatcher import PipelineDispatcher; PipelineDispatcher().start_pipeline()"

# Observar RabbitMQ:
# - Mensagem de 'customers' vai para bronze.ingestion.tasks.dlq
# - Após 60 segundos (TTL), mensagem retorna para bronze.ingestion.tasks
# - Worker tenta processar novamente
# - Se falhar 3x, mensagem fica na DLQ

# Reverter alteração
nano src/orchestration/bronze_consumer.py
# Remover as 2 linhas adicionadas

# Reiniciar worker
docker compose restart bronze-worker
```

**✅ Resultado esperado:**
- DLQ captura mensagem falhada
- Retry automático após TTL
- Sistema resiliente a falhas temporárias

### 9.3. Benchmark de Queries SQL

```bash
# Conectar ao banco
docker compose exec postgres psql -U olist_user -d olist_db

# Habilitar timing
\timing on

-- Query 1: Monthly GMV (com índice)
SELECT
  d.year, d.month, d.month_name,
  COUNT(DISTINCT f.order_id) as total_orders,
  SUM(f.total_item_value) as gmv
FROM gold.fact_sales f
INNER JOIN gold.dim_date d ON f.order_date_key = d.date_key
WHERE f.order_status IN ('delivered', 'shipped', 'invoiced')
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;
-- Anotar tempo: ____ ms

-- Query 2: Top 10 Sellers (com índice)
SELECT
  s.seller_id, s.seller_state,
  COUNT(*) as total_items,
  SUM(f.total_item_value) as total_revenue
FROM gold.fact_sales f
INNER JOIN gold.dim_seller s ON f.seller_key = s.seller_key
WHERE f.order_status IN ('delivered', 'shipped')
GROUP BY s.seller_id, s.seller_state
ORDER BY total_revenue DESC
LIMIT 10;
-- Anotar tempo: ____ ms

-- Query 3: Late Delivery Rate (com índice parcial)
SELECT
  l.state,
  COUNT(*) as total_deliveries,
  SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END) as late_deliveries,
  ROUND(SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END)::DECIMAL / COUNT(*) * 100, 2) as late_rate
FROM gold.fact_sales f
INNER JOIN gold.dim_location l ON f.location_key = l.location_key
WHERE f.order_status = 'delivered'
GROUP BY l.state
ORDER BY late_rate DESC;
-- Anotar tempo: ____ ms

\timing off
\q
```

**✅ Resultado esperado (com índices):**
- Query 1: < 50 ms
- Query 2: < 30 ms
- Query 3: < 40 ms

### 9.4. Stress Test - Volume de Dados

```bash
# (Opcional) Importar dataset adicional ou duplicar dados

# Criar cópia de fact_sales para testar com volume maior
docker compose exec postgres psql -U olist_user -d olist_db <<EOF
-- Duplicar dados (2x volume)
INSERT INTO gold.fact_sales
SELECT
  nextval('gold.fact_sales_sale_key_seq'),
  order_id || '_dup',
  order_item_id,
  customer_key,
  product_key,
  seller_key,
  order_date_key,
  delivery_date_key,
  location_key,
  payment_type_key,
  order_status,
  item_quantity,
  item_price,
  freight_value,
  total_item_value,
  payment_value,
  review_score,
  order_purchase_timestamp,
  order_delivered_timestamp,
  delivery_days,
  delivery_vs_estimate_days,
  is_late_delivery
FROM gold.fact_sales;

-- Verificar nova contagem
SELECT COUNT(*) FROM gold.fact_sales;
-- Esperado: ~223,230 (dobro do original)
EOF

# Re-executar benchmark de queries (Teste 9.3)
# Verificar se tempo aumentou proporcionalmente (não deveria dobrar devido a índices)
```

**✅ Resultado esperado:**
- Queries permanecem rápidas mesmo com 2x dados
- Índices escalam bem

---

## Troubleshooting

### Problema 1: Container não sobe

```bash
# Erro: "docker compose up" falha

# Solução 1: Verificar logs
docker compose logs <service_name>

# Solução 2: Verificar recursos
docker system df
docker system prune  # Limpar recursos não utilizados

# Solução 3: Reconstruir imagem
docker compose build --no-cache <service_name>
docker compose up -d <service_name>
```

### Problema 2: Prometheus não scrape pipeline

```bash
# Erro: Target "pipeline" está "down" no Prometheus

# Solução 1: Verificar se pipeline está rodando
docker compose ps pipeline

# Solução 2: Verificar se porta 8000 está exposta
docker compose exec pipeline curl http://localhost:8000/metrics

# Solução 3: Verificar configuração do Prometheus
cat docker/prometheus/prometheus.yml | grep pipeline

# Solução 4: Reiniciar Prometheus
docker compose restart prometheus
```

### Problema 3: RabbitMQ - Mensagens não são consumidas

```bash
# Erro: Mensagens ficam em "Ready" na fila, mas workers não consomem

# Solução 1: Verificar logs do worker
docker compose logs bronze-worker-1

# Solução 2: Verificar conexões no RabbitMQ Management
# Ir para Connections, verificar se workers estão conectados

# Solução 3: Verificar prefetch count
# Se prefetch=0, workers não vão consumir
grep RABBITMQ_PREFETCH_COUNT .env
# Deve ser > 0 (recomendado: 1-3)

# Solução 4: Reiniciar workers
docker compose restart bronze-worker silver-worker gold-worker
```

### Problema 4: Grafana - Dashboard vazio

```bash
# Erro: Dashboard carrega, mas painéis não mostram dados

# Solução 1: Verificar data sources
# Grafana > Connections > Data sources
# Testar conexão com "Test" button

# Solução 2: Verificar se há dados no Prometheus
# Abrir Prometheus (localhost:9090)
# Executar query: up
# Deve retornar métricas

# Solução 3: Verificar se há dados no PostgreSQL
docker compose exec postgres psql -U olist_user -d olist_db -c "SELECT COUNT(*) FROM gold.fact_sales;"

# Solução 4: Verificar time range do dashboard
# Dashboard pode estar configurado para período sem dados
# Mudar time range para "Last 30 days"

# Solução 5: Verificar query do painel
# Clicar em painel > Edit > ver query
# Executar query manualmente no Prometheus ou psql
```

### Problema 5: Pipeline falha com erro de conexão

```bash
# Erro: "FATAL: password authentication failed for user olist_user"

# Solução 1: Verificar .env
cat .env | grep POSTGRES_PASSWORD

# Solução 2: Recriar banco com nova senha
docker compose down -v postgres
# Editar .env com nova senha
docker compose up -d postgres

# Solução 3: Verificar se variáveis foram propagadas
docker compose exec pipeline env | grep POSTGRES
```

### Problema 6: Índices não melhoram performance

```bash
# Erro: Queries ainda lentas após criar índices

# Solução 1: Verificar se índices foram criados
docker compose exec postgres psql -U olist_user -d olist_db -c "\di gold.*"

# Solução 2: Forçar uso de índices
docker compose exec postgres psql -U olist_user -d olist_db -c "SET enable_seqscan = OFF;"
# Re-executar query

# Solução 3: Analisar tabelas
docker compose exec postgres psql -U olist_user -d olist_db <<EOF
ANALYZE gold.fact_sales;
ANALYZE gold.dim_customer;
ANALYZE gold.dim_product;
ANALYZE gold.dim_seller;
ANALYZE gold.dim_date;
ANALYZE gold.dim_location;
ANALYZE gold.dim_payment_type;
EOF

# Solução 4: Vacuum tabelas (se muitas updates)
docker compose exec postgres psql -U olist_user -d olist_db -c "VACUUM ANALYZE gold.fact_sales;"
```

### Problema 7: Workers consomem mesma mensagem múltiplas vezes

```bash
# Erro: Logs mostram workers processando mesma task repetidamente

# Causa: Worker não está fazendo ACK da mensagem

# Solução 1: Verificar código do consumer
# Garantir que channel.basic_ack(delivery_tag) é chamado

# Solução 2: Verificar logs de erro
docker compose logs bronze-worker-1 | grep ERROR

# Solução 3: Verificar TTL da DLQ
# Se TTL muito curto (< 60s), mensagens retornam rápido demais

# Solução 4: Purgar fila e reiniciar
# RabbitMQ Management > Queues > bronze.ingestion.tasks > Purge
docker compose restart bronze-worker
```

---

## ✅ Checklist Final de Validação

### Infraestrutura
- [ ] PostgreSQL rodando, schemas criados (bronze, silver, gold)
- [ ] Grafana acessível (localhost:3000), data sources conectados
- [ ] Prometheus acessível (localhost:9090), targets visíveis
- [ ] RabbitMQ acessível (localhost:15672), topology criada

### Pipeline
- [ ] Pipeline síncrono executa sem erros
- [ ] Pipeline assíncrono executa sem erros
- [ ] Idempotência validada (2ª execução não duplica dados)
- [ ] Métricas Prometheus sendo coletadas

### Dados
- [ ] Bronze: ~549,874 registros (7 tabelas)
- [ ] Silver: ~549,874 registros (7 tabelas)
- [ ] Gold: ~253,385 registros (7 tabelas)
  - [ ] fact_sales: ~111,615 registros
  - [ ] dim_customer: ~99,441 registros
  - [ ] dim_product: ~32,951 registros
  - [ ] dim_seller: ~3,095 registros
  - [ ] dim_date: ~1,095 registros
  - [ ] dim_location: ~8,011 registros
  - [ ] dim_payment_type: ~4 registros
- [ ] Integridade referencial válida (todas FKs existem)
- [ ] Sem duplicatas em dimensões
- [ ] Agregações consistentes (Silver = Gold)

### Otimizações SQL
- [ ] 8 índices criados
- [ ] Queries 80-90% mais rápidas
- [ ] EXPLAIN ANALYZE mostra Index Scan (não Seq Scan)
- [ ] 3 materialized views criadas
- [ ] Função de refresh funciona

### RabbitMQ
- [ ] 9 exchanges criados
- [ ] 13 queues criados
- [ ] Bindings corretos
- [ ] Workers consomem mensagens
- [ ] DLQ funciona (retry automático)
- [ ] Mensagens não se perdem

### Grafana Dashboards
- [ ] Dashboard 1 (Platform Observability) carrega com dados
- [ ] Dashboard 2 (Executive BI) carrega com dados
- [ ] Dashboard 3 (Data Quality) carrega com dados
- [ ] Dashboard 4 (Revenue & Growth) carrega com dados
- [ ] Variáveis interativas funcionam (layer, region, category)
- [ ] Time range funciona
- [ ] Drill-downs funcionam

### Performance
- [ ] Pipeline síncrono: 2-5 minutos
- [ ] Pipeline assíncrono: 1-3 minutos (30-50% mais rápido)
- [ ] Queries SQL: < 50ms (com índices)
- [ ] Grafana dashboards: < 2s para carregar
- [ ] Prometheus scrape: < 1s

### Qualidade
- [ ] Taxa de rejeição < 1%
- [ ] Taxa de erro < 0.1%
- [ ] Latência p95 < thresholds (Bronze <60s, Silver <120s, Gold <60s)
- [ ] Nenhuma FK órfã
- [ ] Nenhum NULL em campos obrigatórios

---

## 📊 Relatório de Testes (Template)

```
# Relatório de Testes - Olist Data Pipeline
Data: ___________
Testado por: ___________

## Resumo Executivo
- ✅ Todos os testes passaram
- ⚠️  X testes com warnings
- ❌ Y testes falharam

## Métricas de Performance
- Pipeline síncrono: ___ minutos
- Pipeline assíncrono: ___ minutos
- Speedup: ___% (async vs sync)
- Query SQL (avg): ___ ms

## Qualidade de Dados
- Registros Bronze: ___________
- Registros Silver: ___________
- Registros Gold: ___________
- Taxa de rejeição: ___%
- Taxa de erro: ___%

## Dashboards Grafana
- Dashboard 1: ✅/❌
- Dashboard 2: ✅/❌
- Dashboard 3: ✅/❌
- Dashboard 4: ✅/❌

## Issues Identificados
1. ___________
2. ___________

## Observações
___________
```

---

## 🎯 Próximos Passos

Após validar tudo:

1. **Agendar execução automática** (Task 5 - Prefect)
2. **Configurar alertas** no Grafana
3. **Documentar runbook** operacional
4. **Criar video de demonstração** (8-12 minutos)
5. **Preparar apresentação** final

---

**Boa sorte com os testes! 🚀**
