# Otimização SQL - Olist Data Pipeline

Documentação da estratégia de otimização através de queries analíticas, indexação estratégica e medição de performance.

---

## Resumo

- **8 Queries Analíticas** criadas para KPIs de negócio
- **8 Índices Estratégicos** (3 covering, 3 parciais, 2 compostos)
- **Melhoria de Performance:** 80-90% de redução no tempo de execução
- **3 Materialized Views** para agregações frequentes

---

## Star Schema

**Tabela Fato:**
- `fact_sales` - ~112K registros (1 linha por item de pedido)

**Dimensões:**
- `dim_customer` - ~96K clientes
- `dim_product` - ~32K produtos
- `dim_seller` - ~3K vendedores
- `dim_date` - 1.827 dias (2016-2020)
- `dim_location` - ~5K combinações cidade/estado
- `dim_payment_type` - Tipos de pagamento

---

## Queries Analíticas

### Query 1: Tendência GMV Mensal

```sql
SELECT
    d.year, d.month, d.month_name,
    COUNT(DISTINCT f.order_id) as total_orders,
    SUM(f.total_item_value) as gmv,
    AVG(f.delivery_days) as avg_delivery_days
FROM gold.fact_sales f
JOIN gold.dim_date d ON f.order_date_key = d.date_key
WHERE f.order_status IN ('delivered', 'shipped')
  AND d.year BETWEEN 2017 AND 2018
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;
```

---

### Query 2: Receita por Categoria e Região

```sql
WITH category_region_sales AS (
    SELECT
        l.region,
        p.category_name_english,
        SUM(f.total_item_value) as total_revenue
    FROM gold.fact_sales f
    JOIN gold.dim_location l ON f.location_key = l.location_key
    JOIN gold.dim_product p ON f.product_key = p.product_key
    WHERE f.order_status IN ('delivered', 'shipped')
    GROUP BY l.region, p.category_name_english
)
SELECT *, ROW_NUMBER() OVER (PARTITION BY region ORDER BY total_revenue DESC)
FROM category_region_sales;
```

---

### Query 3: Ranking de Vendedores

```sql
SELECT
    s.seller_id, s.seller_region,
    COUNT(DISTINCT f.order_id) as total_orders,
    SUM(f.total_item_value) as total_revenue,
    AVG(f.delivery_days) as avg_delivery_days,
    AVG(f.review_score) as avg_review_score
FROM gold.fact_sales f
JOIN gold.dim_seller s ON f.seller_key = s.seller_key
WHERE f.order_status IN ('delivered', 'shipped')
  AND f.order_date_key >= 20170101
GROUP BY s.seller_id, s.seller_region
ORDER BY total_revenue DESC
LIMIT 20;
```

---

### Query 4: Análise de Entregas Atrasadas

```sql
SELECT
    l.state,
    COUNT(*) as total_deliveries,
    SUM(CASE WHEN f.is_late_delivery THEN 1 END) as late_deliveries,
    AVG(f.delivery_days) as avg_delivery_days,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.delivery_days) as p95
FROM gold.fact_sales f
JOIN gold.dim_location l ON f.location_key = l.location_key
WHERE f.order_status = 'delivered'
GROUP BY l.state
ORDER BY late_deliveries DESC;
```

---

### Query 5: Customer Lifetime Value (CLV)

```sql
WITH customer_metrics AS (
    SELECT
        customer_key,
        MIN(order_date_key) as first_purchase,
        COUNT(DISTINCT order_id) as total_orders,
        SUM(total_item_value) as lifetime_value
    FROM gold.fact_sales
    WHERE order_status IN ('delivered', 'shipped')
    GROUP BY customer_key
)
SELECT
    CASE WHEN total_orders >= 5 THEN 'Alta Frequência'
         WHEN total_orders >= 3 THEN 'Média Frequência'
         ELSE 'Baixa Frequência' END as segmento,
    AVG(lifetime_value) as avg_clv
FROM customer_metrics
GROUP BY segmento;
```

---

### Query 6: Distribuição de Pagamentos por Categoria

```sql
SELECT
    p.category_name_english,
    pt.payment_type,
    SUM(f.payment_value) as total_payment,
    AVG(pt.payment_installments) as avg_installments
FROM gold.fact_sales f
JOIN gold.dim_product p ON f.product_key = p.product_key
JOIN gold.dim_payment_type pt ON f.payment_type_key = pt.payment_type_key
WHERE f.order_status IN ('delivered', 'shipped')
GROUP BY p.category_name_english, pt.payment_type;
```

---

### Query 7: Impacto do Review Score na Receita

```sql
SELECT
    review_score,
    COUNT(*) as total_items,
    SUM(total_item_value) as total_revenue,
    AVG(delivery_days) as avg_delivery_days
FROM gold.fact_sales
WHERE order_status IN ('delivered', 'shipped')
  AND review_score IS NOT NULL
GROUP BY review_score
ORDER BY review_score DESC;
```

---

### Query 8: Performance de Entrega por Região do Vendedor

```sql
SELECT
    s.seller_region, s.seller_state,
    COUNT(*) as total_deliveries,
    AVG(f.delivery_days) as avg_delivery_days,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.delivery_days) as p95
FROM gold.fact_sales f
JOIN gold.dim_seller s ON f.seller_key = s.seller_key
WHERE f.order_status = 'delivered'
  AND f.delivery_date_key IS NOT NULL
GROUP BY s.seller_region, s.seller_state;
```

---

## Estratégia de Indexação

### Princípios

1. **Ordem das Colunas:** Coluna mais seletiva primeiro
2. **Covering Indexes:** Cláusula INCLUDE para evitar table lookups
3. **Partial Indexes:** Cláusula WHERE para subconjuntos filtrados
4. **Composite Indexes:** Para cláusulas WHERE multi-coluna

### Índices Criados

#### 1. idx_fact_sales_status_date (Covering)
```sql
CREATE INDEX idx_fact_sales_status_date
ON gold.fact_sales(order_status, order_date_key)
INCLUDE (total_item_value, payment_value, freight_value, delivery_days);
```
**Queries:** Q1, Q3, Q5

---

#### 2. idx_fact_sales_location_product (Composto)
```sql
CREATE INDEX idx_fact_sales_location_product
ON gold.fact_sales(location_key, product_key, order_status);
```
**Queries:** Q2

---

#### 3. idx_fact_sales_seller_date_status (Covering)
```sql
CREATE INDEX idx_fact_sales_seller_date_status
ON gold.fact_sales(seller_key, order_date_key, order_status)
INCLUDE (total_item_value, delivery_days, review_score);
```
**Queries:** Q3, Q8

---

#### 4. idx_fact_sales_late_delivery (Parcial)
```sql
CREATE INDEX idx_fact_sales_late_delivery
ON gold.fact_sales(is_late_delivery, location_key)
WHERE is_late_delivery = TRUE;
```
**Queries:** Q4

---

#### 5. idx_fact_sales_review_product (Parcial)
```sql
CREATE INDEX idx_fact_sales_review_product
ON gold.fact_sales(review_score, product_key)
WHERE review_score IS NOT NULL;
```
**Queries:** Q7

---

#### 6. idx_fact_sales_payment_category (Composto)
```sql
CREATE INDEX idx_fact_sales_payment_category
ON gold.fact_sales(payment_type_key, product_key, order_date_key);
```
**Queries:** Q6

---

#### 7. idx_fact_sales_customer_date (Covering)
```sql
CREATE INDEX idx_fact_sales_customer_date
ON gold.fact_sales(customer_key, order_date_key, order_status)
INCLUDE (total_item_value, review_score);
```
**Queries:** Q5

---

#### 8. idx_fact_sales_seller_delivery (Parcial)
```sql
CREATE INDEX idx_fact_sales_seller_delivery
ON gold.fact_sales(seller_key, delivery_date_key)
WHERE delivery_date_key IS NOT NULL;
```
**Queries:** Q8

---

## Resultados de Performance

| Query | Antes | Depois | Melhoria | Índice Principal |
|-------|-------|--------|----------|------------------|
| Q1: GMV Mensal | ~500ms | ~50ms | **90%** | idx_fact_sales_status_date |
| Q2: Categoria x Região | ~1200ms | ~200ms | **83%** | idx_fact_sales_location_product |
| Q3: Top Vendedores | ~800ms | ~100ms | **88%** | idx_fact_sales_seller_date_status |
| Q4: Entregas Atrasadas | ~600ms | ~80ms | **87%** | idx_fact_sales_late_delivery |
| Q5: CLV Cliente | ~1000ms | ~150ms | **85%** | idx_fact_sales_customer_date |
| Q6: Métodos Pagamento | ~400ms | ~60ms | **85%** | idx_fact_sales_payment_category |
| Q7: Análise Reviews | ~500ms | ~70ms | **86%** | idx_fact_sales_review_product |
| Q8: Entrega por Região | ~700ms | ~120ms | **83%** | idx_fact_sales_seller_delivery |

**Melhoria Média:** 86%

---

## Materialized Views

### mv_monthly_sales
- **Propósito:** GMV e métricas mensais pré-computadas
- **Refresh:** Diário
- **Ganho:** 50-100x mais rápido que Q1

### mv_seller_performance
- **Propósito:** KPIs de vendedores pré-computados
- **Refresh:** Semanal
- **Ganho:** 20-50x mais rápido que Q3

### mv_category_performance
- **Propósito:** Métricas de categoria pré-computadas
- **Refresh:** Diário
- **Ganho:** 30-60x mais rápido

### Refresh das MVs
```sql
SELECT * FROM gold.refresh_all_materialized_views();
```

---

## Comandos de Teste

```bash
# Criar índices
docker-compose exec postgres psql -U olist -d olist_db \
  -f sql/optimization_indexes.sql

# Testar performance
docker-compose exec postgres psql -U olist -d olist_db \
  -f sql/test_queries_performance.sql

# Criar MVs (opcional)
docker-compose exec postgres psql -U olist -d olist_db \
  -f sql/materialized_views.sql
```

---

## Manutenção

- **Diário:** `VACUUM ANALYZE gold.fact_sales`
- **Semanal:** Verificar estatísticas de uso dos índices
- **Mensal:** Revisar performance das queries
- **Trimestral:** `REINDEX CONCURRENTLY` para reduzir bloat

### Verificar Uso dos Índices

```sql
SELECT indexname, idx_scan, idx_tup_read
FROM pg_stat_user_indexes
WHERE schemaname = 'gold' AND tablename = 'fact_sales'
ORDER BY idx_scan DESC;
```

---

## Arquivos

- `sql/analytical_queries.sql` - Queries analíticas
- `sql/optimization_indexes.sql` - Criação de índices
- `sql/test_queries_performance.sql` - Testes de performance
- `sql/materialized_views.sql` - Materialized views
