# Dicionário de Dados - Olist Brazilian E-Commerce

Estrutura e conteúdo do dataset utilizado no projeto.

---

## Visão Geral

**Fonte:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

**Licença:** CC-BY-NC-SA-4.0

**Período:** Setembro/2016 a Agosto/2018

**Volumetria:**
- ~100.000 pedidos
- ~113.000 itens de pedido
- ~99.000 clientes
- ~32.000 produtos
- ~3.000 vendedores

---

## Arquivos CSV

### 1. olist_orders_dataset.csv (Tabela Central)

| Coluna | Tipo | Descrição |
|--------|------|-----------|
| `order_id` | String (UUID) | Identificador único do pedido (PK) |
| `customer_id` | String (UUID) | Identificador do cliente (FK) |
| `order_status` | String | Status: delivered, shipped, canceled, etc. |
| `order_purchase_timestamp` | DateTime | Data/hora da compra |
| `order_approved_at` | DateTime | Data/hora de aprovação do pagamento |
| `order_delivered_carrier_date` | DateTime | Data de entrega à transportadora |
| `order_delivered_customer_date` | DateTime | Data de entrega ao cliente |
| `order_estimated_delivery_date` | DateTime | Data estimada de entrega |

---

### 2. olist_order_items_dataset.csv

| Coluna | Tipo | Descrição |
|--------|------|-----------|
| `order_id` | String (UUID) | Identificador do pedido (FK) |
| `order_item_id` | Integer | Número sequencial do item |
| `product_id` | String (UUID) | Identificador do produto (FK) |
| `seller_id` | String (UUID) | Identificador do vendedor (FK) |
| `shipping_limit_date` | DateTime | Data limite para envio |
| `price` | Float | Preço do item (R$) |
| `freight_value` | Float | Valor do frete (R$) |

**PK Composta:** `order_id` + `order_item_id`

---

### 3. olist_customers_dataset.csv

| Coluna | Tipo | Descrição |
|--------|------|-----------|
| `customer_id` | String (UUID) | Identificador único do cliente (PK) |
| `customer_unique_id` | String (UUID) | Identificador real (para clientes recorrentes) |
| `customer_zip_code_prefix` | String | CEP (5 dígitos) |
| `customer_city` | String | Cidade |
| `customer_state` | String | Estado (UF) |

---

### 4. olist_products_dataset.csv

| Coluna | Tipo | Descrição |
|--------|------|-----------|
| `product_id` | String (UUID) | Identificador único do produto (PK) |
| `product_category_name` | String | Categoria (português) |
| `product_name_lenght` | Integer | Tamanho do nome |
| `product_description_lenght` | Integer | Tamanho da descrição |
| `product_photos_qty` | Integer | Quantidade de fotos |
| `product_weight_g` | Integer | Peso (gramas) |
| `product_length_cm` | Integer | Comprimento (cm) |
| `product_height_cm` | Integer | Altura (cm) |
| `product_width_cm` | Integer | Largura (cm) |

---

### 5. olist_sellers_dataset.csv

| Coluna | Tipo | Descrição |
|--------|------|-----------|
| `seller_id` | String (UUID) | Identificador único do vendedor (PK) |
| `seller_zip_code_prefix` | String | CEP (5 dígitos) |
| `seller_city` | String | Cidade |
| `seller_state` | String | Estado (UF) |

---

### 6. olist_order_payments_dataset.csv

| Coluna | Tipo | Descrição |
|--------|------|-----------|
| `order_id` | String (UUID) | Identificador do pedido (FK) |
| `payment_sequential` | Integer | Número sequencial do pagamento |
| `payment_type` | String | Forma: credit_card, boleto, voucher, debit_card |
| `payment_installments` | Integer | Número de parcelas |
| `payment_value` | Float | Valor do pagamento (R$) |

**PK Composta:** `order_id` + `payment_sequential`

---

### 7. olist_order_reviews_dataset.csv

| Coluna | Tipo | Descrição |
|--------|------|-----------|
| `review_id` | String (UUID) | Identificador da avaliação (PK) |
| `order_id` | String (UUID) | Identificador do pedido (FK) |
| `review_score` | Integer | Nota de 1 a 5 estrelas |
| `review_comment_title` | String | Título do comentário |
| `review_comment_message` | String | Texto do comentário |
| `review_creation_date` | DateTime | Data de criação |
| `review_answer_timestamp` | DateTime | Data de resposta |

---

### 8. olist_geolocation_dataset.csv

| Coluna | Tipo | Descrição |
|--------|------|-----------|
| `geolocation_zip_code_prefix` | String | CEP (5 dígitos) (PK) |
| `geolocation_lat` | Float | Latitude |
| `geolocation_lng` | Float | Longitude |
| `geolocation_city` | String | Cidade |
| `geolocation_state` | String | Estado (UF) |

---

### 9. product_category_name_translation.csv

| Coluna | Tipo | Descrição |
|--------|------|-----------|
| `product_category_name` | String | Categoria em português (PK) |
| `product_category_name_english` | String | Categoria em inglês |

---

## Relacionamentos

```
orders (1) ──→ (N) order_items
orders (1) ──→ (N) order_payments
orders (1) ──→ (0..1) order_reviews
orders (N) ──→ (1) customers

order_items (N) ──→ (1) products
order_items (N) ──→ (1) sellers

products (N) ──→ (1) product_category_name_translation
```

---

## Schema do Pipeline

### Camada Bronze (Raw)

Tabelas com prefixo `raw_`:
- `bronze.raw_customers`
- `bronze.raw_sellers`
- `bronze.raw_products`
- `bronze.raw_orders`
- `bronze.raw_order_items`
- `bronze.raw_order_payments`
- `bronze.raw_order_reviews`

### Camada Silver (Limpa)

Tabelas limpas e transformadas:
- `silver.customers`
- `silver.sellers`
- `silver.products`
- `silver.orders`
- `silver.order_items`
- `silver.order_payments`
- `silver.order_reviews`

### Camada Gold (Dimensional)

**Dimensões:**
- `gold.dim_customer` - Clientes com localização
- `gold.dim_product` - Produtos com categoria traduzida
- `gold.dim_seller` - Vendedores com localização
- `gold.dim_date` - Calendário completo
- `gold.dim_location` - Agregação geográfica
- `gold.dim_payment_type` - Tipos de pagamento

**Fato:**
- `gold.fact_sales` - Vendas (granularidade: item de pedido)

---

## Métricas de Negócio

### KPIs de Vendas
- **GMV:** Valor bruto de mercadoria vendida
- **Ticket Médio:** Valor médio por pedido
- **Itens por Pedido:** Quantidade média de produtos

### KPIs de Logística
- **Tempo Médio de Entrega:** Dias entre compra e entrega
- **Taxa de Atraso:** % de pedidos atrasados
- **On-Time Delivery Rate:** % de entregas no prazo

### KPIs de Satisfação
- **Nota Média:** Média de review_score (~4,1)
- **CSAT:** % de notas 4-5 estrelas
- **Taxa de Avaliação:** % de pedidos avaliados

### Distribuição de Pagamentos
- Credit Card: ~74%
- Boleto: ~19%
- Voucher: ~5%
- Debit Card: ~1%
