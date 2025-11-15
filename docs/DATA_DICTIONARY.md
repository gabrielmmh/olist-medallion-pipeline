# 📊 Dicionário de Dados - Olist Brazilian E-Commerce

Este documento descreve a estrutura e conteúdo do dataset **Brazilian E-Commerce Public Dataset by Olist** utilizado no projeto.

---

## 📦 Visão Geral do Dataset

**Fonte:** Kaggle - [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

**Licença:** CC-BY-NC-SA-4.0

**Período:** Setembro de 2016 a Agosto de 2018

**Descrição:** Dataset real de vendas de e-commerce brasileiro da plataforma Olist, contendo informações de pedidos, clientes, produtos, vendedores, pagamentos e avaliações.

**Volumetria Estimada:**
- ~100.000 pedidos
- ~113.000 itens de pedido
- ~99.000 clientes
- ~32.000 produtos
- ~3.000 vendedores

---

## 🗂️ Estrutura dos Arquivos

O dataset é composto por **9 arquivos CSV** relacionados:

### 1. **olist_orders_dataset.csv** (Tabela Central)
Contém informações dos pedidos realizados na plataforma.

| Coluna | Tipo | Descrição | Nulos |
|--------|------|-----------|-------|
| `order_id` | String (UUID) | Identificador único do pedido (PK) | Não |
| `customer_id` | String (UUID) | Identificador do cliente (FK) | Não |
| `order_status` | String | Status do pedido (delivered, shipped, canceled, etc.) | Não |
| `order_purchase_timestamp` | DateTime | Data/hora da compra | Não |
| `order_approved_at` | DateTime | Data/hora de aprovação do pagamento | Sim (~2%) |
| `order_delivered_carrier_date` | DateTime | Data de entrega à transportadora | Sim (~2%) |
| `order_delivered_customer_date` | DateTime | Data de entrega ao cliente | Sim (~3%) |
| `order_estimated_delivery_date` | DateTime | Data estimada de entrega | Não |

**Chave Primária:** `order_id`

**Status possíveis:** delivered, shipped, canceled, unavailable, invoiced, processing, created, approved

**Observações:**
- Campos de data podem ser nulos para pedidos não entregues ou cancelados
- Timestamps estão em formato ISO 8601

---

### 2. **olist_order_items_dataset.csv**
Contém os itens (produtos) de cada pedido.

| Coluna | Tipo | Descrição | Nulos |
|--------|------|-----------|-------|
| `order_id` | String (UUID) | Identificador do pedido (FK) | Não |
| `order_item_id` | Integer | Número sequencial do item no pedido | Não |
| `product_id` | String (UUID) | Identificador do produto (FK) | Não |
| `seller_id` | String (UUID) | Identificador do vendedor (FK) | Não |
| `shipping_limit_date` | DateTime | Data limite para envio | Não |
| `price` | Float | Preço do item (R$) | Não |
| `freight_value` | Float | Valor do frete do item (R$) | Não |

**Chave Primária Composta:** `order_id` + `order_item_id`

**Observações:**
- Um pedido pode ter múltiplos itens (produtos)
- O valor total do pedido é a soma de `price + freight_value` de todos os itens
- Preços variam de R$ 0,85 a R$ 6.735,00

---

### 3. **olist_customers_dataset.csv**
Contém informações dos clientes.

| Coluna | Tipo | Descrição | Nulos |
|--------|------|-----------|-------|
| `customer_id` | String (UUID) | Identificador único do cliente (PK) | Não |
| `customer_unique_id` | String (UUID) | Identificador único real do cliente | Não |
| `customer_zip_code_prefix` | String | Prefixo do CEP (5 dígitos) | Não |
| `customer_city` | String | Cidade do cliente | Não |
| `customer_state` | String | Estado do cliente (sigla UF) | Não |

**Chave Primária:** `customer_id`

**Observações:**
- `customer_unique_id` permite identificar clientes que fizeram múltiplos pedidos
- Um mesmo cliente pode ter múltiplos `customer_id` (histórico de pedidos)
- Estados com mais clientes: SP, RJ, MG, RS, PR

---

### 4. **olist_products_dataset.csv**
Contém catálogo de produtos.

| Coluna | Tipo | Descrição | Nulos |
|--------|------|-----------|-------|
| `product_id` | String (UUID) | Identificador único do produto (PK) | Não |
| `product_category_name` | String | Nome da categoria (português) | Sim (~0,6%) |
| `product_name_lenght` | Integer | Tamanho do nome do produto (caracteres) | Sim (~0,6%) |
| `product_description_lenght` | Integer | Tamanho da descrição (caracteres) | Sim (~0,6%) |
| `product_photos_qty` | Integer | Quantidade de fotos do produto | Sim (~0,6%) |
| `product_weight_g` | Integer | Peso do produto (gramas) | Sim (~0,1%) |
| `product_length_cm` | Integer | Comprimento do produto (cm) | Sim (~0,1%) |
| `product_height_cm` | Integer | Altura do produto (cm) | Sim (~0,1%) |
| `product_width_cm` | Integer | Largura do produto (cm) | Sim (~0,1%) |

**Chave Primária:** `product_id`

**Observações:**
- Categorias mais comuns: cama_mesa_banho, beleza_saude, esporte_lazer, moveis_decoracao
- Valores nulos representam produtos sem informação completa
- Dimensões e peso são importantes para cálculo de frete

---

### 5. **olist_sellers_dataset.csv**
Contém informações dos vendedores/lojistas.

| Coluna | Tipo | Descrição | Nulos |
|--------|------|-----------|-------|
| `seller_id` | String (UUID) | Identificador único do vendedor (PK) | Não |
| `seller_zip_code_prefix` | String | Prefixo do CEP do vendedor (5 dígitos) | Não |
| `seller_city` | String | Cidade do vendedor | Não |
| `seller_state` | String | Estado do vendedor (sigla UF) | Não |

**Chave Primária:** `seller_id`

**Observações:**
- Estados com mais vendedores: SP, PR, MG, RJ, SC
- Localização do vendedor impacta tempo de entrega e frete

---

### 6. **olist_order_payments_dataset.csv**
Contém informações de pagamentos dos pedidos.

| Coluna | Tipo | Descrição | Nulos |
|--------|------|-----------|-------|
| `order_id` | String (UUID) | Identificador do pedido (FK) | Não |
| `payment_sequential` | Integer | Número sequencial do pagamento | Não |
| `payment_type` | String | Forma de pagamento | Não |
| `payment_installments` | Integer | Número de parcelas | Não |
| `payment_value` | Float | Valor do pagamento (R$) | Não |

**Chave Primária Composta:** `order_id` + `payment_sequential`

**Tipos de pagamento:**
- `credit_card` (cartão de crédito) - ~74%
- `boleto` (boleto bancário) - ~19%
- `voucher` (voucher/vale) - ~5%
- `debit_card` (cartão de débito) - ~1%

**Observações:**
- Um pedido pode ter múltiplos pagamentos (ex.: 2 cartões diferentes)
- Parcelamento varia de 1x a 24x
- Valor total do pedido é a soma de todos os pagamentos

---

### 7. **olist_order_reviews_dataset.csv**
Contém avaliações dos clientes sobre os pedidos.

| Coluna | Tipo | Descrição | Nulos |
|--------|------|-----------|-------|
| `review_id` | String (UUID) | Identificador único da avaliação (PK) | Não |
| `order_id` | String (UUID) | Identificador do pedido (FK) | Não |
| `review_score` | Integer | Nota de 1 a 5 estrelas | Não |
| `review_comment_title` | String | Título do comentário | Sim (~87%) |
| `review_comment_message` | String | Texto do comentário | Sim (~58%) |
| `review_creation_date` | DateTime | Data de criação da avaliação | Não |
| `review_answer_timestamp` | DateTime | Data de resposta à avaliação | Não |

**Chave Primária:** `review_id`

**Distribuição de notas:**
- 5 estrelas: ~57%
- 4 estrelas: ~19%
- 1 estrela: ~11%
- 3 estrelas: ~8%
- 2 estrelas: ~3%

**Observações:**
- Nem todos os pedidos têm avaliação (~99% dos pedidos avaliados)
- Nota média geral: ~4,1 estrelas
- Comentários são opcionais (muitos nulos)

---

### 8. **olist_geolocation_dataset.csv**
Contém coordenadas geográficas dos CEPs brasileiros.

| Coluna | Tipo | Descrição | Nulos |
|--------|------|-----------|-------|
| `geolocation_zip_code_prefix` | String | Prefixo do CEP (5 dígitos) (PK) | Não |
| `geolocation_lat` | Float | Latitude | Não |
| `geolocation_lng` | Float | Longitude | Não |
| `geolocation_city` | String | Cidade | Não |
| `geolocation_state` | String | Estado (sigla UF) | Não |

**Chave Primária:** `geolocation_zip_code_prefix`

**Observações:**
- Dataset muito grande (~1 milhão de registros)
- Alguns CEPs podem ter múltiplas entradas (diferentes coordenadas)
- Útil para análises geográficas e cálculo de distâncias

---

### 9. **product_category_name_translation.csv**
Contém tradução das categorias de produtos para inglês.

| Coluna | Tipo | Descrição | Nulos |
|--------|------|-----------|-------|
| `product_category_name` | String | Nome da categoria em português (PK) | Não |
| `product_category_name_english` | String | Nome da categoria em inglês | Não |

**Chave Primária:** `product_category_name`

**Observações:**
- 71 categorias únicas
- Facilita análises e visualizações em inglês
- Exemplos: "beleza_saude" → "health_beauty", "esporte_lazer" → "sports_leisure"

---

## 🔗 Relacionamentos entre Tabelas

```
orders (1) ──→ (N) order_items
orders (1) ──→ (N) order_payments
orders (1) ──→ (0..1) order_reviews
orders (N) ──→ (1) customers

order_items (N) ──→ (1) products
order_items (N) ──→ (1) sellers

products (N) ──→ (1) product_category_name_translation

customers (N) ──→ (1) geolocation (via zip_code_prefix)
sellers (N) ──→ (1) geolocation (via zip_code_prefix)
```

**Tabela Central:** `orders` (pedidos)

**Fluxo de dados:**
1. Cliente (`customers`) faz um pedido (`orders`)
2. Pedido contém itens (`order_items`) de produtos (`products`) vendidos por vendedores (`sellers`)
3. Pedido é pago (`order_payments`) de uma ou mais formas
4. Pedido é entregue e avaliado (`order_reviews`)

---

## 🎯 Casos de Uso Identificados

### 1. **Análise de Vendas**
- Receita total por período (dia, mês, ano)
- Produtos e categorias mais vendidos
- Ticket médio por pedido
- Análise de sazonalidade

### 2. **Análise Geográfica**
- Concentração de clientes por estado/cidade
- Concentração de vendedores por região
- Análise de distância vendedor-cliente
- Impacto da localização no frete

### 3. **Análise de Performance de Vendedores**
- Top vendedores por receita
- Volume de vendas por vendedor
- Nota média de avaliações por vendedor
- Tempo médio de entrega por vendedor

### 4. **Análise de Satisfação do Cliente**
- Distribuição de notas de avaliação
- Correlação entre nota e tempo de entrega
- Análise de sentimento dos comentários (NLP)
- Taxa de pedidos bem avaliados por categoria

### 5. **Análise de Logística**
- Tempo médio de entrega
- Taxa de atraso nas entregas
- Valor médio de frete por categoria/região
- Análise de cumprimento de prazo

### 6. **Análise de Pagamentos**
- Formas de pagamento mais utilizadas
- Valor médio de parcelamento
- Análise de abandono de carrinho
- Tendência de uso de cartão vs boleto

### 7. **Análise de Produtos**
- Categorias mais rentáveis
- Produtos com melhor avaliação
- Produtos com maior frete
- Análise de catálogo (gaps e oportunidades)

---

## 🔧 Transformações Necessárias

### Bronze → Silver (Limpeza)
1. **Normalização de Timestamps:** Converter para UTC, formato ISO 8601
2. **Tratamento de Nulos:**
   - Products: Preencher dimensões/peso com mediana ou remover
   - Orders: Validar datas nulas para pedidos cancelados
3. **Remoção de Duplicatas:** Verificar e remover duplicatas completas
4. **Padronização de CEPs:** Formato XXXXX-XXX
5. **Tradução de Categorias:** Juntar com translation table
6. **Cálculo de Métricas Derivadas:**
   - Tempo de entrega (delivered_date - purchase_date)
   - Valor total do pedido (soma de itens + frete)
   - Status de atraso (delivered_date > estimated_date)

### Silver → Gold (Modelagem Dimensional)
1. **Criar Dimensões:**
   - `dim_customer` (incluindo geolocalização)
   - `dim_product` (incluindo categoria traduzida)
   - `dim_seller` (incluindo geolocalização)
   - `dim_date` (calendário completo)
   - `dim_payment_type`
   - `dim_location` (agregação geográfica)

2. **Criar Tabela Fato:**
   - `fact_sales` (granularidade: item de pedido)
   - Incluir métricas: quantidade, valor, frete, nota, tempo de entrega
   - Foreign keys para todas as dimensões

3. **Criar Agregações:**
   - Vendas por dia/mês/ano
   - Vendas por categoria
   - Performance de vendedores
   - KPIs de satisfação

---

## 📈 Métricas de Negócio Importantes

### KPIs de Vendas
- **GMV (Gross Merchandise Value):** Valor bruto de mercadoria vendida
- **Ticket Médio:** Valor médio por pedido
- **Itens por Pedido:** Quantidade média de produtos por pedido
- **Taxa de Conversão:** % de pedidos finalizados vs criados

### KPIs de Logística
- **Tempo Médio de Entrega:** Dias entre compra e entrega
- **Taxa de Atraso:** % de pedidos entregues após data estimada
- **On-Time Delivery Rate:** % de entregas no prazo
- **Lead Time:** Tempo entre aprovação e envio

### KPIs de Satisfação
- **NPS (Net Promoter Score):** Baseado em notas 4-5 (promotores) vs 1-2 (detratores)
- **Nota Média:** Média de review_score
- **Taxa de Avaliação:** % de pedidos avaliados
- **CSAT (Customer Satisfaction):** % de notas 4-5

### KPIs de Pagamento
- **Taxa de Aprovação:** % de pagamentos aprovados
- **Parcelamento Médio:** Média de parcelas por pedido
- **Split por Forma de Pagamento:** % de cada tipo
- **AOV (Average Order Value):** Valor médio do pedido

---

## 📝 Necessidades do Cliente Fictício

### **Contexto de Negócio**
A Olist é uma plataforma de e-commerce que conecta pequenos lojistas a grandes marketplaces. O time de Analytics precisa de dados estruturados e acessíveis para:

1. **Dashboards Executivos (C-Level):**
   - Monitorar GMV mensal e crescimento
   - Acompanhar KPIs de satisfação do cliente
   - Visualizar distribuição geográfica de vendas
   - Comparar performance entre categorias

2. **Análises do Time de Vendas:**
   - Identificar top vendedores para programas de incentivo
   - Analisar produtos/categorias com maior potencial
   - Monitorar churn de vendedores
   - Análise de mix de produtos

3. **Análises do Time de Logística:**
   - Monitorar tempos de entrega por região
   - Identificar gargalos logísticos
   - Otimizar rotas e parcerias com transportadoras
   - Reduzir taxa de atraso

4. **Ciência de Dados:**
   - Modelos de recomendação de produtos
   - Previsão de demanda
   - Detecção de fraude em pagamentos
   - Análise de sentimento de reviews

### **Requisitos Técnicos**
- Dados atualizados **diariamente**
- Disponibilidade via **dashboard BI** (Grafana/Metabase)
- Acesso via **queries SQL** para análises ad-hoc
- **API REST** para integração com outros sistemas
- **Exportação CSV** para análises offline
- **Latência < 5s** para queries analíticas

---

## ✅ Status da Task 1

**Conclusão:** Dataset explorado, documentado e pronto para as próximas etapas do pipeline.

**Próximos passos:**
- Task 2: Configurar ambiente Docker
- Task 3: Implementar ingestão Bronze
- Task 4: Implementar transformação Silver
- Task 5: Criar modelo dimensional Gold
- Task 6: Orquestrar pipeline completo

---

**Data de criação:** 2025-11-14
**Autor:** Colaborador A
**Versão:** 1.0
