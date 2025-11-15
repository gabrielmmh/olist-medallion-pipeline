# 📋 Requisitos do Cliente - Olist Analytics Platform

## 🏢 Contexto de Negócio

**Cliente:** Olist - Plataforma de E-Commerce B2B2C

**Desafio:** A Olist conecta milhares de pequenos lojistas a grandes marketplaces brasileiros (Mercado Livre, Amazon, etc.). Com o crescimento exponencial da plataforma, o time de Analytics enfrenta dificuldades para:
- Processar e analisar grandes volumes de dados de vendas
- Gerar insights em tempo hábil para decisões estratégicas
- Monitorar KPIs de negócio em tempo real
- Fornecer dados estruturados para cientistas de dados

**Solução Proposta:** Desenvolver um pipeline de dados automatizado que coleta, transforma e disponibiliza dados de vendas em formato analítico para múltiplos consumidores.

---

## 🎯 Objetivos do Projeto

### Objetivo Primário
Criar um **Data Warehouse dimensional** que consolide dados de vendas, clientes, produtos e vendedores para análises de negócio e tomada de decisão.

### Objetivos Específicos
1. Automatizar a ingestão diária de dados transacionais
2. Garantir qualidade e consistência dos dados
3. Modelar dados em formato analítico (Star Schema)
4. Disponibilizar dados para dashboards e análises
5. Monitorar saúde e performance do pipeline
6. Documentar processos e garantir reprodutibilidade

---

## 👥 Stakeholders e Necessidades

### 1. **C-Level (CEO, CFO, COO)**

**Persona:** Executivos que precisam de visão estratégica do negócio

**Necessidades:**
- Dashboard executivo com KPIs principais
- Visão consolidada de GMV e crescimento mensal
- Análise de satisfação do cliente (NPS)
- Distribuição geográfica de vendas
- Performance por categoria de produto

**Métricas Críticas:**
- GMV (Gross Merchandise Value) total e por mês
- Crescimento % MoM (Month over Month)
- NPS (Net Promoter Score)
- Taxa de entrega no prazo
- Número de vendedores ativos

**Frequência de Atualização:** Diária (visualização semanal/mensal)

**Formato de Consumo:** Dashboard BI (Grafana/Metabase)

---

### 2. **Time de Vendas e Marketplace**

**Persona:** Gerentes de vendas que precisam otimizar mix de produtos e vendedores

**Necessidades:**
- Identificar top vendedores por receita
- Analisar produtos/categorias com maior potencial
- Monitorar churn de vendedores
- Análise de mix de produtos por região
- Comparar performance entre marketplaces

**Métricas Críticas:**
- Top 10 vendedores por receita
- Categorias com maior crescimento
- Ticket médio por vendedor
- Taxa de retenção de vendedores
- Produtos mais vendidos por estado

**Frequência de Atualização:** Diária

**Formato de Consumo:** Dashboard + Queries SQL ad-hoc

---

### 3. **Time de Logística e Operações**

**Persona:** Analistas de logística que precisam otimizar entregas

**Necessidades:**
- Monitorar tempo médio de entrega por região
- Identificar gargalos logísticos
- Analisar impacto de frete nas vendas
- Reduzir taxa de atraso nas entregas
- Otimizar rotas e custos de frete

**Métricas Críticas:**
- Tempo médio de entrega (por estado/vendedor)
- Taxa de atraso (% pedidos entregues após prazo)
- On-Time Delivery Rate
- Valor médio de frete por categoria
- Distância média vendedor-cliente

**Frequência de Atualização:** Diária

**Formato de Consumo:** Dashboard + CSV para análises externas

---

### 4. **Time de Customer Experience**

**Persona:** Analistas de CX que precisam melhorar satisfação do cliente

**Necessidades:**
- Monitorar notas de avaliação em tempo real
- Identificar produtos/vendedores com baixa satisfação
- Analisar principais reclamações (NLP em reviews)
- Correlacionar satisfação com tempo de entrega
- Acompanhar evolução do NPS

**Métricas Críticas:**
- Nota média de avaliação (geral e por categoria)
- % de avaliações 1-2 estrelas (detratores)
- % de avaliações 4-5 estrelas (promotores)
- Taxa de avaliação (% pedidos avaliados)
- Principais temas de reclamações

**Frequência de Atualização:** Diária

**Formato de Consumo:** Dashboard + exportação de reviews para análise NLP

---

### 5. **Time de Data Science**

**Persona:** Cientistas de dados que precisam treinar modelos preditivos

**Necessidades:**
- Dados históricos limpos e estruturados
- Acesso a features engenheiradas (tempo de entrega, etc.)
- Dados de reviews para análise de sentimento
- Histórico de vendas para previsão de demanda
- Dados de fraude em pagamentos

**Use Cases:**
- Modelo de recomendação de produtos
- Previsão de demanda por categoria
- Detecção de fraude em pagamentos
- Análise de sentimento de reviews (NLP)
- Previsão de churn de vendedores

**Frequência de Atualização:** Diária (acesso a dados históricos)

**Formato de Consumo:** Queries SQL + CSV + API REST

---

## 📊 Dashboards e Visualizações Requeridas

### Dashboard 1: **Executivo (C-Level)**

**Visão:** Estratégica e consolidada

**Painéis:**
1. **KPIs Principais (Cards):**
   - GMV Total (mês atual)
   - Crescimento MoM %
   - NPS
   - Taxa de entrega no prazo
   - Vendedores ativos

2. **Gráfico de Linha:** Evolução de GMV mensal (últimos 12 meses)

3. **Gráfico de Pizza:** Distribuição de vendas por categoria

4. **Mapa de Calor:** Vendas por estado

5. **Gráfico de Barras:** Top 5 categorias por receita

**Atualização:** Diária (agregação mensal)

---

### Dashboard 2: **Vendas e Performance**

**Visão:** Tática e operacional

**Painéis:**
1. **Tabela:** Top 20 vendedores (receita, ticket médio, nota média)

2. **Gráfico de Barras:** Receita por categoria (comparação mensal)

3. **Gráfico de Dispersão:** Ticket médio vs Volume de vendas por vendedor

4. **Tabela:** Top 10 produtos mais vendidos

5. **Gráfico de Funil:** Conversão de pedidos (criados → aprovados → entregues)

**Atualização:** Diária

---

### Dashboard 3: **Logística e Operações**

**Visão:** Operacional e tática

**Painéis:**
1. **KPIs de Entrega (Cards):**
   - Tempo médio de entrega (dias)
   - Taxa de atraso %
   - Frete médio (R$)

2. **Gráfico de Barras:** Tempo de entrega por estado

3. **Heatmap:** Taxa de atraso por região

4. **Gráfico de Linha:** Evolução do tempo de entrega (últimos 6 meses)

5. **Tabela:** Vendedores com maior taxa de atraso

**Atualização:** Diária

---

### Dashboard 4: **Customer Experience**

**Visão:** Foco em satisfação do cliente

**Painéis:**
1. **KPIs de Satisfação (Cards):**
   - Nota média geral
   - NPS
   - % Promotores (4-5 estrelas)
   - % Detratores (1-2 estrelas)

2. **Gráfico de Colunas:** Distribuição de notas (1-5 estrelas)

3. **Gráfico de Linha:** Evolução da nota média mensal

4. **Tabela:** Categorias com menor nota média

5. **WordCloud:** Palavras mais frequentes em reviews negativos

**Atualização:** Diária

---

## 🔧 Requisitos Técnicos

### Requisitos Funcionais

| ID | Requisito | Descrição | Prioridade |
|----|-----------|-----------|------------|
| RF01 | Ingestão automatizada | Pipeline deve coletar dados diariamente às 6h | Alta |
| RF02 | Transformação de dados | Limpeza, padronização e enriquecimento automáticos | Alta |
| RF03 | Modelo dimensional | Criar Star Schema com dimensões e fatos | Alta |
| RF04 | Disponibilização via BI | Dados acessíveis via Grafana/Metabase | Alta |
| RF05 | Exportação CSV | Permitir download de datasets analíticos | Média |
| RF06 | API REST | Expor endpoints para consultas programáticas | Baixa |
| RF07 | Qualidade de dados | Validação de schema e dados inconsistentes | Alta |
| RF08 | Logging estruturado | Logs em JSON de todas as operações | Alta |
| RF09 | Monitoramento | Métricas de pipeline (Prometheus) | Alta |
| RF10 | Alertas | Notificações de falhas críticas | Média |

### Requisitos Não-Funcionais

| ID | Requisito | Métrica | Valor Esperado |
|----|-----------|---------|----------------|
| RNF01 | Performance de queries | Latência | < 5 segundos para 95% das queries |
| RNF02 | Disponibilidade | Uptime | > 99% |
| RNF03 | Escalabilidade | Volume de dados | Suportar até 1M pedidos/mês |
| RNF04 | Confiabilidade | Taxa de falha | < 1% de falhas no pipeline |
| RNF05 | Recuperação | RTO (Recovery Time) | < 1 hora |
| RNF06 | Retenção de dados | Histórico | Mínimo 2 anos |
| RNF07 | Reprodutibilidade | Documentação | 100% dos processos documentados |
| RNF08 | Segurança | Acesso | Autenticação e controle de acesso |

---

## 📈 Métricas e KPIs Requeridos

### KPIs de Vendas
- **GMV (Gross Merchandise Value):** Soma de `price + freight_value` de todos os pedidos entregues
- **Ticket Médio:** GMV / Número de pedidos
- **Itens por Pedido:** Média de produtos por pedido
- **AOV (Average Order Value):** Valor médio do pedido
- **Crescimento MoM:** (GMV_mês_atual - GMV_mês_anterior) / GMV_mês_anterior

### KPIs de Logística
- **Tempo Médio de Entrega:** Média de `delivered_date - purchase_date` em dias
- **Taxa de Atraso:** % de pedidos com `delivered_date > estimated_delivery_date`
- **On-Time Delivery Rate:** % de pedidos entregues no prazo
- **Lead Time:** Média de `delivered_carrier_date - approved_at`
- **Frete Médio:** Média de `freight_value`

### KPIs de Satisfação
- **NPS (Net Promoter Score):** % Promotores (4-5) - % Detratores (1-2)
- **Nota Média:** Média de `review_score`
- **Taxa de Avaliação:** % de pedidos com review
- **CSAT:** % de notas 4-5 estrelas
- **Taxa de Detratores:** % de notas 1-2 estrelas

### KPIs de Pagamento
- **Taxa de Aprovação:** % de pedidos com status 'approved'
- **Parcelamento Médio:** Média de `payment_installments`
- **Split de Formas de Pagamento:** % de cada `payment_type`
- **Valor Médio de Boleto:** Média de pagamentos tipo 'boleto'

### KPIs de Vendedores
- **Vendedores Ativos:** Count distinct de `seller_id` com vendas no mês
- **GMV por Vendedor:** Soma de vendas por `seller_id`
- **Ticket Médio por Vendedor:** GMV / Pedidos por vendedor
- **Nota Média por Vendedor:** Média de reviews por vendedor

---

## 🚀 Entregáveis Esperados

### 1. **Infraestrutura**
- [ ] Ambiente Docker Compose com todos os serviços
- [ ] Banco de dados PostgreSQL configurado
- [ ] Orquestrador Prefect/Airflow rodando
- [ ] Prometheus + Grafana para observabilidade

### 2. **Pipeline de Dados**
- [ ] Script de ingestão Bronze (dados raw)
- [ ] Script de transformação Silver (dados limpos)
- [ ] Script de modelagem Gold (Star Schema)
- [ ] Pipeline orquestrado executando diariamente

### 3. **Modelo de Dados**
- [ ] Star Schema documentado (diagrama ER)
- [ ] Dimensões: customer, product, seller, date, location, payment_type
- [ ] Fato: fact_sales (granularidade: item de pedido)
- [ ] Índices otimizados em chaves e filtros

### 4. **Disponibilização**
- [ ] Dashboard Grafana/Metabase com 4 painéis
- [ ] Views SQL para queries comuns
- [ ] Exportação CSV automatizada
- [ ] (Opcional) API REST para consultas

### 5. **Observabilidade**
- [ ] Logging estruturado em JSON
- [ ] Métricas no Prometheus (registros processados, tempo de execução, erros)
- [ ] Dashboard de monitoramento do pipeline
- [ ] Alertas de falhas críticas

### 6. **Documentação**
- [ ] README.md com instruções de execução
- [ ] Dicionário de dados completo
- [ ] Diagrama de arquitetura
- [ ] Vídeo demonstrativo (5-10 min)

---

## ⏱️ SLA (Service Level Agreement)

### Disponibilidade
- **Uptime do pipeline:** 99% (tolerância: 7h downtime/mês)
- **Uptime do banco de dados:** 99.5%

### Performance
- **Queries analíticas simples:** < 2 segundos
- **Queries analíticas complexas (joins):** < 5 segundos
- **Dashboards:** Carregamento < 10 segundos

### Atualização de Dados
- **Frequência:** Diária (1x por dia)
- **Horário:** 06:00 AM (antes do início do expediente)
- **Janela de processamento:** Máximo 1 hora

### Qualidade de Dados
- **Completude:** > 95% dos campos obrigatórios preenchidos
- **Acurácia:** 0% de erros de schema
- **Consistência:** 100% de integridade referencial

---

## 🔐 Requisitos de Segurança

1. **Acesso ao Banco de Dados:**
   - Credenciais via variáveis de ambiente (não hardcoded)
   - Acesso read-only para usuários de BI
   - Acesso write apenas para pipeline

2. **Dados Sensíveis:**
   - Anonimizar IDs de clientes em exports
   - Não expor dados de pagamento (apenas agregados)
   - LGPD compliance: logs sem PII

3. **Logs:**
   - Não logar informações sensíveis (emails, CPF, etc.)
   - Retenção de logs: 90 dias

---

## ✅ Critérios de Aceitação

O projeto será considerado bem-sucedido quando:

1. **Pipeline funcional:**
   - Executa diariamente sem erros
   - Processa 100% dos dados disponíveis
   - Tempo de execução < 1 hora

2. **Dados disponíveis:**
   - Star Schema populado com dados corretos
   - Dashboards acessíveis e funcionais
   - Queries retornam resultados em < 5s

3. **Observabilidade:**
   - Logs estruturados disponíveis
   - Métricas visíveis no Prometheus
   - Alertas de falha funcionando

4. **Documentação:**
   - README permite reproduzir o projeto
   - Vídeo demonstra execução completa
   - Dicionário de dados completo

5. **Qualidade:**
   - Testes automatizados passando
   - Validações de dados implementadas
   - Código organizado e versionado

---

## 📅 Marcos do Projeto

| Marco | Descrição | Entregável | Responsável |
|-------|-----------|------------|-------------|
| M1 | Dataset explorado | Análise exploratória + dicionário de dados | Colaborador A |
| M2 | Ambiente configurado | Docker Compose funcional | Colaborador A |
| M3 | Ingestão Bronze | Dados raw no PostgreSQL | Colaborador A |
| M4 | Transformação Silver | Dados limpos e validados | Colaborador A |
| M5 | Modelagem Gold | Star Schema criado e populado | Colaborador A |
| M6 | Pipeline orquestrado | Prefect/Airflow executando end-to-end | Colaborador A |
| M7 | Observabilidade | Logging + Prometheus + Grafana | Colaborador B |
| M8 | Disponibilização | Dashboards e exports funcionando | Colaborador B |
| M9 | Testes e validação | Suite de testes completa | Colaborador B |
| M10 | Documentação final | README + vídeo + docs técnicas | Colaborador B |

---

**Data de criação:** 2025-11-14
**Versão:** 1.0
**Status:** Aprovado
