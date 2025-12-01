# Olist E-Commerce Data Pipeline

Pipeline de engenharia de dados implementando a **Arquitetura Medallion** (Bronze → Silver → Gold) para análise de dados de e-commerce brasileiro.

**Dataset:** [Brazilian E-Commerce by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) — 100k+ pedidos (~121 MB)

📺 **[Vídeo de Demonstração](https://www.youtube.com/watch?v=1vN0BAf2dYQ)**

---

## Arquitetura

```
┌─────────────┐      ┌─────────────┐      ┌─────────────┐
│   BRONZE    │ ───> │   SILVER    │ ───> │    GOLD     │
│  Raw Data   │      │   Limpos    │      │ Dimensional │
└─────────────┘      └─────────────┘      └─────────────┘
      ↓                     ↓                     ↓
  Ingestão            Transformação          Star Schema
  550K registros       550K registros        253K registros
```

**Camada Gold (Star Schema)**
- **Tabela Fato:** `fact_sales` (~112K registros)
- **Dimensões:** `dim_customer`, `dim_product`, `dim_seller`, `dim_date`, `dim_location`, `dim_payment_type`

---

## Stack Tecnológica

| Componente | Ferramenta |
|------------|------------|
| **Banco de Dados** | PostgreSQL 16 |
| **Orquestração** | Prefect 2.14 |
| **Mensageria** | RabbitMQ 3.13 |
| **Monitoramento** | Prometheus + Grafana |
| **Linguagem** | Python 3.11 |
| **Containers** | Docker Compose |

---

## Pré-requisitos

- Docker & Docker Compose
- Git
- Kaggle API (para download do dataset)
- Make (nativo no Linux/macOS, Git Bash no Windows)

### Configurar Kaggle API

1. Crie uma conta em [kaggle.com](https://www.kaggle.com)
2. Vá em **Settings → API → Create New API Token**
3. Coloque o `kaggle.json` em:
   - **Linux/macOS:** `~/.kaggle/kaggle.json`
   - **Windows:** `C:\Users\<username>\.kaggle\kaggle.json`

---

## Quick Start

```bash
# 1. Clonar repositório
git clone <repository-url>
cd 25-2-dataeng-project-rodonk

# 2. Baixar dataset
mkdir -p data/raw && cd data/raw
kaggle datasets download olistbr/brazilian-ecommerce
unzip brazilian-ecommerce.zip && rm brazilian-ecommerce.zip
cd ../..

# 3. Configurar ambiente
cp .env.example .env
make setup

# 4. Iniciar serviços
make up

# 5. Inicializar banco e executar pipeline
make fresh-start
make pipeline

# 6. Executar testes
make test
```

**Resultados Esperados**

| Camada | Registros | Tempo |
|--------|-----------|-------|
| Bronze | 549.874 | ~22s |
| Silver | 549.863 | ~232s |
| Gold | 253.385 | ~31s |
| **Total** | **~1.35M** | **~5 min** |

---

## Comandos

### Essenciais
```bash
make help           # Mostrar todos os comandos
make up             # Iniciar todos os serviços
make down           # Parar todos os serviços
make pipeline       # Executar pipeline completo (Bronze → Silver → Gold)
make test           # Executar todos os testes
```

### Banco de Dados
```bash
make db-shell       # Abrir shell do PostgreSQL
make db-reset       # Resetar banco (apaga todos os dados)
make create-tables  # Criar todas as tabelas (Bronze, Silver, Gold)
make create-indexes # Criar índices de otimização
make validate-data  # Validar contagens em cada camada
```

### Pipeline (Prefect Flows)
```bash
make bronze         # Executar apenas camada Bronze
make silver         # Executar apenas camada Silver
make gold           # Executar apenas camada Gold
make shell          # Abrir shell no container do pipeline
```

### Pipeline Híbrido (Prefect + RabbitMQ)
```bash
make init-rabbitmq    # Inicializar topologia RabbitMQ
make workers-up       # Subir workers (bronze x3, silver x2, gold x2)
make pipeline-rabbitmq # Executar pipeline híbrido
make workers-down     # Parar workers
```

> **Nota:** O pipeline utiliza Prefect 2.x para orquestração. Acompanhe as execuções em http://localhost:4200
>
> O pipeline híbrido usa RabbitMQ para paralelizar a ingestão Bronze via workers.

### Desenvolvimento
```bash
make lint           # Executar linter
make format         # Formatar código com Black
make clean          # Remover arquivos temporários
```

### Workflows
```bash
make fresh-start    # Reiniciar serviços + resetar DB + criar tabelas
make run-all        # Workflow completo: reset DB → pipeline → testes
```

---

## Acessar Serviços

| Serviço | URL | Credenciais |
|---------|-----|-------------|
| **Prefect UI** | http://localhost:4200 | — |
| **Grafana** | http://localhost:3000 | `admin` / `admin123` |
| **Prometheus** | http://localhost:9090 | — |
| **RabbitMQ** | http://localhost:15672 | `olist` / `olist123` |
| **PostgreSQL** | localhost:5432 | `olist` / `olist123` |

---

## Dashboards Grafana

O projeto inclui 4 dashboards para monitoramento:

1. **Platform Observability** - Métricas do pipeline (latência, erros, throughput)
2. **Executive Business Intelligence** - KPIs de negócio (GMV, pedidos, clientes)
3. **Data Quality & Observability** - Qualidade dos dados (rejeições, validações)
4. **Revenue & Growth Analytics** - Análise de receita e crescimento

### Acessar Dashboards
1. Abra http://localhost:3000
2. Login: `admin` / `admin123`
3. Navegue para **Dashboards → Browse → Olist E-Commerce**

---

## Estrutura do Projeto

```
.
├── src/
│   ├── ingestion/          # Camada Bronze
│   ├── transformation/     # Camada Silver
│   ├── modeling/           # Camada Gold
│   └── orchestration/      # Orquestração com Prefect
├── sql/                    # Definições de schema SQL
├── tests/                  # Testes unitários e de integração
├── docker/                 # Configs do Prometheus e Grafana
├── data/raw/               # CSVs brutos (dataset Kaggle)
├── docs/                   # Documentação adicional
├── docker-compose.yml      # Configuração dos serviços
├── Makefile                # Atalhos de comandos
└── README.md               # Este arquivo
```

---

## Executar Pipeline

> **Importante:** Sempre resete o banco antes de executar para evitar erros de chave duplicada.

```bash
# Recomendado
make fresh-start
make pipeline

# Alternativa manual
make db-reset
make create-tables
make pipeline
```

---

## Verificar Dados

```sql
-- Conectar ao banco
make db-shell

-- Verificar contagens por camada
SELECT 'bronze' AS camada, COUNT(*) FROM bronze.raw_orders
UNION ALL
SELECT 'silver', COUNT(*) FROM silver.orders
UNION ALL
SELECT 'gold', COUNT(*) FROM gold.fact_sales;
```

**Saída Esperada**
```
 camada |  count
--------+---------
 bronze |  99.441
 silver |  99.441
 gold   | 111.735
```

---

## Otimização SQL

O pipeline inclui **8 queries analíticas** com indexação estratégica para performance otimizada.

### Melhorias de Performance

| Query | Antes | Depois | Melhoria |
|-------|-------|--------|----------|
| GMV Mensal | ~500ms | ~50ms | **90%** |
| Categoria x Região | ~1200ms | ~200ms | **83%** |
| Top Vendedores | ~800ms | ~100ms | **88%** |
| Entregas Atrasadas | ~600ms | ~80ms | **87%** |
| CLV do Cliente | ~1000ms | ~150ms | **85%** |
| Métodos de Pagamento | ~400ms | ~60ms | **85%** |
| Análise de Reviews | ~500ms | ~70ms | **86%** |
| Performance de Entrega | ~700ms | ~120ms | **83%** |

**Média: 86% mais rápido**

### Índices Estratégicos

- **3 Covering Indexes** (cláusula INCLUDE para index-only scans)
- **3 Partial Indexes** (cláusula WHERE para subconjuntos filtrados)
- **2 Composite Indexes** (multi-coluna para queries complexas)

Ver documentação completa em [docs/OTIMIZACAO_SQL.md](docs/OTIMIZACAO_SQL.md).

---

## Troubleshooting

### Erro de chave duplicada
**Causa:** Pipeline executado sem resetar o banco

```bash
make db-reset
make create-tables
make pipeline
```

### Container não inicia
```bash
make logs
make down
docker-compose build --no-cache
make up
```

### Erro de conexão com banco
```bash
docker-compose ps postgres
docker-compose restart postgres
```

---

## Documentação

- [Guia de Testes](docs/GUIA_TESTES.md) — Procedimentos de validação e testes
- [Dicionário de Dados](docs/DICIONARIO_DADOS.md) — Schema do dataset
- [Otimização SQL](docs/OTIMIZACAO_SQL.md) — Queries e indexação

---

## Desenvolvimento

```bash
make test      # Executar testes com output detalhado
make format    # Formatar código com Black
make lint      # Verificar qualidade do código
make clean     # Remover arquivos temporários
```

---

## Métricas de Performance

| Métrica | Valor |
|---------|-------|
| Total de registros processados | ~1.35M |
| Tempo total de execução | ~5 min |
| Throughput | ~4.5K registros/s |
| Cobertura de testes | 100% |

---

## Licença

- **Dataset:** CC-BY-NC-SA-4.0 (Olist)
- **Projeto:** Educacional / Engenharia de Dados

---

**Última atualização:** 2025-11-30
