# 📊 Projeto Final de Engenharia de Dados
## Pipeline de Análise de Vendas E-commerce

---

## 🎯 Descrição do Projeto

**Nome:** Sistema de Analytics de Vendas E-commerce

**Propósito:**
Desenvolver um pipeline de dados completo para coletar, processar e disponibilizar dados de vendas de e-commerce para análise de performance comercial. O sistema automatiza a ingestão de dados transacionais, aplica transformações para criar métricas de negócio e disponibiliza os dados em formato analítico para dashboards e consumo por cientistas de dados.

**Fonte de dados sugerida:**
Dataset público de vendas (ex.: Brazilian E-Commerce Public Dataset do Kaggle, ou dados de API pública de vendas).

---

## 🔄 Resumo do Pipeline

O pipeline segue a arquitetura Medallion (Bronze → Silver → Gold) com as seguintes etapas:

1. **Ingestão (Bronze):** Coleta automatizada de dados brutos de vendas via arquivo CSV ou API, persistindo dados raw em formato original.
2. **Transformação (Silver):** Limpeza, padronização e enriquecimento dos dados (ex.: normalização de datas, cálculo de valores totais, junção de tabelas).
3. **Modelagem (Gold):** Criação de modelo dimensional (Star Schema) ou OBT para análises de vendas por produto, categoria, região e tempo.
4. **Disponibilização:** Exposição dos dados via tabelas analíticas prontas para consumo por dashboards (Grafana/Metabase) ou exportação CSV.
5. **Orquestração:** Automação do pipeline com Prefect ou Airflow, incluindo retries e tratamento de falhas.
6. **Observabilidade:** Logging estruturado, métricas com Prometheus e monitoramento centralizado.

### 🛠️ Stack Tecnológica Principal

- **Linguagem:** Python 3.11+
- **Orquestração:** Prefect ou Apache Airflow
- **Armazenamento:** PostgreSQL (dimensional) ou DuckDB (analítico)
- **Containerização:** Docker + Docker Compose
- **Observabilidade:** Prometheus + Grafana (métricas), Loki (logs)
- **Filas (opcional B):** RabbitMQ
- **CI/CD:** GitHub Actions (opcional)
- **Documentação:** Markdown + vídeo explicativo

---

## 📋 Lista Geral de Tasks

### **Task 1: Exploração e Preparação de Dados**
**Descrição:** Selecionar, explorar e validar o dataset de vendas que será utilizado no projeto.

**Subtarefas:**
- Pesquisar e escolher dataset público de vendas (Kaggle, UCI, Google Dataset Search)
- Fazer download e análise exploratória inicial (volumetria, qualidade, schema)
- Identificar campos relevantes (IDs de transação, produto, cliente, data, valor, região)
- Documentar estrutura dos dados raw e criar dicionário de dados inicial
- Definir necessidades do cliente fictício (ex.: dashboard de vendas, análise de sazonalidade)

**Tecnologias:** Python (pandas), Jupyter Notebook
**Critério de conclusão:** Dataset escolhido, documentado e armazenado em diretório `data/raw/` com README explicativo.

---

### **Task 2: Configuração do Ambiente de Desenvolvimento**
**Descrição:** Criar infraestrutura local com Docker para rodar todos os componentes do pipeline.

**Subtarefas:**
- Criar arquivo `docker-compose.yml` com serviços: banco de dados (PostgreSQL/DuckDB), orquestrador (Prefect/Airflow), Prometheus, Grafana
- Configurar volumes persistentes para dados e logs
- Criar `Dockerfile` para aplicação Python com dependências (requirements.txt)
- Configurar rede Docker para comunicação entre serviços
- Testar inicialização de todos os containers com `docker-compose up`

**Tecnologias:** Docker, Docker Compose, PostgreSQL/DuckDB
**Critério de conclusão:** Todos os containers sobem sem erros e são acessíveis via localhost.

---

### **Task 3: Implementação da Camada de Ingestão (Bronze)**
**Descrição:** Criar script automatizado de ingestão de dados raw para a camada Bronze.

**Subtarefas:**
- Criar módulo Python `ingestion.py` para ler dados do CSV ou API
- Implementar validação básica de schema dos dados raw (tipos, campos obrigatórios)
- Persistir dados brutos em tabela Bronze no banco (ex.: `bronze_sales_raw`)
- Adicionar timestamp de ingestão e metadados de origem
- Implementar logging estruturado (JSON) de eventos de ingestão (início, fim, erros)
- Criar testes unitários para funções de ingestão

**Tecnologias:** Python (pandas, sqlalchemy), PostgreSQL
**Critério de conclusão:** Script roda sem erros, dados aparecem na tabela Bronze e logs são gerados.

---

### **Task 4: Implementação da Camada de Transformação (Silver)**
**Descrição:** Criar pipeline de limpeza e enriquecimento de dados para a camada Silver.

**Subtarefas:**
- Criar módulo `transformation.py` para processar dados Bronze
- Implementar limpeza: remover duplicatas, tratar valores nulos, normalizar datas
- Aplicar transformações: calcular valor total de pedidos, categorizar produtos, extrair ano/mês/dia
- Validar qualidade dos dados transformados (ex.: valores negativos, outliers)
- Persistir dados limpos em tabela Silver (ex.: `silver_sales_clean`)
- Adicionar logging de métricas de qualidade (% de registros válidos, % de nulos tratados)

**Tecnologias:** Python (pandas, pydantic para validação)
**Critério de conclusão:** Dados Silver estão limpos, validados e persistidos com logs de qualidade.

---

### **Task 5: Modelagem Dimensional (Gold)**
**Descrição:** Criar modelo de dados dimensional (Star Schema) ou OBT para análises de vendas.

**Subtarefas:**
- Desenhar modelo dimensional: fato `fact_sales` + dimensões `dim_product`, `dim_customer`, `dim_date`, `dim_location`
- Criar scripts SQL (DDL) para criação das tabelas dimensionais
- Implementar script Python para popular dimensões a partir da camada Silver
- Criar tabela fato com foreign keys para dimensões
- Implementar SCD Type 1 simples (sem histórico) para dimensões
- Documentar modelo dimensional (diagrama ER ou descrição textual)
- Criar índices nas chaves primárias e foreign keys

**Tecnologias:** SQL (PostgreSQL), Python (sqlalchemy), ferramentas de modelagem (dbdiagram.io ou similar)
**Critério de conclusão:** Modelo dimensional criado, populado e documentado com dados da camada Silver.

---

### **Task 6: Criação de Pipeline Orquestrado**
**Descrição:** Automatizar execução do pipeline completo com orquestrador.

**Subtarefas:**
- Escolher orquestrador: Prefect ou Airflow
- Criar DAG/Flow que orquestra: ingestão → transformação → modelagem
- Implementar dependências entre tasks (Silver depende de Bronze, Gold depende de Silver)
- Configurar retries automáticos em caso de falha (máximo 3 tentativas)
- Adicionar notificações de sucesso/falha (log ou stdout)
- Agendar execução periódica (ex.: diária às 6h) ou manual via interface
- Testar execução completa do pipeline end-to-end

**Tecnologias:** Prefect ou Apache Airflow
**Critério de conclusão:** Pipeline executa automaticamente todas as etapas sem erros e com retries funcionando.

---

### **Task 7: Implementação de Logging Estruturado**
**Descrição:** Criar sistema de logging centralizado para rastreamento de eventos do pipeline.

**Subtarefas:**
- Configurar logging estruturado em JSON usando biblioteca Python `structlog` ou `logging`
- Adicionar logs em todos os módulos: nível INFO para eventos normais, WARNING para anomalias, ERROR para falhas
- Incluir contexto nos logs: timestamp, módulo, task_id, user, mensagem
- Persistir logs em arquivo rotativo (`logs/pipeline.log`) e stdout
- Integrar logs com Loki ou similar para centralização (opcional B)
- Criar exemplos de queries de log para debug

**Tecnologias:** Python (structlog, logging), Loki (opcional)
**Critério de conclusão:** Todos os eventos importantes são logados em formato JSON e acessíveis em arquivo/stdout.

---

### **Task 8: Implementação de Monitoramento com Prometheus**
**Descrição:** Criar métricas de observabilidade do pipeline com Prometheus e Grafana.

**Subtarefas:**
- Instrumentar código Python com biblioteca `prometheus_client`
- Criar métricas customizadas: contador de registros processados, tempo de execução de tasks, taxa de erro
- Expor endpoint `/metrics` para scraping do Prometheus (ex.: Flask simples ou decorator Prefect)
- Configurar Prometheus para coletar métricas do pipeline (arquivo `prometheus.yml`)
- Criar dashboard no Grafana com painéis: volume de dados, latência, taxa de sucesso/falha
- Documentar métricas criadas e como interpretá-las

**Tecnologias:** Prometheus, Grafana, Python (prometheus_client)
**Critério de conclusão:** Métricas são coletadas pelo Prometheus e visualizadas em dashboard Grafana funcional.

---

### **Task 9: Disponibilização de Dados para Consumo**
**Descrição:** Criar camada de acesso aos dados analíticos para dashboards e análises.

**Subtarefas:**
- Criar views SQL otimizadas sobre o modelo Gold para consultas comuns (ex.: vendas por mês, top produtos)
- Implementar endpoint de exportação CSV dos dados Gold (script Python)
- Configurar acesso read-only ao banco para ferramentas de BI (Metabase, Grafana, ou similar)
- Criar exemplos de queries SQL para análises típicas (vendas por região, crescimento mensal)
- Documentar como consumir os dados (conexão ao banco, queries prontas, CSV)
- (Opcional B) Criar API REST simples com FastAPI para expor dados analíticos

**Tecnologias:** SQL (PostgreSQL), Python (FastAPI - opcional)
**Critério de conclusão:** Dados Gold são acessíveis via views SQL, CSV exportável e documentação clara de consumo.

---

### **Task 10: Implementação de Testes e Validação**
**Descrição:** Criar suite de testes para garantir qualidade e confiabilidade do pipeline.

**Subtarefas:**
- Criar testes unitários para funções de ingestão, transformação e modelagem (pytest)
- Implementar testes de validação de schema dos dados (pydantic ou great_expectations)
- Criar testes de integração: executar pipeline completo em ambiente de teste
- Validar qualidade dos dados Gold (ex.: sem duplicatas, valores consistentes)
- Configurar CI/CD com GitHub Actions para rodar testes automaticamente em PRs
- Documentar cobertura de testes e como executá-los

**Tecnologias:** pytest, pydantic, GitHub Actions
**Critério de conclusão:** Testes cobrem funções críticas, passam sem erros e são executáveis via `pytest`.

---

### **Task 11: Documentação Completa do Projeto**
**Descrição:** Criar documentação técnica e vídeo explicativo do projeto.

**Subtarefas:**
- Criar README.md completo com: visão geral, arquitetura, stack tecnológica, instruções de execução
- Documentar pré-requisitos (Docker, Python, dependências)
- Criar guia passo-a-passo de como rodar o projeto (`make setup`, `docker-compose up`, executar pipeline)
- Documentar modelo de dados (diagrama ER, dicionário de tabelas/campos)
- Criar arquivo ARCHITECTURE.md explicando decisões técnicas e fluxo de dados
- Gravar vídeo de 5-10 minutos explicando: problema, dados, pipeline, demonstração de execução
- Adicionar diagramas (arquitetura, fluxo de dados) usando Mermaid ou imagens

**Tecnologias:** Markdown, ferramentas de diagrama (Mermaid, draw.io)
**Critério de conclusão:** README permite reproduzir o projeto sem conhecimento prévio, vídeo está disponível e documentação técnica completa.

---

### **Task 12: Otimizações e Extensões (Níveis B/A)**
**Descrição:** Implementar funcionalidades avançadas para elevar o nível do projeto (opcional).

**Subtarefas opcionais para nível B:**
- Implementar fila de mensagens RabbitMQ para desacoplar ingestão e transformação
- Criar índices avançados (B-Tree, BRIN) e views materializadas para otimizar queries
- Implementar sistema de alertas baseado em métricas do Prometheus

**Subtarefas opcionais para nível A:**
- Implementar tracing distribuído com Jaeger e OpenTelemetry
- Migrar infraestrutura para nuvem (AWS S3 + EC2 + RDS) usando Terraform (IaC)
- Implementar read replicas do PostgreSQL para distribuir carga de leitura
- Migrar para arquitetura Lakehouse com Delta Lake ou Iceberg

**Tecnologias:** RabbitMQ, Terraform, AWS, Delta Lake, Jaeger
**Critério de conclusão:** Pelo menos 2 itens de nível B ou 1 de nível A implementados e documentados.

---

## 👥 Execução Sequencial por Colaboradores

O projeto será executado em **duas fases sequenciais**:

### **Fase 1 - Colaborador A: Fundação e Infraestrutura (Tasks 1-6)**
O Colaborador A será responsável por estabelecer a base técnica do projeto:
- Escolher e preparar os dados
- Configurar toda a infraestrutura Docker
- Implementar as camadas Bronze e Silver do pipeline
- Criar o modelo dimensional Gold
- Configurar o orquestrador e criar o pipeline automatizado

**Entregáveis da Fase 1:**
- Dataset selecionado e documentado
- Ambiente Docker completo e funcional
- Pipeline de ingestão e transformação rodando
- Modelo dimensional criado e populado
- Pipeline orquestrado executando end-to-end

### **Fase 2 - Colaborador B: Observabilidade e Entrega (Tasks 7-12)**
O Colaborador B consolidará o projeto e adicionará observabilidade:
- Implementar logging estruturado em todo o pipeline
- Criar sistema de monitoramento com Prometheus/Grafana
- Disponibilizar dados para consumo (views, APIs, CSV)
- Criar suite de testes e validações
- Produzir documentação completa e vídeo explicativo
- (Opcional) Implementar extensões de níveis B/A

**Entregáveis da Fase 2:**
- Logs estruturados funcionando
- Dashboard de monitoramento com métricas
- Dados disponíveis para consumo via múltiplos canais
- Testes automatizados passando
- Documentação completa e vídeo explicativo
- Projeto pronto para avaliação

---

## 📊 Tabela de Distribuição de Tasks

| # | Tarefa | Descrição Resumida | Responsável | Tipo de Entrega | Esforço (h) |
|---|--------|-------------------|-------------|-----------------|-------------|
| 1 | Exploração de dados | Selecionar e analisar dataset de vendas | **Colaborador A** | Dataset + dicionário de dados | 6h |
| 2 | Configuração do ambiente | Criar Docker Compose com todos os serviços | **Colaborador A** | docker-compose.yml + README setup | 8h |
| 3 | Ingestão Bronze | Script de coleta e persistência de dados raw | **Colaborador A** | Código Python + tabela Bronze | 8h |
| 4 | Transformação Silver | Pipeline de limpeza e enriquecimento | **Colaborador A** | Código Python + tabela Silver | 10h |
| 5 | Modelagem Gold | Criar Star Schema e popular dimensões/fatos | **Colaborador A** | Scripts SQL + modelo dimensional | 12h |
| 6 | Pipeline orquestrado | Automatizar execução com Prefect/Airflow | **Colaborador A** | DAG/Flow + config orquestrador | 10h |
| | **SUBTOTAL FASE 1** | | **Colaborador A** | | **54h** |
| 7 | Logging estruturado | Implementar logs JSON em todos os módulos | **Colaborador B** | Código Python + logs em arquivo | 8h |
| 8 | Monitoramento Prometheus | Criar métricas e dashboard Grafana | **Colaborador B** | Dashboard + config Prometheus | 10h |
| 9 | Disponibilização de dados | Views SQL, exportação CSV, acesso BI | **Colaborador B** | Scripts SQL + documentação | 8h |
| 10 | Testes e validação | Suite de testes unitários e integração | **Colaborador B** | Código pytest + CI/CD | 10h |
| 11 | Documentação completa | README, ARCHITECTURE, vídeo explicativo | **Colaborador B** | Docs Markdown + vídeo | 12h |
| 12 | Extensões B/A (opcional) | Implementar funcionalidades avançadas | **Colaborador B** | Componentes adicionais | 6h |
| | **SUBTOTAL FASE 2** | | **Colaborador B** | | **54h** |
| | **TOTAL PROJETO** | | **A + B** | | **108h** |

---

## ✅ Critérios de Finalização

### Nível C (Mínimo Obrigatório)
O projeto estará completo quando atender TODOS os critérios abaixo:

- [ ] **Execução sem erros:** Pipeline roda do início ao fim sem falhas
- [ ] **Repositório organizado:** Estrutura de pastas clara (`src/`, `data/`, `tests/`, `docs/`)
- [ ] **Documentação completa:** README com instruções de execução reproduzíveis
- [ ] **Vídeo explicativo:** Vídeo de 5-10min explicando problema, dados e pipeline
- [ ] **Logging estruturado:** Eventos importantes logados em formato JSON
- [ ] **Camadas Medallion:** Bronze (raw), Silver (clean), Gold (analítico) implementadas
- [ ] **Modelo dimensional:** Star Schema ou OBT criado e documentado
- [ ] **Orquestração:** Pipeline automatizado com Prefect/Airflow com retries
- [ ] **Observabilidade:** Métricas básicas disponíveis (Prometheus + Grafana)
- [ ] **Dados disponíveis:** Tabelas Gold acessíveis para consumo

### Nível B (Extensões Intermediárias - Opcional)
Para atingir nível B, implementar MAIORIA dos itens:

- [ ] Fila de mensagens (RabbitMQ) para ingestão assíncrona
- [ ] Índices avançados e views materializadas para otimização
- [ ] Sistema de alertas baseado em métricas
- [ ] Logs centralizados (Loki ou similar)

### Nível A (Extensões Avançadas - Opcional)
Para atingir nível A, implementar MAIORIA dos itens:

- [ ] Tracing distribuído (Jaeger + OpenTelemetry)
- [ ] Infraestrutura como código (Terraform + AWS)
- [ ] Arquitetura Lakehouse (Delta Lake/Iceberg)
- [ ] Read replicas para alta disponibilidade

---

## 🚀 Próximos Passos

1. **Colaborador A:** Iniciar Fase 1 pela Task 1 (exploração de dados)
2. **Colaborador A:** Executar sequencialmente Tasks 2-6
3. **Transição:** Colaborador A entrega ambiente funcionando para Colaborador B
4. **Colaborador B:** Iniciar Fase 2 pela Task 7 (logging)
5. **Colaborador B:** Executar sequencialmente Tasks 8-12
6. **Finalização:** Revisão conjunta, ajustes finais e submissão do projeto

---

## 📚 Referências e Recursos

- **Datasets:** Kaggle, UCI ML Repository, Google Dataset Search
- **Documentação Prefect:** https://docs.prefect.io
- **Documentação Airflow:** https://airflow.apache.org/docs
- **Prometheus + Grafana:** https://prometheus.io/docs
- **Modelo Star Schema:** Kimball Dimensional Modeling
- **Arquitetura Medallion:** Databricks Best Practices

---

**Última atualização:** 2025-11-14
**Versão:** 1.0
