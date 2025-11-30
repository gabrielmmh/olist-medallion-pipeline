# 🚀 Quick Start - Olist Data Pipeline

Guia rápido para iniciar e testar o projeto.

---

## ⚡ Início Rápido (5 minutos)

### 1. Preparar Ambiente

```bash
# Clonar repositório (se ainda não tiver)
cd ~/9sem/ENG_DAD/25-2-dataeng-project-rodonk

# Criar arquivo .env
cp .env.example .env

# Editar .env e configurar senhas (opcional, já tem defaults)
nano .env
```

### 2. Subir Infraestrutura

```bash
# Subir todos os serviços
docker compose up -d postgres grafana prometheus rabbitmq

# Aguardar 60 segundos para inicialização
sleep 60

# Verificar status
docker compose ps
```

### 3. Inicializar RabbitMQ

```bash
# Criar exchanges, queues e bindings
docker compose run --rm pipeline python scripts/init_rabbitmq.py
```

### 4. Executar Pipeline (Modo Síncrono)

```bash
# Executar pipeline em foreground
docker compose up pipeline

# Aguardar conclusão (~2-5 minutos)
# Você verá logs de Bronze → Silver → Gold
```

### 5. Acessar Dashboards

```bash
# Abrir Grafana
open http://localhost:3000
# Login: admin / admin

# Ver dashboards em: Dashboards > Browse > Olist E-Commerce

# Prometheus
open http://localhost:9090

# RabbitMQ Management
open http://localhost:15672
# Login: olist_user / olist_password
```

---

## 🧪 Validação Rápida

### Opção 1: Script Automatizado (com Docker rodando)

```bash
./scripts/validate_architecture.sh
```

### Opção 2: Script de Arquivos (sem Docker)

```bash
./scripts/validate_files.sh
```

### Opção 3: Manual

```bash
# 1. Verificar dados no banco
docker compose exec postgres psql -U olist_user -d olist_db \
  -c "SELECT COUNT(*) FROM gold.fact_sales;"

# Esperado: ~111,615 registros

# 2. Verificar métricas no Prometheus
curl http://localhost:9090/api/v1/query?query=olist_pipeline_executions_total | jq

# 3. Verificar RabbitMQ
docker compose exec rabbitmq rabbitmqctl list_queues
```

---

## 🔄 Modo Assíncrono (Workers Paralelos)

### 1. Configurar

```bash
# Editar .env
echo "PIPELINE_MODE=async" >> .env
```

### 2. Limpar Dados (opcional)

```bash
# Truncar tabelas para testar do zero
docker compose exec postgres psql -U olist_user -d olist_db \
  -c "TRUNCATE TABLE bronze.raw_customers CASCADE;"
# Repetir para outras tabelas ou usar script
```

### 3. Subir Workers

```bash
# Subir 7 workers em background
docker compose up -d bronze-worker silver-worker gold-worker

# Verificar logs
docker compose logs -f bronze-worker-1
```

### 4. Disparar Pipeline

```bash
# Executar dispatcher
docker compose up pipeline

# Observar mensagens fluindo no RabbitMQ Management UI
# http://localhost:15672/#/queues
```

---

## 📊 Otimizações SQL

### Criar Índices

```bash
# Conectar ao banco
docker compose exec postgres psql -U olist_user -d olist_db

# Executar scripts SQL
\i sql/optimization_indexes.sql
\i sql/materialized_views.sql

# Sair
\q
```

### Testar Performance

```bash
# Executar benchmark
docker compose exec postgres psql -U olist_user -d olist_db \
  -f sql/test_queries_performance.sql > benchmark_results.txt

# Analisar resultados
cat benchmark_results.txt | grep "Execution Time"
```

---

## 🎯 Cenários de Teste

### Teste 1: Pipeline Completo

```bash
# 1. Limpar tudo
docker compose down -v

# 2. Subir do zero
docker compose up -d

# 3. Aguardar 60s
sleep 60

# 4. Inicializar RabbitMQ
docker compose run --rm pipeline python scripts/init_rabbitmq.py

# 5. Executar pipeline
docker compose up pipeline

# 6. Validar
./scripts/validate_architecture.sh
```

### Teste 2: Idempotência

```bash
# Executar pipeline 2x seguidas
docker compose up pipeline
docker compose up pipeline

# Verificar que contagens permanecem iguais
docker compose exec postgres psql -U olist_user -d olist_db \
  -c "SELECT COUNT(*) FROM gold.fact_sales;"
```

### Teste 3: Dashboards Grafana

```bash
# 1. Acessar Grafana (localhost:3000)

# 2. Navegar para cada dashboard:
#    - 01 - Platform Observability
#    - 02 - Executive Business Intelligence
#    - 03 - Data Quality & Observability
#    - 04 - Revenue & Growth Analytics

# 3. Testar variáveis (filtros):
#    - Layer: bronze/silver/gold
#    - Region: Sudeste/Sul/etc
#    - Time Range: Last 1h / 6h / 24h

# 4. Verificar que painéis carregam dados
```

### Teste 4: Qualidade de Dados

```bash
# Conectar ao banco
docker compose exec postgres psql -U olist_user -d olist_db

# Executar validações
-- Verificar FKs órfãs (deve retornar 0)
SELECT COUNT(*) FROM gold.fact_sales f
WHERE NOT EXISTS (
  SELECT 1 FROM gold.dim_customer c
  WHERE c.customer_key = f.customer_key
);

-- Verificar duplicatas (deve retornar 0)
SELECT customer_id, COUNT(*)
FROM gold.dim_customer
GROUP BY customer_id
HAVING COUNT(*) > 1;

\q
```

---

## 🛠️ Troubleshooting Rápido

### Problema: Container não sobe

```bash
# Ver logs
docker compose logs <service_name>

# Reiniciar serviço
docker compose restart <service_name>

# Reconstruir imagem
docker compose build --no-cache pipeline
docker compose up -d pipeline
```

### Problema: Prometheus não scrape

```bash
# Verificar se pipeline expõe métricas
docker compose exec pipeline curl http://localhost:8000/metrics

# Verificar config do Prometheus
docker compose exec prometheus cat /etc/prometheus/prometheus.yml | grep pipeline

# Reiniciar Prometheus
docker compose restart prometheus
```

### Problema: RabbitMQ - Mensagens não consumidas

```bash
# Verificar se workers estão rodando
docker compose ps | grep worker

# Ver logs de workers
docker compose logs bronze-worker-1

# Reiniciar workers
docker compose restart bronze-worker silver-worker gold-worker
```

### Problema: Grafana - Dashboard vazio

```bash
# 1. Verificar data sources
#    Grafana > Connections > Data sources
#    Testar conexão com "Test" button

# 2. Verificar se há dados
docker compose exec postgres psql -U olist_user -d olist_db \
  -c "SELECT COUNT(*) FROM gold.fact_sales;"

# 3. Verificar time range do dashboard
#    Mudar para "Last 30 days" no canto superior direito
```

---

## 📝 Comandos Úteis

### Docker Compose

```bash
# Subir tudo
docker compose up -d

# Parar tudo
docker compose down

# Parar e remover volumes (CUIDADO: perde dados!)
docker compose down -v

# Ver logs
docker compose logs -f <service_name>

# Executar comando em container
docker compose exec <service_name> <command>

# Rebuild
docker compose build --no-cache
```

### PostgreSQL

```bash
# Conectar
docker compose exec postgres psql -U olist_user -d olist_db

# Executar query
docker compose exec postgres psql -U olist_user -d olist_db \
  -c "SELECT COUNT(*) FROM gold.fact_sales;"

# Executar arquivo SQL
docker compose exec postgres psql -U olist_user -d olist_db \
  -f sql/optimization_indexes.sql

# Backup
docker compose exec postgres pg_dump -U olist_user olist_db > backup.sql

# Restore
docker compose exec -T postgres psql -U olist_user olist_db < backup.sql
```

### RabbitMQ

```bash
# Listar queues
docker compose exec rabbitmq rabbitmqctl list_queues

# Listar exchanges
docker compose exec rabbitmq rabbitmqctl list_exchanges

# Listar connections
docker compose exec rabbitmq rabbitmqctl list_connections

# Purgar queue
docker compose exec rabbitmq rabbitmqctl purge_queue bronze.ingestion.tasks
```

### Prometheus

```bash
# Query via API
curl "http://localhost:9090/api/v1/query?query=up"

# Query com métrica específica
curl "http://localhost:9090/api/v1/query?query=olist_pipeline_executions_total"

# Listar todas as métricas
curl "http://localhost:9090/api/v1/label/__name__/values"
```

---

## 📚 Próximos Passos

1. **Ler documentação completa:**
   - `docs/TESTING_GUIDE.md` - Testes detalhados
   - `docs/SQL_OPTIMIZATION.md` - Otimizações SQL
   - `VALIDATION_REPORT.md` - Relatório de validação

2. **Executar testes completos:**
   - Seguir passo a passo do TESTING_GUIDE.md
   - Preencher checklist de validação

3. **Implementar Task 5:**
   - Prefect scheduling
   - Execução automática diária

4. **Gravar video demonstração:**
   - 8-12 minutos
   - Mostrar pipeline, dashboards, métricas

---

## 🎓 Recursos de Aprendizado

### Documentos do Projeto
- `README.md` - Visão geral do projeto
- `docs/TESTING_GUIDE.md` - Guia completo de testes (9 suítes)
- `docs/SQL_OPTIMIZATION.md` - Otimizações SQL detalhadas
- `VALIDATION_REPORT.md` - Relatório completo de validação

### Scripts Úteis
- `scripts/validate_architecture.sh` - Validação completa (requer Docker)
- `scripts/validate_files.sh` - Validação de arquivos (sem Docker)
- `scripts/init_rabbitmq.py` - Inicializar topologia RabbitMQ

### URLs Importantes
- Grafana: http://localhost:3000 (admin/admin)
- Prometheus: http://localhost:9090
- RabbitMQ: http://localhost:15672 (olist_user/olist_password)
- Prefect: http://localhost:4200

---

**Boa sorte! 🚀**

Para dúvidas, consulte `docs/TESTING_GUIDE.md` ou o troubleshooting acima.
