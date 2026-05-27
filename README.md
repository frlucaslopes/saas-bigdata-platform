# SaaS Big Data Platform

Plataforma de dados SaaS B2B construída com arquitetura Lakehouse utilizando Databricks, PySpark e Delta Lake para ingestão, processamento, qualidade, observabilidade e consumo analítico de dados em larga escala.

---

## Visão Geral

Este projeto simula um ambiente SaaS B2B real com milhões de registros sintéticos contendo inconsistências, anomalias e eventos em larga escala para reproduzir desafios encontrados em pipelines de engenharia de dados.

Objetivos do projeto:

- Construir uma arquitetura Lakehouse ponta a ponta
- Simular processamento de dados em escala
- Aplicar boas práticas de Engenharia de Dados
- Implementar Data Quality e Observabilidade
- Criar métricas analíticas para consumo de negócio
- Disponibilizar dashboards para tomada de decisão

Volume aproximado:

- ~2.780.000 registros

---

## Arquitetura

![Arquitetura](architecture/saas_bigdata_architecture.png)

Fluxo do pipeline:

```text
CSV + JSONL
        ↓
Databricks Volumes
        ↓
Bronze
        ↓
Silver
        ↓
Gold
        ↓
SQL Analytics
        ↓
Dashboard
```

A arquitetura utiliza Databricks Workflows para orquestração das etapas, regras de Data Quality para validação e monitoramento de observabilidade.

---

## Tecnologias Utilizadas

- Python
- PySpark
- SQL
- Databricks
- Delta Lake
- Databricks Workflows
- Streamlit
- Git/GitHub
- GitHub Actions
- Faker
- JSONL

---

## Dataset

Os dados utilizados são sintéticos e gerados localmente via Python.

Arquivos gerados:

| Arquivo | Registros | Tamanho |
|----------|------------|----------|
| customers.csv | ~50.500 | 4.8 MB |
| acquisition.csv | ~50.000 | 5.1 MB |
| subscriptions.csv | ~80.000 | 10.7 MB |
| payments.jsonl | ~601.800 | 236.7 MB |
| events.jsonl | ~2.000.000 | 501.3 MB |

Os datasets não foram versionados no GitHub devido ao tamanho e para manter boas práticas de Engenharia de Dados.

Para reproduzir:

```bash
python data_generator/generate_data.py
```

### Características dos dados

- Dados SaaS B2B sintéticos
- Dados semi-estruturados (JSONL)
- Duplicados
- Valores nulos
- IDs órfãos
- Outliers
- Inconsistências temporais
- Eventos simulando streaming

---

## Pipeline

### Bronze

Camada de ingestão contendo dados brutos sem transformação.

Principais atividades:

- Ingestão dos arquivos
- Schema inference
- Armazenamento raw

---

### Silver

Camada responsável por tratamento e padronização.

Principais atividades:

- Deduplicação
- Tratamento de nulos
- Padronização
- Regras de negócio
- Correção de inconsistências

---

### Gold

Camada analítica utilizada para consumo.

Principais atividades:

- Construção de KPIs
- Métricas de negócio
- Tabelas analíticas

---

## Estrutura do Projeto

```text
saas-bigdata-platform/
│
├── data_generator/
│   └── generate_data.py
│
├── data/
│   └── .gitkeep
│
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformations.py
│   ├── 03_gold_metrics.py
│   ├── 04_sql_analytics.sql
│   ├── 05_data_quality.py
│   └── 06_observability.py
│
├── dashboard/
│   └── app.py
│
├── architecture/
│   └── saas_bigdata_architecture.png
│
├── screenshots/
│   ├── architecture.png
│   ├── workflow.png
│   ├── data_quality1_duplicate_customers.png
│   ├── data_quality2_negative_mrr.png
│   ├── data_quality3_invalid_status.png
│   ├── data_quality4_orphan_subscriptions.png
│   ├── data_quality5_orphan_subscriptions.png
│   ├── observability.png
│   ├── sql_analytics.png
│   ├── dashboard_I.png
│   └── dashboard_II.png
│
├── README.md
├── requirements.txt
└── .gitignore
```

---

## Screenshots

### Arquitetura

![Arquitetura](screenshots/architecture.png)

### Workflow

![Workflow](screenshots/workflow.png)

### Data Quality

![Data Quality](screenshots/data_quality1_duplicate_customers.png)
![Data Quality](screenshots/data_quality2_negative_mrr.png)
![Data Quality](screenshots/data_quality3_invalid_status.png)
![Data Quality](screenshots/data_quality4_orphan_subscriptions.png)
![Data Quality](screenshots/data_quality5_orphan_subscriptions.png)

### Observability

![Observability](screenshots/observability.png)

### SQL Analytics
![SQL Analytics](screenshots/sql_analytics.png)

### Dashboard

![Dashboard](screenshots/dashboard_I.png)

![Dashboard](screenshots/dashboard_II.png)

---

## KPIs Implementados

### Receita

- MRR: Monthly Recurring Revenue (Receita Recorrente Mensal)
- ARR: Annual Recurring Revenue (Receita Recorrente Anual)
- Receita Total
- ARPU: Average Revenue Per User (Receita Média por Usuário)

### Clientes

- Churn Rate
- Retenção
- LTV: Lifetime Value

### Produto

- DAU: Daily Active Users (Usuários Ativos Diários)
- MAU: Monthly Active Users (Usuários Ativos Mensais)
- Eventos por usuário 
- Adoção de funcionalidades

### Marketing

- CAC (Custo por Aquisição de Clientes)
- Conversão
- ROI (Retorno Sobre o Investimento)

---

## Qualidade dos Dados

Validações implementadas:

- Registros duplicados
- MRR negativo
- Status inválidos
- Referências órfãs
- Inconsistências temporais

---

## Observabilidade

Métricas monitoradas:

- Linhas processadas
- Tempo de execução
- Status do pipeline
- Logs

---

## Orquestração

Pipeline orquestrado com Databricks Workflows:

```text
Ingestão
    ↓
Transformação
    ↓
Qualidade
    ↓
Observabilidade
    ↓
SQL Analytics
    ↓
Dashboard
```

---

## Dashboard

Dashboard desenvolvido com Streamlit consumindo métricas da camada Gold.

Indicadores exibidos:

- MRR (Receita Recorrente Mensal)
- ARR (Receita Recorrente Anual)
- Receita Total
- ARPU (Receita Média por Usuário)
- Churn
- DAU (Usuários Ativos Diários)
- MAU (Usuários Ativos Mensais)
- Top Customers

---

## Como Executar

### Clonar repositório

```bash
git clone https://github.com/frlucaslopes/saas-bigdata-platform.git
```

### Entrar na pasta do projeto

```bash
cd saas-bigdata-platform
```

### Instalar dependências

```bash
pip install -r requirements.txt
```

### Gerar datasets

```bash
python data_generator/generate_data.py
```

### Executar dashboard

```bash
streamlit run dashboard/app.py
```

---

## Próximos Passos

- Implementar dbt
- Testes automatizados
- Docker
- CI/CD completo
- Terraform
- MLflow

---

## Autor

Lucas M. Lopes | Data Engineer

Construindo pipelines e arquiteturas de dados escaláveis.