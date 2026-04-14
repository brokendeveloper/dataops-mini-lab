# DataOps Mini Lab

Repositório de práticas de Engenharia de Dados e Big Data — CESAR School.
Cada prática evolui sobre a anterior, adicionando novas tecnologias e padrões de arquitetura.

## Participantes

- **Luccas Fernandes**

---

## Prática 1 — Pipeline Local com DuckDB

Pipeline batch local que ingere um CSV de pedidos e armazena os dados em DuckDB.

**Tecnologias:** Python, pandas, DuckDB

**Fluxo:**
1. Leitura do CSV de pedidos (`data/raw/`)
2. Ingestão e consultas analíticas via DuckDB

---

## Prática 2 — Orquestração com Temporal.io + MongoDB Atlas

Evolução para pipeline orquestrado via Temporal, com geração de dados sintéticos e persistência em nuvem.

**Tecnologias:** Python, Faker, pandas, Temporal.io, MongoDB Atlas, PyMongo

**Fluxo:**
1. `generate_fake_csv.py` — Gera CSV fake de pedidos (~10 MB) com Faker
2. `activities.py` — Activities Temporal: geração de CSV, carga no MongoDB e agregação
3. `workflows.py` — Workflow que orquestra as três activities em sequência
4. `worker.py` — Worker Temporal escutando a fila `orders-task-queue`
5. `run_workflow.py` — Cliente que dispara o workflow

**Como executar:**
```bash
# Terminal 1
temporal server start-dev

# Terminal 2
python app/worker.py

# Terminal 3
python app/run_workflow.py
```

---

## Prática 3 — ETL Batch com DuckDB

Pipeline ETL com estágios de extração, transformação e análise, gerando datasets interligados com DuckDB.

**Tecnologias:** Python, Faker, pandas, DuckDB

**Fluxo:**
1. `generate_fake_data.py` — Gera 4 datasets interligados (clientes, produtos, pedidos, itens)
2. `etl_pipeline.py` — Extração, transformação e 5 queries analíticas de negócio

**Como executar:**
```bash
python app/generate_fake_data.py
python app/etl_pipeline.py
```

---

## Prática 4 — Data Streaming com Kafka + Arquitetura Medalhão

Pipeline de streaming local usando o dataset de aeroportos do OpenFlights, seguindo a arquitetura Medalhão (Bronze → Silver → Gold).

**Tecnologias:** Python, Kafka, pandas, PySpark 3.5.1, Apache Iceberg, Parquet, Docker

### Arquitetura

```
airports.dat → [Producer] → Kafka (airports_raw) → [Consumer] → Bronze (Parquet)
                                                                      ↓
                                                              Silver (Iceberg)
                                                                      ↓
                                                           Gold BR (Iceberg)
```

### Camadas

| Camada | Formato | Descrição |
|--------|---------|-----------|
| **Bronze** | Parquet | Raw data consumida do Kafka em micro-batches de 30s, particionada por data e hora |
| **Silver** | Iceberg | Dados limpos: filtra nulos, tipo `airport`, deduplica por `airport_id`, converte tipos |
| **Gold** | Iceberg | Aeroportos brasileiros com colunas essenciais para análise |

### Pré-requisitos

- Python 3.10+
- Docker + Docker Compose
- Java 17+

### Como executar

```bash
# 1. Baixar o dataset
curl -o data/raw/airports.dat \
  https://raw.githubusercontent.com/jpatokal/openflights/master/data/airports.dat

# 2. Subir o Kafka
docker compose up -d

# 3. Instalar dependências
pip install -r requirements.txt

# 4. Terminal 1 — Consumer Bronze (inicia antes do producer)
python consumer_bronze.py

# 5. Terminal 2 — Producer
python producer.py

# 6. Após a Bronze ser gerada — Silver
python silver_iceberg.py

# 7. Gold
python gold_brazil.py
```

### Estrutura de dados gerada

```
data/
├── raw/
│   └── airports.dat
├── bronze/
│   └── airports/
│       └── ingestion_date=YYYY-MM-DD/
│           └── ingestion_hour=HH/
│               └── airports_YYYYMMDD_HHMMSS.parquet
└── warehouse/          ← Iceberg catalog
    ├── silver/
    │   └── airports/
    └── gold/
        └── airports_br/
```

---

## Estrutura do Repositório

```
dataops-mini-lab/
├── app/                        # Práticas 2 e 3
│   ├── activities.py
│   ├── workflows.py
│   ├── worker.py
│   ├── run_workflow.py
│   ├── generate_fake_csv.py
│   ├── generate_fake_data.py
│   └── etl_pipeline.py
├── ingestion/
│   └── load_orders.py
├── data/
│   └── raw/
├── docs/
├── producer.py                 # Prática 4
├── consumer_bronze.py          # Prática 4
├── silver_iceberg.py           # Prática 4
├── gold_brazil.py              # Prática 4
├── docker-compose.yml          # Prática 4
├── requirements.txt
└── .env.example
```
