# arXiv Research Papers — ELT Data Platform

A production-style ELT data pipeline that ingests research papers from the arXiv API, stores them in Apache Cassandra, orchestrates the workflow with Apache Airflow, and processes them with Apache Spark on Databricks.

---

## Architecture

```
arXiv API
    ↓
Ingestion (Python + Pydantic)
    ↓
Apache Cassandra  ←──  raw storage
    ↓
Airflow DAG  ←──  orchestration
    ↓
Databricks / Spark
Bronze → Silver → Gold
    ↓
Analytics
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Ingestion | Python, `arxiv` library |
| Validation | Pydantic v2 |
| Storage | Apache Cassandra 4.1 |
| Orchestration | Apache Airflow 2.x |
| Processing | Apache Spark / Databricks |
| Containerization | Docker / Docker Compose |

---

## Project Structure

```
arxiv-data-platform/
│
├── ingestion/
│   ├── __init__.py
│   ├── arxiv_client.py          # arXiv API client
│   ├── fetch_papers.py          # extraction logic
│   └── validation.py            # Pydantic validation
│
├── casandra/
│   ├── __init__.py
│   ├── cassandra_connection.py  # connection + context manager
│   ├── schema.cql               # keyspace + table definition
│   └── insert_papers.py         # batch insertion
│
├── pipelines/
│   └── arxiv_dag.py             # Airflow DAG
│
├── databricks/
│   ├── notebooks/
│   └── spark_jobs/
│       ├── bronze_processing.py
│       ├── silver_processing.py
│       └── gold_processing.py
│
├── analytics/
├── tests/
├── scripts/
│   └── export_to_parquet.py
│
├── docker-compose.yml
├── main.py                      # manual pipeline entry point
├── requirements.txt
└── README.md
```

---

## Data Model

Cassandra table `papers_raw`:

| Column | Type | Description |
|---|---|---|
| `batch_id` | uuid | ingestion run identifier (partition key) |
| `arxiv_id` | text | arXiv paper ID (clustering key) |
| `ingestion_date` | date | date of ingestion run |
| `title` | text | paper title |
| `abstract` | text | paper abstract |
| `authors` | list\<text\> | list of author names |
| `categories` | list\<text\> | arXiv categories |
| `primary_category` | text | main category |
| `published_date` | timestamp | original publication date |
| `updated_date` | timestamp | last update date |
| `pdf_url` | text | link to PDF |
| `raw_json` | text | original API response |
| `ingested_at` | timestamp | exact ingestion timestamp |

---

## Getting Started

### Prerequisites

- Docker Desktop
- Python 3.11+
- Git

### 1. Clone the repository

```bash
git clone https://github.com/NaqiBoubker/ELT-research_papers_api.git
cd ELT-research_papers_api
```

### 2. Create and activate a virtual environment

```bash
python -m venv venv

# Windows
venv\Scripts\activate

# macOS / Linux
source venv/bin/activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Start Cassandra

```bash
docker run -d -p 9042:9042 --name cassandra-dev cassandra:4.1
```

Wait ~30 seconds, then apply the schema:

```bash
docker exec -it cassandra-dev cqlsh
```

Inside cqlsh:

```sql
SOURCE '/path/to/casandra/schema.cql';
```

### 5. Run the pipeline manually

```bash
python main.py
```

Expected output:

```
Fetching papers from arXiv...
  Fetched : 50 papers
Validating papers...
  Valid   : 48 papers
  Dropped : 2 papers
Inserting into Cassandra...
Connected to Cassandra cluster
  Batch ID       : xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
  Ingestion Date : 2026-03-17
  Inserted       : 48/48
  Failed         : 0
```

### 6. Start Airflow

```bash
docker-compose up -d
```

Access the Airflow UI at `http://localhost:8080` and trigger the `arxiv_pipeline` DAG.

---

## ELT Pipeline Stages

### Extract
- `ArxivClient` queries the arXiv API by category (`cs.AI`, `cs.LG`, `cs.CV`, `cs.CL`, `stat.ML`)
- `PaperFetcher` iterates over all domains and builds paper dicts

### Load
- `validate_papers()` validates and cleans each paper using Pydantic
- `insert_papers()` generates a `batch_id`, assigns `ingestion_date`, and inserts in chunks of 25 using Cassandra `BatchStatement`

### Transform (Databricks)
- **Bronze** — raw data read from Cassandra, landed as Delta table
- **Silver** — cleaned, typed, deduplicated
- **Gold** — aggregated analytics datasets

---

## Airflow DAG

The `arxiv_pipeline` DAG runs daily and chains four tasks:

```
fetch → validate → store → export
```

| Task | Description |
|---|---|
| `fetch` | Pulls papers from arXiv API |
| `validate` | Validates with Pydantic |
| `store` | Inserts into Cassandra |
| `export` | Exports to Parquet |




