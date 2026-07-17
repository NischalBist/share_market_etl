# 📈 Share Market ETL Pipeline

Automated ETL pipeline that ingests daily NEPSE (Nepal Stock Exchange) share trading data, transforms it with dbt, and serves it through Superset dashboards — orchestrated end-to-end with Apache Airflow (via Astronomer Cosmos).

This project was built as a hands-on practice project to learn how a real-world ETL/orchestration stack fits together — not a production system, but structured the way one would be.

---

## Overview

Nepal's stock market data (daily trades, company info) isn't easy to analyze in raw form — it's scattered across API endpoints and not built for direct exploration. This pipeline automates fetching, cleaning, and modeling that data so it can be explored through dashboards instead of pulled and processed manually every day.

Two data sources are ingested daily:

- **Company info** — static/reference data about listed companies
- **Today's share price & price summary** — daily trading data per company

---

## Architecture / Data Flow

```
NEPSE API (companies)   ─┐
                         ├─► Airflow (Cosmos) ─► Raw tables (Postgres) ─► dbt (staging → marts) ─► Superset
NEPSE API (daily price) ─┘
```

- **Airflow + Astronomer Cosmos** orchestrate the pipeline and run dbt models as native Airflow tasks
- **dbt** handles transformation: cleaning raw data and modeling it into analysis-ready tables
- **Postgres** acts as the warehouse
- **Superset** sits on top for dashboards/visualization
- Everything runs in **Docker** containers

---

## Tech Stack

| Layer            | Tool                               |
| ---------------- | ---------------------------------- |
| Orchestration    | Apache Airflow + Astronomer Cosmos |
| Transformation   | dbt                                |
| Warehouse        | PostgreSQL                         |
| Visualization    | Apache Superset                    |
| Containerization | Docker / Docker Compose            |

---

## Getting Started

> ⚠️ **Note:** Docker/Postgres port and volume configuration is still being finalized — steps below will be updated once that's locked in.

**Prerequisites**

- Docker & Docker Compose installed
- Python 3.x installed locally

**Steps**

```bash
# 1. Clone the repo
git clone https://github.com/NischalBist/share_market_etl.git
cd stock_analysis

# 2. Create and activate a virtual environment
python -m venv venv
source venv/bin/activate      # on Windows: venv\Scripts\activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Configure environment variables
cp .env.example .env
# then edit .env and fill in AIRFLOW_PROJ_DIR, AIRFLOW_UID, FERNET_KEY, etc.

# 5. Build the Docker image
docker build -t stock_analysis .

# 6. Start the stack
docker compose up
```

Once running, Airflow, dbt, and Superset services should be available on their configured ports (details coming once finalized).

---

## Project Structure

```
.
├── airflow/            # Airflow DAGs and orchestration (Cosmos-based dbt tasks)
├── dbt_projects/       # dbt project (models, staging, marts)
├── Dockerfile          # Image build for the pipeline
├── docker-compose.yaml # Service orchestration (Airflow, Postgres, Superset)
├── requirements.txt    # Python dependencies
├── .env.example        # Template for required environment variables
└── README.md
```

---

## Future Improvements

- Finalize and document Docker Compose setup (services, ports, volumes)
- Add data quality tests in dbt
- Add retry/alerting logic in Airflow for API failures
- Expand Superset dashboards with more historical trend views
- CI/CD for automated dbt testing on PR

---

## Notes

This is a learning/practice project built to understand how orchestration (Airflow/Cosmos), transformation (dbt), and visualization (Superset) tools fit together in a real pipeline — not a production-grade or commercial tool.
