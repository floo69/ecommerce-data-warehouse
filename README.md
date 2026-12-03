# End-to-End E-Commerce Data Warehouse & BI Pipeline

An end-to-end Data Engineering and Business Intelligence pipeline built on the **Olist Brazilian E-Commerce** dataset (112,650+ order items). Raw multi-table CSVs are transformed into a **Star Schema** using **PySpark**, cataloged in **AWS (S3, IAM, Glue, Athena)**, loaded into **PostgreSQL**, and visualized in **Apache Superset**.

## Architecture

```mermaid
flowchart LR
    A[Raw Olist CSVs] --> B[PySpark ETL<br/>Cleaning + Star Schema]
    B --> C[Curated Parquet Files]
    C --> D[AWS S3<br/>raw/ & curated/]
    D --> E[AWS Glue Crawler<br/>& Data Catalog]
    E --> F[Amazon Athena<br/>Serverless SQL]
    C --> G[PostgreSQL<br/>Docker Warehouse]
    G --> H[SQL Analytical Views<br/>CTEs & Window Functions]
    H --> I[Apache Superset<br/>Executive KPI Dashboard]
```

## Tech Stack

- **ETL & Distributed Processing:** Python, PySpark, Parquet
- **Cloud Data Lake & Querying:** AWS S3, IAM, AWS Glue Data Catalog & Crawler, Amazon Athena
- **Data Warehousing & SQL:** PostgreSQL 16 (Docker), SQL views (CTEs, `LAG()`, `DENSE_RANK()`, rolling window averages)
- **BI & Visualization:** Apache Superset (Docker)

## Dashboard & Cloud Query Previews

- **Apache Superset** — Executive KPI Dashboard
- **Amazon Athena** — Serverless SQL over Glue Data Catalog

## Screenshots

![E-commerce dashboard screenshot](screenshots/Screenshot%20From%202026-12-03%2023-38-04.png)

![E-commerce dashboard screenshot](screenshots/Screenshot%20From%202026-12-03%2023-39-51.png)

![E-commerce dashboard screenshot](screenshots/Screenshot%20From%202026-12-03%2023-40-01.png)

## How to Run Locally

### Set up the environment and run the PySpark ETL

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install "pyspark[sql]" boto3 psycopg2-binary sqlalchemy pandas pyarrow
python etl/transform_star_schema.py
```

### Upload to AWS S3 (optional cloud lake)

```bash
python etl/upload_to_s3.py
```

### Start PostgreSQL and Apache Superset

```bash
docker compose -f docker/docker-compose.yml up -d
python etl/load_to_postgres.py
docker exec -i olist-postgres psql -U dw_user -d olist_dw < sql/analytics_views.sql
```

Open Superset at [http://localhost:8088](http://localhost:8088).
