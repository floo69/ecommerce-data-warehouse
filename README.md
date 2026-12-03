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

## Screenshots

![E-commerce dashboard screenshot](readme/Screenshot%20From%202026-12-03%2023-38-04.png)

![E-commerce dashboard screenshot](readme/Screenshot%20From%202026-12-03%2023-39-51.png)

![E-commerce dashboard screenshot](readme/Screenshot%20From%202026-12-03%2023-40-01.png)
