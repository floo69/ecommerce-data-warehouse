import pandas as pd
from sqlalchemy import create_engine

DB_URI = "postgresql+psycopg2://dw_user:dw_password@localhost:5432/olist_dw"
CURATED_DIR = "data/curated"

TABLES = ["dim_customers", "dim_products", "dim_date", "fact_sales"]


def main():
    engine = create_engine(DB_URI)

    for table in TABLES:
        path = f"{CURATED_DIR}/{table}"
        df = pd.read_parquet(path)
        df.to_sql(
            table,
            engine,
            if_exists="replace",
            index=False,
            chunksize=5000,
            method="multi",
        )
        print(f"[PG] Loaded {table}: {len(df):,} rows")


if __name__ == "__main__":
    main()
