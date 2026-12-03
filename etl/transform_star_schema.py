import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

RAW_DIR = "data/raw"
CURATED_DIR = "data/curated"


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("Olist-Ecommerce-Star-Schema-ETL")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # 1. Extract raw CSVs
    orders = spark.read.csv(f"{RAW_DIR}/olist_orders_dataset.csv", header=True, inferSchema=True)
    items = spark.read.csv(f"{RAW_DIR}/olist_order_items_dataset.csv", header=True, inferSchema=True)
    payments = spark.read.csv(f"{RAW_DIR}/olist_order_payments_dataset.csv", header=True, inferSchema=True)
    customers = spark.read.csv(f"{RAW_DIR}/olist_customers_dataset.csv", header=True, inferSchema=True)
    products = spark.read.csv(f"{RAW_DIR}/olist_products_dataset.csv", header=True, inferSchema=True)
    cat_trans = spark.read.csv(f"{RAW_DIR}/product_category_name_translation.csv", header=True, inferSchema=True)

    # 2. Build dim_customers
    dim_customers = (
        customers
        .select(
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            F.initcap(F.trim(F.col("customer_city"))).alias("customer_city"),
            F.upper(F.trim(F.col("customer_state"))).alias("customer_state"),
        )
        .dropDuplicates(["customer_id"])
    )

    # 3. Build dim_products (join English category names)
    dim_products = (
        products
        .join(cat_trans, on="product_category_name", how="left")
        .select(
            "product_id",
            F.coalesce(F.col("product_category_name_english"), F.lit("unknown")).alias("product_category"),
            F.col("product_weight_g").cast("double"),
            F.col("product_length_cm").cast("double"),
            F.col("product_height_cm").cast("double"),
            F.col("product_width_cm").cast("double"),
        )
        .dropDuplicates(["product_id"])
    )

    # 4. Build dim_date from order purchase timestamps
    dim_date = (
        orders
        .select(F.to_date("order_purchase_timestamp").alias("full_date"))
        .filter(F.col("full_date").isNotNull())
        .dropDuplicates()
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("day_of_week", F.date_format("full_date", "EEEE"))
        .withColumn("is_weekend", F.dayofweek("full_date").isin([1, 7]))
        .select("date_key", "full_date", "year", "quarter", "month", "month_name", "day_of_week", "is_weekend")
    )

    # 5. Deduplicate payments per order (pick highest-value payment method to prevent fan-out)
    w_pay = Window.partitionBy("order_id").orderBy(F.col("payment_value").desc())
    primary_payment = (
        payments
        .withColumn("rn", F.row_number().over(w_pay))
        .filter(F.col("rn") == 1)
        .select(
            "order_id",
            F.col("payment_type").alias("primary_payment_type"),
            F.col("payment_installments").cast("int").alias("payment_installments"),
        )
    )

    # 6. Build fact_sales (grain: one row per order_item)
    fact_sales = (
        items
        .join(orders, on="order_id", how="inner")
        .join(primary_payment, on="order_id", how="left")
        .withColumn("purchase_date", F.to_date("order_purchase_timestamp"))
        .withColumn("date_key", F.date_format("purchase_date", "yyyyMMdd").cast("int"))
        .withColumn("price", F.round(F.col("price").cast("double"), 2))
        .withColumn("freight_value", F.round(F.col("freight_value").cast("double"), 2))
        .withColumn("total_item_value", F.round(F.col("price") + F.col("freight_value"), 2))
        .withColumn(
            "delivery_days",
            F.datediff(F.to_date("order_delivered_customer_date"), F.to_date("order_purchase_timestamp"))
        )
        .select(
            "order_id",
            "order_item_id",
            "customer_id",
            "product_id",
            "date_key",
            "order_status",
            "price",
            "freight_value",
            "total_item_value",
            F.coalesce(F.col("primary_payment_type"), F.lit("unknown")).alias("payment_type"),
            F.coalesce(F.col("payment_installments"), F.lit(1)).alias("payment_installments"),
            "delivery_days",
        )
        .filter(F.col("price") >= 0)
    )

    # 7. Load as Parquet
    tables = {
        "dim_customers": dim_customers,
        "dim_products": dim_products,
        "dim_date": dim_date,
        "fact_sales": fact_sales,
    }

    os.makedirs(CURATED_DIR, exist_ok=True)
    for name, df in tables.items():
        output_path = f"{CURATED_DIR}/{name}"
        df.write.mode("overwrite").parquet(output_path)
        print(f"[OK] Wrote {name}: {df.count():,} rows -> {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
