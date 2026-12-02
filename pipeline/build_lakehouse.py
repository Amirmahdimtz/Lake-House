"""Full-snapshot PostgreSQL batch -> Bronze/Silver/Gold Iceberg -> local BI output."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from reporting import publish_reports


STAGING = Path("/home/iceberg/staging/orders.csv")
OUTPUT = Path("/home/iceberg/output")

# Bronze stores the source values as strings; Silver enforces business types.
SOURCE_COLUMNS = [
    "order_id",
    "customer_id",
    "city",
    "amount",
    "status",
    "order_date",
]
BRONZE_SCHEMA = StructType([StructField(name, StringType(), True) for name in SOURCE_COLUMNS])
VALID_STATUSES = ("paid", "pending", "cancelled")


def ensure_tables(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.gold")
    spark.sql(
        """CREATE TABLE IF NOT EXISTS demo.bronze.orders_raw (
            order_id STRING, customer_id STRING, city STRING, amount STRING,
            status STRING, order_date STRING, extracted_at TIMESTAMP
        ) USING iceberg"""
    )
    spark.sql(
        """CREATE TABLE IF NOT EXISTS demo.silver.orders (
            order_id BIGINT, customer_id BIGINT, city STRING,
            amount DECIMAL(12,2), status STRING, order_date DATE
        ) USING iceberg"""
    )
    spark.sql(
        """CREATE TABLE IF NOT EXISTS demo.gold.daily_sales (
            order_date DATE, city STRING, order_count BIGINT,
            total_amount DECIMAL(24,2)
        ) USING iceberg"""
    )


def main() -> None:
    if not STAGING.is_file():
        raise FileNotFoundError(f"Missing batch CSV: {STAGING}")

    spark = SparkSession.builder.appName("lakehouse-phase1-batch").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        raw = (
            spark.read.option("header", "true")
            .option("mode", "FAILFAST")
            .schema(BRONZE_SCHEMA)
            .csv(str(STAGING))
            .withColumn("extracted_at", F.current_timestamp())
        )
        expected_count = raw.count()
        ensure_tables(spark)
        raw.writeTo("demo.bronze.orders_raw").overwrite(F.lit(True))

        clean = raw.select(
            F.col("order_id").cast(LongType()).alias("order_id"),
            F.col("customer_id").cast(LongType()).alias("customer_id"),
            F.trim(F.col("city")).alias("city"),
            F.col("amount").cast(DecimalType(12, 2)).alias("amount"),
            F.lower(F.trim(F.col("status"))).alias("status"),
            F.to_date("order_date").alias("order_date"),
        ).filter(
            (F.col("order_id") > 0)
            & (F.col("customer_id") > 0)
            & (F.col("city").isNotNull())
            & (F.length("city") > 0)
            & (F.col("amount") > 0)
            & F.col("status").isin(*VALID_STATUSES)
            & F.col("order_date").isNotNull()
        )

        # PostgreSQL enforces a primary key; reject unexpected duplicates
        # rather than silently choosing an arbitrary order version.
        duplicate = (
            clean.groupBy("order_id").count().filter(F.col("count") > 1).limit(1).count()
        )
        if duplicate:
            raise ValueError("Duplicate order_id detected in source batch")

        valid_count = clean.count()
        clean.writeTo("demo.silver.orders").overwrite(F.lit(True))

        gold = (
            clean.filter(F.col("status") == "paid")
            .groupBy("order_date", "city")
            .agg(
                F.count("*").alias("order_count"),
                F.sum("amount").cast(DecimalType(24, 2)).alias("total_amount"),
            )
        )
        gold.writeTo("demo.gold.daily_sales").overwrite(F.lit(True))

        # Validate persisted Iceberg output before publishing a dashboard.
        persisted = spark.table("demo.gold.daily_sales")
        paid_total = clean.filter(F.col("status") == "paid").agg(F.sum("amount")).first()[0]
        saved_total = persisted.agg(F.sum("total_amount")).first()[0]
        if (paid_total or 0) != (saved_total or 0):
            raise RuntimeError("Gold amount does not match paid orders in Silver")

        # Collect ONLY the small aggregated Iceberg report, never the raw order rows.
        rows = [
            row.asDict(recursive=True)
            for row in persisted.orderBy("order_date", "city").collect()
        ]
        publish_reports(rows, OUTPUT)
        print(
            f"Loaded Bronze={expected_count}, Silver={valid_count}, "
            f"quarantined={expected_count - valid_count}; Gold groups={len(rows)}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
