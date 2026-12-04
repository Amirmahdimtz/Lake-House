"""Streaming CDC Kafka -> Iceberg Bronze/Silver/Gold.

Single-partition demonstration. Kafka checkpoint + idempotent Iceberg MERGE
ensure that a replay after partial micro-batch failure does not duplicate orders.
This is not a multi-table atomic transaction.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from build_lakehouse import ensure_tables
from cdc_events import parse_event
from reporting import publish_reports


TOPIC = "lakehouse.public.orders"
CHECKPOINT = "/home/iceberg/checkpoints/orders-cdc-v1"
OUTPUT = Path("/home/iceberg/output")
EVENT_SCHEMA = StructType([
    StructField("topic", StringType(), False),
    StructField("kafka_partition", IntegerType(), False),
    StructField("kafka_offset", LongType(), False),
    StructField("op", StringType(), False),
    StructField("order_id", LongType(), False),
    StructField("event_json", StringType(), False),
    StructField("customer_id", LongType(), True),
    StructField("city", StringType(), True),
    StructField("amount", DecimalType(12, 2), True),
    StructField("status", StringType(), True),
    StructField("order_date", DateType(), True),
])


def ensure_cdc_tables(spark: SparkSession) -> None:
    ensure_tables(spark)
    spark.sql(
        """CREATE TABLE IF NOT EXISTS demo.bronze.order_changes (
            topic STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            op STRING,
            order_id BIGINT,
            event_json STRING,
            ingested_at TIMESTAMP
        ) USING iceberg"""
    )


def update_gold_and_dashboard(spark: SparkSession) -> None:
    silver = spark.table("demo.silver.orders")
    gold = (
        silver.filter(F.col("status") == "paid")
        .groupBy("order_date", "city")
        .agg(
            F.count("*").alias("order_count"),
            F.sum("amount").cast(DecimalType(24, 2)).alias("total_amount"),
        )
    )
    gold.writeTo("demo.gold.daily_sales").overwrite(F.lit(True))
    persisted = spark.table("demo.gold.daily_sales")
    paid = silver.filter(F.col("status") == "paid").agg(F.sum("amount")).first()[0]
    saved = persisted.agg(F.sum("total_amount")).first()[0]
    if (paid or 0) != (saved or 0):
        raise RuntimeError("Persisted Gold does not match paid orders in Silver")

    # Only small aggregate results leave Spark.
    publish_reports(
        [row.asDict(recursive=True) for row in persisted.orderBy("order_date", "city").collect()],
        OUTPUT,
    )


def apply_microbatch(batch_df, batch_id: int) -> None:
    """Apply a bounded Kafka micro-batch; checkpoint advances only after success."""
    spark = batch_df.sparkSession
    raw_events = batch_df.select(
        F.col("value").cast("string").alias("event_json"),
        "topic",
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    )
    decoded_rdd = raw_events.rdd.map(
        lambda row: parse_event(
            row["event_json"],
            row["topic"],
            row["kafka_partition"],
            row["kafka_offset"],
        )
    ).filter(lambda value: value is not None)

    if decoded_rdd.isEmpty():
        return

    events = spark.createDataFrame(decoded_rdd, EVENT_SCHEMA).persist()
    try:
        # Keep a single ordered partition for this intentionally small MVP.
        if events.filter(F.col("kafka_partition") != 0).limit(1).count():
            raise ValueError("Phase 2 demo requires exactly one Kafka topic partition")

        events.createOrReplaceTempView("cdc_incoming")
        # A failed batch may replay: Kafka topic/partition/offset uniquely
        # identifies the original event, preventing duplicate Bronze entries.
        spark.sql(
            """MERGE INTO demo.bronze.order_changes AS t
               USING cdc_incoming AS s
               ON t.topic = s.topic
                  AND t.kafka_partition = s.kafka_partition
                  AND t.kafka_offset = s.kafka_offset
               WHEN NOT MATCHED THEN INSERT (
                   topic, kafka_partition, kafka_offset, op, order_id,
                   event_json, ingested_at
               ) VALUES (
                   s.topic, s.kafka_partition, s.kafka_offset, s.op, s.order_id,
                   s.event_json, current_timestamp()
               )"""
        )

        # Last event wins for the same order within the micro-batch.
        latest = (
            events.withColumn(
                "rn",
                F.row_number().over(
                    Window.partitionBy("order_id").orderBy(F.col("kafka_offset").desc())
                ),
            )
            .filter(F.col("rn") == 1)
            .drop("rn")
        )
        latest.createOrReplaceTempView("cdc_latest")
        spark.sql(
            """MERGE INTO demo.silver.orders AS t
               USING cdc_latest AS s
               ON t.order_id = s.order_id
               WHEN MATCHED AND s.op = 'd' THEN DELETE
               WHEN MATCHED AND s.op <> 'd' THEN UPDATE SET
                   t.customer_id = s.customer_id,
                   t.city = s.city,
                   t.amount = s.amount,
                   t.status = s.status,
                   t.order_date = s.order_date
               WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT (
                   order_id, customer_id, city, amount, status, order_date
               ) VALUES (
                   s.order_id, s.customer_id, s.city, s.amount, s.status, s.order_date
               )"""
        )

        # MVP tradeoff: incremental Silver, but fully recomputed small Gold.
        update_gold_and_dashboard(spark)
        print(f"CDC micro-batch {batch_id}: processed {events.count()} event(s)", flush=True)
    finally:
        events.unpersist()


def main() -> None:
    spark = (
        SparkSession.builder.appName("lakehouse-phase2-postgres-cdc")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    ensure_cdc_tables(spark)
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "500")
        .load()
    )
    query = (
        stream.writeStream
        .foreachBatch(apply_microbatch)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )
    try:
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
