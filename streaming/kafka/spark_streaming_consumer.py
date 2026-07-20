"""Spark Structured Streaming: MSK orders topic → S3 curated (Parquet).

Runs on EMR. Reads the orders.v1 topic with IAM auth, explodes order line
items, deduplicates on order_id with a watermark, and writes partitioned
Parquet to the silver layer with exactly-once checkpointing.

Submit (on EMR master):
    spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,software.amazon.msk:aws-msk-iam-auth:2.2.0 \
      spark_streaming_consumer.py \
      --bootstrap boot-xxxx.kafka-serverless.us-east-1.amazonaws.com:9098 \
      --lake-bucket ecomm-data-platform-dev-lake-123456789012
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

ORDER_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("order_timestamp", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("status", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("order_total", DoubleType(), True),
        StructField("payment_method", StringType(), True),
        StructField(
            "items",
            ArrayType(
                StructType(
                    [
                        StructField("product_id", StringType(), False),
                        StructField("category", StringType(), True),
                        StructField("unit_price", DoubleType(), True),
                        StructField("quantity", IntegerType(), True),
                    ]
                )
            ),
            True,
        ),
    ]
)


def build_stream(spark: SparkSession, bootstrap: str):
    """Read Kafka, parse JSON, dedupe, and explode line items."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", "orders.v1")
        .option("startingOffsets", "earliest")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "AWS_MSK_IAM")
        .option(
            "kafka.sasl.jaas.config",
            "software.amazon.msk.auth.iam.IAMLoginModule required;",
        )
        .option(
            "kafka.sasl.client.callback.handler.class",
            "software.amazon.msk.auth.iam.IAMClientCallbackHandler",
        )
        .option("maxOffsetsPerTrigger", 10000)
        .load()
    )

    orders = (
        raw.select(F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"))
        .select("o.*")
        .withColumn("order_ts", F.to_timestamp("order_timestamp"))
        # Late data tolerance + exactly-once semantics on order_id
        .withWatermark("order_ts", "15 minutes")
        .dropDuplicates(["order_id"])
    )

    line_items = (
        orders.withColumn("item", F.explode("items"))
        .select(
            "order_id",
            "order_ts",
            "user_id",
            "status",
            "currency",
            "payment_method",
            "order_total",
            F.col("item.product_id").alias("product_id"),
            F.col("item.category").alias("category"),
            F.col("item.unit_price").alias("unit_price"),
            F.col("item.quantity").alias("quantity"),
        )
        .withColumn("line_amount", F.round(F.col("unit_price") * F.col("quantity"), 2))
        .withColumn("dt", F.date_format("order_ts", "yyyy-MM-dd"))
    )
    return line_items


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", required=True)
    parser.add_argument("--lake-bucket", required=True)
    parser.add_argument("--trigger", default="1 minute")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("orders-stream-to-silver")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    line_items = build_stream(spark, args.bootstrap)

    query = (
        line_items.writeStream.format("parquet")
        .option("path", f"s3://{args.lake_bucket}/curated/order_items/")
        .option("checkpointLocation", f"s3://{args.lake_bucket}/checkpoints/order_items/")
        .partitionBy("dt")
        .trigger(processingTime=args.trigger)
        .outputMode("append")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
