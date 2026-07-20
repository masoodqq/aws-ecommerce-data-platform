"""EMR Spark job: daily gold-layer aggregations.

Joins curated clickstream (Glue pipeline) with curated order items (Kafka/
Spark streaming pipeline) to produce analytics tables:

  1. daily_product_metrics  — views, cart adds, orders, revenue, conversion
  2. daily_user_activity    — sessions, events, spend per user
  3. daily_category_revenue — revenue and units by category

Submitted as an EMR step by the Step Functions nightly pipeline:
    spark-submit emr_daily_aggregations.py --lake-bucket <bucket> --run-date 2026-07-19
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def product_metrics(clicks: DataFrame, orders: DataFrame) -> DataFrame:
    """Per-product funnel: views → cart adds → purchases, with conversion rate."""
    click_agg = clicks.groupBy("dt", "product_id", "category").agg(
        F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("views"),
        F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("cart_adds"),
    )
    order_agg = (
        orders.filter(F.col("status") == "placed")
        .groupBy("dt", "product_id")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("line_amount"), 2).alias("revenue"),
        )
    )
    return (
        click_agg.join(order_agg, ["dt", "product_id"], "full_outer")
        .fillna(0, ["views", "cart_adds", "orders", "units_sold", "revenue"])
        .withColumn(
            "view_to_order_rate",
            F.when(F.col("views") > 0, F.round(F.col("orders") / F.col("views"), 4)).otherwise(
                F.lit(None)
            ),
        )
    )


def user_activity(clicks: DataFrame, orders: DataFrame) -> DataFrame:
    """Per-user daily engagement and spend."""
    click_agg = clicks.groupBy("dt", "user_id").agg(
        F.countDistinct("session_id").alias("sessions"),
        F.count("*").alias("events"),
    )
    spend = (
        orders.filter(F.col("status") == "placed")
        .groupBy("dt", "user_id")
        .agg(F.round(F.sum("line_amount"), 2).alias("total_spend"))
    )
    return click_agg.join(spend, ["dt", "user_id"], "left").fillna(0, ["total_spend"])


def category_revenue(orders: DataFrame) -> DataFrame:
    """Daily revenue and units by category."""
    return (
        orders.filter(F.col("status") == "placed")
        .groupBy("dt", "category")
        .agg(
            F.round(F.sum("line_amount"), 2).alias("revenue"),
            F.sum("quantity").alias("units_sold"),
            F.countDistinct("order_id").alias("orders"),
        )
    )


def write_gold(df: DataFrame, lake: str, table: str) -> None:
    (
        df.write.mode("overwrite")
        .format("parquet")
        .partitionBy("dt")
        .option("compression", "snappy")
        .option("partitionOverwriteMode", "dynamic")
        .save(f"s3://{lake}/analytics/{table}/")
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake-bucket", required=True)
    parser.add_argument("--run-date", required=True, help="YYYY-MM-DD partition to process")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName(f"daily-aggregations-{args.run_date}")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .enableHiveSupport()
        .getOrCreate()
    )

    lake = args.lake_bucket
    clicks = spark.read.parquet(f"s3://{lake}/curated/clickstream_events/").filter(
        F.col("dt") == args.run_date
    )
    orders = spark.read.parquet(f"s3://{lake}/curated/order_items/").filter(
        F.col("dt") == args.run_date
    )

    write_gold(product_metrics(clicks, orders), lake, "daily_product_metrics")
    write_gold(user_activity(clicks, orders), lake, "daily_user_activity")
    write_gold(category_revenue(orders), lake, "daily_category_revenue")

    print(f"Gold tables written for {args.run_date}")
    spark.stop()


if __name__ == "__main__":
    main()
