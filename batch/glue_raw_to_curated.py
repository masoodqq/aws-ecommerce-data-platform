"""Glue ETL job: raw clickstream (gzipped JSON) → curated Parquet.

- Job bookmarks ensure only new files are processed each run (incremental).
- Cleans and validates events, quarantines bad records instead of dropping.
- Writes partitioned Parquet and updates the Glue Catalog.

Transform logic lives in pure functions so it can be unit-tested with plain
PySpark (see tests/test_transformations.py).
"""

import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# awsglue is only available inside the Glue runtime; the transform functions
# below stay importable (and unit-testable) with plain PySpark.

VALID_EVENT_TYPES = ["page_view", "add_to_cart", "remove_from_cart", "checkout", "search"]


def clean_clickstream(df: DataFrame) -> DataFrame:
    """Normalize types, derive partitions, standardize columns."""
    return (
        df.withColumn("event_ts", F.to_timestamp("event_timestamp"))
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd"))
        .drop("event_timestamp")
    )


def split_valid_invalid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Separate valid events from records that fail validation rules."""
    is_valid = (
        F.col("event_id").isNotNull()
        & F.col("event_ts").isNotNull()
        & F.col("event_type").isin(VALID_EVENT_TYPES)
        & (F.col("price") >= 0)
    )
    return df.filter(is_valid), df.filter(~is_valid)


def dedupe(df: DataFrame) -> DataFrame:
    """Drop duplicate events (Firehose is at-least-once)."""
    return df.dropDuplicates(["event_id"])


def main() -> None:
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "LAKE_BUCKET", "CURATED_DATABASE"])
    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    lake = args["LAKE_BUCKET"]

    # Read only new files since last run (job bookmark)
    raw_dyf = glue_context.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={
            "paths": [f"s3://{lake}/raw/clickstream/"],
            "recurse": True,
            "groupFiles": "inPartition",
        },
        format="json",
        transformation_ctx="raw_clickstream_source",
    )

    df = raw_dyf.toDF()
    if df.rdd.isEmpty():
        print("No new data to process; exiting.")
        job.commit()
        return

    cleaned = dedupe(clean_clickstream(df))
    valid, invalid = split_valid_invalid(cleaned)

    # Quarantine invalid records for inspection — never silently drop
    invalid_count = invalid.count()
    if invalid_count > 0:
        print(f"Quarantining {invalid_count} invalid records")
        (
            invalid.write.mode("append")
            .format("json")
            .save(f"s3://{lake}/quarantine/clickstream/")
        )

    # Write curated Parquet, registering partitions in the catalog
    (
        valid.write.mode("append")
        .format("parquet")
        .partitionBy("dt")
        .option("compression", "snappy")
        .option("path", f"s3://{lake}/curated/clickstream_events/")
        .saveAsTable(f"{args['CURATED_DATABASE']}.clickstream_events")
    )

    print(f"Wrote {valid.count()} valid events to curated layer")
    job.commit()


if __name__ == "__main__":
    main()
