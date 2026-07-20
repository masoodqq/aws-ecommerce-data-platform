"""Unit tests for the pure transform functions using local PySpark.

Run:  pytest tests/ -v
Requires: pip install pyspark pytest
"""

import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).parent.parent / "batch"))

from emr_daily_aggregations import category_revenue, product_metrics  # noqa: E402
from glue_raw_to_curated import clean_clickstream, dedupe, split_valid_invalid  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("unit-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def _click(spark, rows):
    return spark.createDataFrame(
        rows,
        "event_id string, event_type string, event_timestamp string, user_id string, "
        "session_id string, product_id string, category string, price double, quantity int",
    )


class TestCleanClickstream:
    def test_derives_partition_and_timestamp(self, spark):
        df = _click(
            spark,
            [("e1", "page_view", "2026-07-19T10:30:00+00:00", "U-1", "s1", "P-1", "books", 18.99, 0)],
        )
        result = clean_clickstream(df).withColumn(
            "ts_str", F.date_format("event_ts", "yyyy-MM-dd HH:mm")
        )
        out = result.collect()[0]
        assert out["dt"] == "2026-07-19"
        assert out["ts_str"] == "2026-07-19 10:30"  # rendered in UTC session tz

    def test_normalizes_event_type(self, spark):
        df = _click(
            spark,
            [("e1", "  Page_View ", "2026-07-19T10:30:00+00:00", "U-1", "s1", "P-1", "books", 18.99, 0)],
        )
        assert clean_clickstream(df).collect()[0]["event_type"] == "page_view"


class TestValidation:
    def test_splits_invalid_event_type_and_negative_price(self, spark):
        df = clean_clickstream(
            _click(
                spark,
                [
                    ("e1", "page_view", "2026-07-19T10:00:00+00:00", "U-1", "s1", "P-1", "books", 18.99, 0),
                    ("e2", "bogus_type", "2026-07-19T10:00:00+00:00", "U-1", "s1", "P-1", "books", 18.99, 0),
                    ("e3", "checkout", "2026-07-19T10:00:00+00:00", "U-1", "s1", "P-1", "books", -5.0, 1),
                ],
            )
        )
        valid, invalid = split_valid_invalid(df)
        assert valid.count() == 1
        assert invalid.count() == 2

    def test_dedupe_on_event_id(self, spark):
        df = _click(
            spark,
            [
                ("e1", "page_view", "2026-07-19T10:00:00+00:00", "U-1", "s1", "P-1", "books", 18.99, 0),
                ("e1", "page_view", "2026-07-19T10:00:00+00:00", "U-1", "s1", "P-1", "books", 18.99, 0),
            ],
        )
        assert dedupe(df).count() == 1


class TestAggregations:
    def _orders(self, spark, rows):
        return spark.createDataFrame(
            rows,
            "order_id string, dt string, user_id string, status string, product_id string, "
            "category string, quantity int, line_amount double",
        )

    def test_product_metrics_conversion(self, spark):
        clicks = clean_clickstream(
            _click(
                spark,
                [
                    ("e1", "page_view", "2026-07-19T10:00:00+00:00", "U-1", "s1", "P-1", "books", 18.99, 0),
                    ("e2", "page_view", "2026-07-19T11:00:00+00:00", "U-2", "s2", "P-1", "books", 18.99, 0),
                    ("e3", "add_to_cart", "2026-07-19T11:05:00+00:00", "U-2", "s2", "P-1", "books", 18.99, 1),
                ],
            )
        )
        orders = self._orders(
            spark, [("O-1", "2026-07-19", "U-2", "placed", "P-1", "books", 1, 18.99)]
        )
        row = product_metrics(clicks, orders).collect()[0]
        assert row["views"] == 2
        assert row["cart_adds"] == 1
        assert row["orders"] == 1
        assert row["view_to_order_rate"] == 0.5

    def test_category_revenue_excludes_cancelled(self, spark):
        orders = self._orders(
            spark,
            [
                ("O-1", "2026-07-19", "U-1", "placed", "P-1", "books", 2, 37.98),
                ("O-2", "2026-07-19", "U-2", "cancelled", "P-1", "books", 1, 18.99),
            ],
        )
        row = category_revenue(orders).collect()[0]
        assert row["revenue"] == 37.98
        assert row["orders"] == 1
