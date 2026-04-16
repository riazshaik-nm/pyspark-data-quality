"""Unit tests for pyspark_dq checks."""

import pytest
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType,
)

from pyspark_dq import validate, Validator


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("pyspark-dq-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def orders_df(spark):
    now = datetime.now()
    data = [
        ("ORD-001", "C1", now - timedelta(hours=1), "shipped", 100.0),
        ("ORD-002", "C2", now - timedelta(hours=2), "pending", 200.0),
        ("ORD-003", "C1", now - timedelta(hours=3), "delivered", 50.0),
    ]
    schema = StructType([
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("order_date", TimestampType()),
        StructField("status", StringType()),
        StructField("total_amount", DoubleType()),
    ])
    return spark.createDataFrame(data, schema=schema)


@pytest.fixture
def orders_with_nulls(spark):
    now = datetime.now()
    data = [
        ("ORD-001", None, now, "shipped", 100.0),
        ("ORD-002", "C2", now, "pending", 200.0),
    ]
    schema = StructType([
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("order_date", TimestampType()),
        StructField("status", StringType()),
        StructField("total_amount", DoubleType()),
    ])
    return spark.createDataFrame(data, schema=schema)


class TestNotNull:
    def test_passes_when_no_nulls(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "not_null", "columns": ["order_id", "customer_id"]}
        ]}]}
        report = validate(orders_df, rules)
        assert report.success

    def test_fails_when_nulls_exist(self, orders_with_nulls):
        rules = {"validations": [{"checks": [
            {"type": "not_null", "columns": ["customer_id"]}
        ]}]}
        report = validate(orders_with_nulls, rules)
        assert not report.success
        assert report.failed == 1


class TestUnique:
    def test_passes_for_unique_column(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "unique", "column": "order_id"}
        ]}]}
        report = validate(orders_df, rules)
        assert report.success

    def test_fails_for_duplicate_column(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "unique", "column": "customer_id"}
        ]}]}
        report = validate(orders_df, rules)
        assert not report.success


class TestAcceptedValues:
    def test_passes_for_valid_values(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "accepted_values", "column": "status",
             "values": ["shipped", "pending", "delivered", "cancelled"]}
        ]}]}
        report = validate(orders_df, rules)
        assert report.success

    def test_fails_for_unexpected_value(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "accepted_values", "column": "status",
             "values": ["shipped", "pending"]}
        ]}]}
        report = validate(orders_df, rules)
        assert not report.success


class TestMinValue:
    def test_passes_when_above_threshold(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "min_value", "column": "total_amount", "value": 0}
        ]}]}
        report = validate(orders_df, rules)
        assert report.success

    def test_fails_when_below_threshold(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "min_value", "column": "total_amount", "value": 75}
        ]}]}
        report = validate(orders_df, rules)
        assert not report.success


class TestMaxValue:
    def test_passes_when_below_threshold(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "max_value", "column": "total_amount", "value": 500}
        ]}]}
        report = validate(orders_df, rules)
        assert report.success

    def test_fails_when_above_threshold(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "max_value", "column": "total_amount", "value": 150}
        ]}]}
        report = validate(orders_df, rules)
        assert not report.success


class TestRowCount:
    def test_passes_within_range(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "row_count", "min": 1, "max": 100}
        ]}]}
        report = validate(orders_df, rules)
        assert report.success

    def test_fails_below_minimum(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "row_count", "min": 10}
        ]}]}
        report = validate(orders_df, rules)
        assert not report.success


class TestRegexMatch:
    def test_passes_for_matching_pattern(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "regex_match", "column": "order_id", "pattern": "^ORD-\\d+$"}
        ]}]}
        report = validate(orders_df, rules)
        assert report.success

    def test_fails_for_non_matching_pattern(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "regex_match", "column": "order_id", "pattern": "^INV-\\d+$"}
        ]}]}
        report = validate(orders_df, rules)
        assert not report.success


class TestFreshness:
    def test_passes_when_recent(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "freshness", "column": "order_date", "max_hours": 24}
        ]}]}
        report = validate(orders_df, rules)
        assert report.success

    def test_fails_when_stale(self, orders_df):
        rules = {"validations": [{"checks": [
            {"type": "freshness", "column": "order_date", "max_hours": 0.01}
        ]}]}
        report = validate(orders_df, rules)
        assert not report.success


class TestReferentialIntegrity:
    def test_passes_when_all_keys_exist(self, spark, orders_df):
        items = spark.createDataFrame(
            [("ORD-001", 1), ("ORD-002", 2)],
            schema=StructType([
                StructField("order_id", StringType()),
                StructField("qty", IntegerType()),
            ]),
        )
        rules = {"validations": [{"checks": [
            {"type": "referential_integrity", "column": "order_id",
             "reference_table": "orders", "reference_column": "order_id"}
        ]}]}
        report = validate(items, rules, ref_dataframes={"orders": orders_df})
        assert report.success

    def test_fails_with_orphan_keys(self, spark, orders_df):
        items = spark.createDataFrame(
            [("ORD-001", 1), ("ORD-999", 2)],
            schema=StructType([
                StructField("order_id", StringType()),
                StructField("qty", IntegerType()),
            ]),
        )
        rules = {"validations": [{"checks": [
            {"type": "referential_integrity", "column": "order_id",
             "reference_table": "orders", "reference_column": "order_id"}
        ]}]}
        report = validate(items, rules, ref_dataframes={"orders": orders_df})
        assert not report.success


class TestDistributionalDrift:
    def test_passes_within_tolerance(self, spark):
        df = spark.createDataFrame(
            [(100.0,), (110.0,), (90.0,), (105.0,), (95.0,)],
            schema=StructType([StructField("val", DoubleType())]),
        )
        rules = {"validations": [{"checks": [
            {"type": "distributional_drift", "column": "val",
             "expected_mean": 100, "tolerance": 0.15}
        ]}]}
        report = validate(df, rules)
        assert report.success

    def test_fails_with_large_drift(self, spark):
        df = spark.createDataFrame(
            [(500.0,), (510.0,), (490.0,)],
            schema=StructType([StructField("val", DoubleType())]),
        )
        rules = {"validations": [{"checks": [
            {"type": "distributional_drift", "column": "val",
             "expected_mean": 100, "tolerance": 0.1}
        ]}]}
        report = validate(df, rules)
        assert not report.success


class TestReportOutput:
    def test_to_json_is_valid(self, orders_df):
        import json
        rules = {"validations": [{"checks": [
            {"type": "row_count", "min": 1},
            {"type": "not_null", "columns": ["order_id"]},
        ]}]}
        report = validate(orders_df, rules)
        parsed = json.loads(report.to_json())
        assert parsed["summary"]["success"] is True
        assert len(parsed["results"]) == 2

    def test_raise_on_fail(self, orders_with_nulls):
        rules = {"validations": [{"checks": [
            {"type": "not_null", "columns": ["customer_id"]}
        ]}]}
        report = validate(orders_with_nulls, rules)
        with pytest.raises(AssertionError):
            report.raise_on_fail()

    def test_summary_runs_without_error(self, orders_df, capsys):
        rules = {"validations": [{"checks": [
            {"type": "row_count", "min": 1},
        ]}]}
        report = validate(orders_df, rules)
        report.summary()
        captured = capsys.readouterr()
        assert "PASS" in captured.out
