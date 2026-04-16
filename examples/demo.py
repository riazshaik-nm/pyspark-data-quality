"""Quick demo showing pyspark-data-quality in action."""

from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType,
)

from pyspark_dq import validate, Validator

spark = SparkSession.builder.master("local[*]").appName("dq-demo").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ── Sample data ──────────────────────────────────────────────────────────────

now = datetime.now()

orders_data = [
    ("ORD-000001", "C001", now - timedelta(hours=2), "shipped", 120.50),
    ("ORD-000002", "C002", now - timedelta(hours=5), "pending", 45.00),
    ("ORD-000003", "C001", now - timedelta(hours=12), "delivered", 310.00),
    ("ORD-000004", "C003", now - timedelta(days=1), "cancelled", 0.0),
    ("ORD-000005", None, now - timedelta(hours=1), "shipped", 85.25),  # null customer_id
]
orders_schema = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("order_date", TimestampType()),
    StructField("status", StringType()),
    StructField("total_amount", DoubleType()),
])
orders_df = spark.createDataFrame(orders_data, schema=orders_schema)

customers_data = [
    ("C001", "alice@example.com", 520.0),
    ("C002", "bob@example.com", 340.0),
    ("C003", "carol@example.com", 680.0),
]
customers_schema = StructType([
    StructField("customer_id", StringType()),
    StructField("email", StringType()),
    StructField("lifetime_value", DoubleType()),
])
customers_df = spark.createDataFrame(customers_data, schema=customers_schema)

order_items_data = [
    ("ORD-000001", 2),
    ("ORD-000002", 1),
    ("ORD-000099", 3),  # orphan — doesn't exist in orders
]
order_items_schema = StructType([
    StructField("order_id", StringType()),
    StructField("quantity", IntegerType()),
])
order_items_df = spark.createDataFrame(order_items_data, schema=order_items_schema)

# ── Run validation ───────────────────────────────────────────────────────────

v = Validator(rules="examples/sample_rules.yaml")
v.add_dataframe("orders", orders_df)
v.add_dataframe("customers", customers_df)
v.add_dataframe("order_items", order_items_df)

report = v.run()
report.summary()

# ── Quick single-table usage ─────────────────────────────────────────────────

quick_rules = {
    "validations": [
        {
            "checks": [
                {"type": "row_count", "min": 1},
                {"type": "not_null", "columns": ["order_id"]},
            ]
        }
    ]
}
quick_report = validate(orders_df, quick_rules)
quick_report.summary()

spark.stop()
