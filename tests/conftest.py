# Shared fixtures for the retail-sales-pipeline test suite.

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, BooleanType
)


@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("pytest-retail-sales-pipeline")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()

RAW_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("customer_name", StringType(), True),
    StructField("age", DoubleType(), True),
    StructField("gender", StringType(), True),
    StructField("region", StringType(), True),
    StructField("city", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("quantity", DoubleType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("discount_pct", DoubleType(), True),
    StructField("sales_amount", DoubleType(), True),
    StructField("profit", DoubleType(), True),
    StructField("shipping_cost", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("customer_satisfaction", DoubleType(), True),
    StructField("return_flag", BooleanType(), True),
    StructField("order_status", StringType(), True),
    StructField("days_to_ship", DoubleType(), True),
])


@pytest.fixture
def dirty_sales_rows():
    """Row tuples matching RAW_SCHEMA, covering the real dataset's known
    dirty patterns: a fully-null row, a duplicate order_id, mixed-case
    gender spellings, five different date formats, an out-of-range age,
    a null age, a null quantity, a quantity sentinel placeholder (999),
    and a null discount_pct."""
    return [
        ("ORD-0001", "2024-08-15", "CUST-1", "Aarav Mehta", 39.0, "Other",
         "central", "raipur", "groceries", "Sugar", 8.0, 346.32, 0.10,
         2493.5, 200.0, 56.04, "Debit Card", 4.0, False, "Delivered", 7.0),
        ("ORD-0002", "2022-08-16", "CUST-2", "Sanjay Verma", 28.0, "MALE",
         "West", "Mumbai", "Beauty", "Sunscreen", 8.0, 858.66, 0.08,
         9147.31, 5355.56, 64.49, "Debit Card", 5.0, False, "Delivered", 2.0),
        ("ORD-0002", "2022-08-16", "CUST-2", "Sanjay Verma", 28.0, "male",
         "West", "Mumbai", "Beauty", "Sunscreen", 8.0, 858.66, 0.08,
         9147.31, 5355.56, 64.49, "Debit Card", 5.0, False, "Delivered", 2.0),
        ("ORD-0003", "08/09/2023", "CUST-3", "Priya Nair", 45.0, "f",
         "East", "Kolkata", "Electronics", "Charger", 2.0, 499.0, 0.0,
         998.0, 100.0, 20.0, "UPI", 3.0, True, "Returned", 4.0),
        ("ORD-0004", "09-08-2023", "CUST-4", "Rohan Das", 150.0, "F",
         "North", "Delhi", "Apparel", "Jacket", 1.0, 1200.0, 0.15,
         1020.0, 300.0, 40.0, "Credit Card", 2.0, False, "Delivered", 5.0),
        ("ORD-0005", "2023/09/08", "CUST-5", "Meera Iyer", -5.0, "m",
         "South", "Chennai", "Groceries", "Rice", 3.0, 60.0, None,
         180.0, 20.0, 10.0, "Cash", None, False, "Delivered", 3.0),
        ("ORD-0006", None, "CUST-6", "Kabir Shah", None, "female",
         "West", "Pune", "Beauty", "Lotion", None, 250.0, 0.05,
         237.5, 30.0, 15.0, "UPI", None, False, "Delivered", None),
        ("ORD-0007", "2023-09-10", "CUST-7", "Anaya Gupta", 32.0, "Female",
         "Central", "Bhopal", "Electronics", "Mouse", 999.0, 499.0, 0.0,
         None, None, None, "Debit Card", None, None, None, None),
        (None, None, None, None, None, None, None, None, None, None,
         None, None, None, None, None, None, None, None, None, None, None),
    ]


@pytest.fixture
def dirty_sales_df(spark, dirty_sales_rows):
    return spark.createDataFrame(dirty_sales_rows, schema=RAW_SCHEMA)
