"""Unit tests for src/aggregate.py - exact-value checks against a small,
fully known transformed dataset."""

import pytest
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, BooleanType, IntegerType
)

from src.aggregate import (
    total_revenue, revenue_by_region, revenue_by_category,
    top_products_by_quantity, top_products_by_revenue,
    least_selling_by_quantity, least_selling_by_revenue,
    monthly_revenue, return_rate, unique_customers_by_region,
)

SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("region", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("revenue", DoubleType(), True),
    StructField("order_year", IntegerType(), True),
    StructField("order_month", IntegerType(), True),
    StructField("return_flag", BooleanType(), True),
])

ROWS = [
    ("O1", "C1", "West",  "Electronics", "Charger", 10, 50.0, 500.0, 2024, 1, False),
    ("O2", "C1", "West",  "Electronics", "Charger", 5,  50.0, 250.0, 2024, 2, True),
    ("O3", "C2", "East",  "Groceries",   "Rice",    20, 10.0, 200.0, 2024, 1, False),
    ("O4", "C3", "East",  "Groceries",   "Sugar",   2,  15.0, 30.0,  2024, 2, False),
    ("O5", "C4", "West",  "Beauty",      "Lotion",  1,  100.0, 100.0, 2023, 12, True),
]


@pytest.fixture
def sales_df(spark):
    return spark.createDataFrame(ROWS, schema=SCHEMA)


def test_total_revenue(sales_df):
    result = total_revenue(sales_df).first()
    assert result.total_revenue == pytest.approx(1080.0)


def test_revenue_by_region_sorted_desc(sales_df):
    rows = revenue_by_region(sales_df).collect()
    regions = [r.region for r in rows]
    assert regions[0] == "West"  
    totals = {r.region: r.total_revenue for r in rows}
    assert totals["West"] == pytest.approx(850.0)
    assert totals["East"] == pytest.approx(230.0)
    orders = {r.region: r.total_orders for r in rows}
    assert orders["West"] == 3
    assert orders["East"] == 2


def test_revenue_by_category_sorted_desc(sales_df):
    rows = revenue_by_category(sales_df).collect()
    assert rows[0].product_category == "Electronics"
    assert rows[0].total_revenue == pytest.approx(750.0)


def test_top_products_by_quantity(sales_df):
    rows = top_products_by_quantity(sales_df, n=2).collect()
    top = {r.product_name: r.total_quantity for r in rows}
    assert top["Rice"] == 20
    assert list(top.keys())[0] == "Rice"


def test_top_products_by_revenue(sales_df):
    rows = top_products_by_revenue(sales_df, n=1).collect()
    assert rows[0].product_name == "Charger"
    assert rows[0].total_revenue == pytest.approx(750.0)


def test_least_selling_by_quantity(sales_df):
    rows = least_selling_by_quantity(sales_df, n=1).collect()
    assert rows[0].product_name == "Lotion"
    assert rows[0].total_quantity == 1


def test_least_selling_by_revenue(sales_df):
    rows = least_selling_by_revenue(sales_df, n=1).collect()
    assert rows[0].product_name == "Sugar"
    assert rows[0].total_revenue == pytest.approx(30.0)


def test_monthly_revenue_ordered_chronologically(sales_df):
    rows = monthly_revenue(sales_df).collect()
    ordered = [(r.order_year, r.order_month) for r in rows]
    assert ordered == sorted(ordered)
    first = rows[0]
    assert (first.order_year, first.order_month) == (2023, 12)


def test_return_rate_counts_by_flag(sales_df):
    rows = {r.return_flag: r.num_orders for r in return_rate(sales_df).collect()}
    assert rows[True] == 2
    assert rows[False] == 3


def test_unique_customers_by_region(sales_df):
    rows = {r.region: r.unique_customers for r in unique_customers_by_region(sales_df).collect()}
    assert rows["West"] == 2 
    assert rows["East"] == 2  
