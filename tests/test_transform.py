import pytest
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

from src.transform import (
    casting, age_groups, calculate_revenue, value_tiers, extract_date, transform_data,
)

CURATED_INPUT_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("age", DoubleType(), True),
    StructField("quantity", DoubleType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("discount_pct", DoubleType(), True),
])


def _rows_df(spark, rows):
    return spark.createDataFrame(rows, schema=CURATED_INPUT_SCHEMA)


def test_casting_produces_integer_types(spark):
    df = _rows_df(spark, [("A", "2024-01-01", 30.0, 5.0, 10.0, 0.1)])
    result = casting(df)
    assert dict(result.dtypes)["quantity"] == "int"
    assert dict(result.dtypes)["age"] == "int"
    row = result.first()
    assert row.quantity == 5
    assert row.age == 30


@pytest.mark.parametrize("age,expected_group", [
    (10, "Minor"),
    (17, "Minor"),
    (18, "Adult"),
    (39, "Adult"),
    (40, "Senior"),
    (90, "Senior"),
])
def test_age_groups_boundaries(spark, age, expected_group):
    df = _rows_df(spark, [("A", "2024-01-01", float(age), 1.0, 1.0, 0.0)])
    df = casting(df)
    result = age_groups(df).first()
    assert result.age_group == expected_group


def test_age_groups_null_age_stays_unclassified(spark):
    df = _rows_df(spark, [("A", "2024-01-01", None, 1.0, 1.0, 0.0)])
    df = casting(df)
    result = age_groups(df).first()
    assert result.age_group is None


def test_calculate_revenue_formula(spark):
    df = _rows_df(spark, [("A", "2024-01-01", 30.0, 10.0, 100.0, 0.10)])
    result = calculate_revenue(df).first()
    # 100 * 10 * (1 - 0.10) = 900.0
    assert result.revenue == 900.0


def test_calculate_revenue_null_discount_defaults_to_zero(spark):
    df = _rows_df(spark, [("A", "2024-01-01", 30.0, 10.0, 100.0, None)])
    result = calculate_revenue(df).first()
    assert result.revenue == 1000.0


@pytest.mark.parametrize("revenue,expected_tier", [
    (500.0, "Low"),
    (999.99, "Low"),
    (1000.0, "Medium"),
    (4999.99, "Medium"),
    (5000.0, "High"),
    (10000.0, "High"),
])
def test_value_tiers_boundaries(spark, revenue, expected_tier):
    schema = StructType([StructField("revenue", DoubleType(), True)])
    df = spark.createDataFrame([(revenue,)], schema=schema)
    result = value_tiers(df).first()
    assert result.value_tier == expected_tier


def test_extract_date_pulls_month_and_year(spark):
    from pyspark.sql.types import DateType
    import datetime
    schema = StructType([StructField("order_date", DateType(), True)])
    df = spark.createDataFrame([(datetime.date(2023, 11, 5),)], schema=schema)
    result = extract_date(df).first()
    assert result.order_month == 11
    assert result.order_year == 2023


def test_transform_data_end_to_end_adds_expected_columns(spark):
    from pyspark.sql.types import DateType
    import datetime
    schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("order_date", DateType(), True),
        StructField("age", DoubleType(), True),
        StructField("quantity", DoubleType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("discount_pct", DoubleType(), True),
    ])
    df = spark.createDataFrame(
        [("A", datetime.date(2024, 3, 1), 25.0, 4.0, 50.0, 0.0)], schema=schema
    )
    result = transform_data(df).first()
    expected_new_cols = {
        "age_group", "revenue", "value_tier", "order_month", "order_year"
    }
    assert expected_new_cols.issubset(set(result.asDict().keys()))
    assert result.revenue == 200.0
    assert result.value_tier == "Low"
    assert result.age_group == "Adult"
    assert result.order_month == 3
    assert result.order_year == 2024
