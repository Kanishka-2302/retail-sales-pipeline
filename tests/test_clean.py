import pytest

from src.clean import (
    drop_missing_ids,
    standardize_categorical_columns,
    standardize_date,
    standardize_gender,
    check_age,
    drop_missing_quantities,
    drop_quantity_placeholder,
    clean_data,
)

def test_drop_missing_ids(spark):
    df = spark.createDataFrame(
        [("ORD-1", 10), ("ORD-2", 20), (None, 30)],
        ["order_id", "quantity"],
    )
    result = drop_missing_ids(df)

    assert result.count() == 2
    assert result.filter(result.order_id.isNull()).count() == 0


def test_standardize_categorical_columns(spark):
    df = spark.createDataFrame(
        [(" south  ",), ("SOUTH",), ("South",)],
        ["region"],
    )

    result = standardize_categorical_columns(df)
    values = [r.region for r in result.collect()]
    assert values == ["South", "South", "South"]


def test_standardize_categorical_columns_skips_missing_column(spark):
    df = spark.createDataFrame([("north",)], ["region"])

    result = standardize_categorical_columns(df)  
    assert result.first().region == "North"

import datetime

@pytest.mark.parametrize("raw_date,expected", [
    ("2024-01-15", datetime.date(2024, 1, 15)),   
    ("03/25/2024", datetime.date(2024, 3, 25)),   
    ("25-03-2024", datetime.date(2024, 3, 25)),   
])
def test_standardize_date_parses_supported_formats(spark, raw_date, expected):
    df = spark.createDataFrame([(raw_date,)], ["order_date"])
    result = standardize_date(df).first()
    assert result.order_date == expected


def test_standardize_date_null_input_stays_null(spark):
    df = spark.createDataFrame([(None,)], schema="order_date STRING")
    result = standardize_date(df).first()
    assert result.order_date is None


def test_standardize_date_unsupported_format_becomes_null(spark):
    df = spark.createDataFrame([("2023/09/08",)], schema="order_date STRING")
    result = standardize_date(df).first()
    assert result.order_date is None


@pytest.mark.parametrize("raw_gender,expected", [
    ("M", "Male"), ("Male", "Male"), ("MALE", "Male"), ("male", "Male"),
    ("F", "Female"), ("Female", "Female"), ("FEMALE", "Female"), ("female", "Female"),
])
def test_standardize_gender_recognizes_exact_tokens(spark, raw_gender, expected):
    df = spark.createDataFrame([(raw_gender,)], ["gender"])
    result = standardize_gender(df).first()
    assert result.gender == expected


@pytest.mark.parametrize("raw_gender", ["Other", "m", "f", "unknown"])
def test_standardize_gender_leaves_unrecognized_values_untouched(spark, raw_gender):
    df = spark.createDataFrame([(raw_gender,)], ["gender"])
    result = standardize_gender(df).first()
    assert result.gender == raw_gender

@pytest.mark.parametrize("age,expected", [
    (-1, None),    
    (0, 0),        
    (100, 100),    
    (101, None),   
    (35, 35),      
])
def test_check_age_range_boundaries(spark, age, expected):
    df = spark.createDataFrame([(age,)], ["age"])
    result = check_age(df).first()
    assert result.age == expected


def test_check_age_null_input_stays_null(spark):
    df = spark.createDataFrame([(None,)], schema="age DOUBLE")
    result = check_age(df).first()
    assert result.age is None

def test_drop_missing_quantities(spark):
    df = spark.createDataFrame(
        [("A", 5), ("B", None), ("C", 10)],
        ["order_id", "quantity"],
    )
    result = drop_missing_quantities(df)
    assert result.count() == 2
    assert result.filter(result.quantity.isNull()).count() == 0

def test_drop_quantity_placeholder(spark):
    from src.config import settings
    placeholder = settings.quantity_placeholder_value

    df = spark.createDataFrame(
        [("A", placeholder), ("B", 5)],
        ["order_id", "quantity"],
    )
    result = drop_quantity_placeholder(df)

    assert result.count() == 1
    assert result.first().order_id == "B"

def test_clean_data_end_to_end(spark):
    from src.config import settings

    df = spark.createDataFrame(
        [
            ("ORD-1", "2024-01-15", 35.0, "MALE", "  south ", 10.0),
            ("ORD-2", "25-03-2024", 150.0, "f", "north", 5.0),   
            ("ORD-3", "2024-02-01", 40.0, "Female", "east", None),  
            ("ORD-4", "2024-02-01", 30.0, "Male", "west", float(settings.quantity_placeholder_value)),  
            (None, "2024-02-01", 25.0, "Male", "west", 3.0),  
        ],
        ["order_id", "order_date", "age", "gender", "region", "quantity"],
    )

    result = clean_data(df)
    rows = {r.order_id: r for r in result.collect()}

    assert set(rows.keys()) == {"ORD-1", "ORD-2"}
    assert rows["ORD-1"].region == "South"
    assert rows["ORD-1"].gender == "Male"
    assert rows["ORD-2"].gender == "Female"
    assert rows["ORD-2"].age is None


def test_clean_data_deduplicates_order_ids(spark):
    df = spark.createDataFrame(
        [
            ("ORD-1", "2024-01-15", 35.0, "MALE", "south", 10.0),
            ("ORD-1", "2024-01-15", 35.0, "male", "south", 10.0),
            ("ORD-2", "2024-01-15", 40.0, "Female", "east", 5.0),
        ],
        ["order_id", "order_date", "age", "gender", "region", "quantity"],
    )

    result = clean_data(df)

    assert result.count() == 2
    assert result.filter(result.order_id == "ORD-1").count() == 1
