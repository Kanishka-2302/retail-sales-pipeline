from pyspark.sql.functions import col, when, trim, initcap, try_to_date, coalesce
from src.config import settings

def drop_missing_ids(df):
    return df.na.drop(subset=["order_id"])

def standardize_categorical_columns(df):
    categorical_cols = ["gender", "region", "city", "product_category", "order_status"]
    for column in categorical_cols:
        if column in df.columns:
            df = df.withColumn(column, initcap(trim(col(column))))
    return df

def standardize_date(df, column="order_date"):
    return df.withColumn(
        column,
        coalesce(
            try_to_date(col(column), "yyyy-MM-dd"),
            try_to_date(col(column), "MM/dd/yyyy"),
            try_to_date(col(column), "dd-MM-yyyy"),
            try_to_date(col(column), "dd/MM/yyyy"),
            try_to_date(col(column), "MM-dd-yyyy"),
        )
    )

def standardize_gender(df, column="gender"):
    return df.withColumn(
        column,
        when(col(column).isin("M", "Male", "MALE", "male"), "Male")
        .when(col(column).isin("F", "Female", "FEMALE", "female"), "Female")
        .otherwise(col(column))
    )

def check_age(df, column="age"):
    return df.withColumn(
        column,
        when((col(column) < 0) | (col(column) > 100), None).otherwise(col(column))
    )

def drop_duplicate_order_ids(df):
    return df.dropDuplicates(["order_id"])

def drop_missing_quantities(df, column="quantity"):
    return df.na.drop(subset=[column])

def drop_quantity_placeholder(df):
    return df.filter(col("quantity") != settings.quantity_placeholder_value)

def clean_data(df):
    df = drop_missing_ids(df)
    df = drop_duplicate_order_ids(df)
    df = standardize_categorical_columns(df)
    df = standardize_date(df)
    df = standardize_gender(df)
    df = check_age(df)
    df = drop_missing_quantities(df)
    df = drop_quantity_placeholder(df)
    return df



