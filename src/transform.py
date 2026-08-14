from pyspark.sql.functions import col, when, coalesce, lit
from pyspark.sql.functions import round as spark_round

def casting(df):
    df = df.withColumn("quantity", col("quantity").cast("int"))
    df = df.withColumn("age", col("age").cast("int"))
    return df

def age_groups(df):
    df = df.withColumn(
        "age_group",
        when(col("age").isNull(), None)
        .when(col("age") < 18, "Minor")
        .when((col("age") >= 18) & (col("age") < 40), "Adult")
        .otherwise("Senior")
    )
    return df

def calculate_revenue(df):
    discount = coalesce(col("discount_pct"), lit(0))
    return df.withColumn("revenue", spark_round(col("unit_price") * col("quantity") * (1 - discount), 2))

def value_tiers(df):
    df = df.withColumn(
        "value_tier",
        when(col("revenue") >= 5000, "High")
        .when((col("revenue") >= 1000) & (col("revenue") < 5000), "Medium")
        .otherwise("Low")
    )
    return df

from pyspark.sql.functions import month, year, dayofweek

def extract_date(df):
    df = df.withColumn("order_month", month(col("order_date")))
    df = df.withColumn("order_year", year(col("order_date")))
    return df

def transform_data(df):
    df = casting(df)
    df = age_groups(df)
    df = calculate_revenue(df)
    df = value_tiers(df)
    df = extract_date(df)
    return df

