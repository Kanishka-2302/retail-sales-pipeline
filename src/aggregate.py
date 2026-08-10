from pyspark.sql.functions import col, sum as spark_sum, avg as spark_avg, count as spark_count, when, countDistinct

def total_revenue(df):
    return df.agg(spark_sum("revenue").alias("total_revenue"))

#Revenue broken down by region, highest first
def revenue_by_region(df):
    return df.groupBy("region").agg(
        spark_sum("revenue").alias("total_revenue"),
        spark_count("order_id").alias("total_orders")
    ).orderBy(col("total_revenue").desc())

def revenue_by_category(df):
    return df.groupBy("product_category").agg(
        spark_sum("revenue").alias("total_revenue"),
        spark_count("order_id").alias("total_orders")
    ).orderBy(col("total_revenue").desc())

#Top n products by total units sold.
def top_products_by_quantity(df, n=10):
    return df.groupBy("product_name").agg(
        spark_sum("quantity").alias("total_quantity")
    ).orderBy(col("total_quantity").desc()).limit(n)

#Top n products by total revenue generated.
def top_products_by_revenue(df, n=10):
    return df.groupBy("product_name").agg(
        spark_sum("revenue").alias("total_revenue")
    ).orderBy(col("total_revenue").desc()).limit(n)

#Least selling n products by total units sold.
def least_selling_by_quantity(df, n=10):
    return df.groupBy("product_name").agg(
        spark_sum("quantity").alias("total_quantity"),
        spark_avg("unit_price").alias("unit_price")
    ).orderBy(col("total_quantity").asc()).limit(n)

#Least selling n products by total revenue generated.
def least_selling_by_revenue(df, n=10):
    return df.groupBy("product_name").agg(
        spark_sum("revenue").alias("total_revenue"),
        spark_avg("unit_price").alias("unit_price")
    ).orderBy(col("total_revenue").asc()).limit(n)

#Revenue trend by year/month 
def monthly_revenue(df):
    return df.groupBy("order_year", "order_month").agg(
        spark_sum("revenue").alias("monthly_revenue")
    ).orderBy("order_year", "order_month")

#Order counts broken down by return_flag, for a return-rate KPI.
def return_rate(df):
    return df.groupBy("return_flag").agg(
        spark_count("order_id").alias("num_orders")
    )

#Distinct customer count per region — different from num_orders since one customer can place multiple orders.
def unique_customers_by_region(df):
    return df.groupBy("region").agg(
        countDistinct("customer_id").alias("unique_customers")
    )

def aggregate_data(df):
    df_total_revenue = total_revenue(df)
    df_revenue_by_region = revenue_by_region(df)
    df_revenue_by_category = revenue_by_category(df)
    df_top_products_by_quantity = top_products_by_quantity(df)
    df_top_products_by_revenue = top_products_by_revenue(df)
    df_monthly_revenue = monthly_revenue(df)
    df_return_rate = return_rate(df)
    df_least_selling_by_quantity = least_selling_by_quantity(df)
    df_least_selling_by_revenue = least_selling_by_revenue(df)
    df_unique_customers_by_region = unique_customers_by_region(df)

    return {
        "total_revenue": df_total_revenue,
        "revenue_by_region": df_revenue_by_region,
        "top_products_by_quantity": df_top_products_by_quantity,
        "top_products_by_revenue": df_top_products_by_revenue,
        "monthly_revenue": df_monthly_revenue,
        "return_rate": df_return_rate,
        "unique_customers_by_region": df_unique_customers_by_region,
        "revenue_by_category": df_revenue_by_category
    }