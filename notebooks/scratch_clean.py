from pyspark.sql.functions import col

from src.extract import get_spark_session, extract
from src.clean import drop_missing_ids, standardize_categorical_columns, standardize_date, standardize_gender
from src.transform import age_groups, value_tiers, casting, calculate_revenue
 
spark = get_spark_session()
df = extract(spark)


df.printSchema()

df.show(5)
print("Row count:", df.count())

print("---------------------------------------------------------------")

print("Columns:", df.columns)

print("---------------------------------------------------------------")

print("Data types:", df.dtypes)

print("---------------------------------------------------------------")
 
df_step1 = drop_missing_ids(df)
print("Before:", df.count(), "After:", df_step1.count())

df_step2 = standardize_date(df_step1)
print("Before:")
df_step1.select("order_date").show(10)

print("After:")
df_step2.select("order_date").show(10)

df_step3 = standardize_gender(df_step2) 
df_step3.select("gender").show(10)

print(df.filter(col("quantity").isNull()).count())
df_step4 = df_step3.na.drop(subset=["quantity"])
print("After dropping null quantities:", df_step4.filter(col("quantity").isNull()).count())

df_step4.select("quantity", "unit_price", "sales_amount").show(50)

# %% Get the 95th percentile threshold for unit_price
threshold = df.approxQuantile("unit_price", [0.95], 0.01)[0]
print("95th percentile unit_price:", threshold)

# %% Filter and show products/categories above that threshold
df.filter(col("unit_price") > threshold) \
  .select("product_name", "product_category", "unit_price") \
  .orderBy(col("unit_price").desc()) \
  .show(50, truncate=False)

df.filter(col("unit_price") > threshold) \
  .withColumn("profit_margin", col("profit") / (col("unit_price") * col("quantity"))) \
  .select("product_name", "unit_price", "profit_margin") \
  .show(20, truncate=False)

# %% Confirm the NULL margin row is a quantity=0 case, not a real problem
df.filter((col("product_name") == "Smartwatch") & (col("unit_price") == 59036.18)) \
  .select("product_name", "unit_price", "quantity", "profit") \
  .show()

# %% Check product names for quantity == 999
df.filter(col("quantity") == 999) \
  .select("product_name", "product_category", "quantity", "unit_price") \
  .show(50, truncate=False)

df_step5 = df_step4.filter(col("quantity") != 999)
df_step5.filter(col("quantity") == 999) \
  .select("product_name", "product_category", "quantity", "unit_price") \
  .show()

#Checking the products with unit_price greater than 20000 and grouping them by product_category to see the count of such products in each category, ordered by count in descending order.
df.filter(col("unit_price") > 20000).groupBy("product_category", "product_name").count().orderBy(col("count").desc()).show()

df.select("region").distinct().show()


