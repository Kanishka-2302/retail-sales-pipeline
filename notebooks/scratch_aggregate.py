from src.extract import get_spark_session, extract
from src.clean import clean_data
from src.transform import transform_data

spark = get_spark_session()
df = extract(spark)
df_clean = clean_data(df)
df_transformed = transform_data(df_clean)
df_transformed.show(5)

# scratch_aggregate.py, after line 9

# %% Write cleaned and curated datasets to disk
from src.config import CLEANED_DATA_PATH, CURATED_DATA_PATH

df_clean.write.parquet(CLEANED_DATA_PATH, mode="overwrite")
df_transformed.write.parquet(CURATED_DATA_PATH, mode="overwrite")

# %% Check: total_revenue
from src.aggregate import total_revenue
total_revenue(df_transformed).show()

# %% Check: revenue_by_region
from src.aggregate import revenue_by_region
revenue_by_region(df_transformed).show()


# %% Check: top_products_by_quantity / top_products_by_revenue
from src.aggregate import top_products_by_quantity, top_products_by_revenue
top_products_by_quantity(df_transformed).show(truncate=False)
top_products_by_revenue(df_transformed).show(truncate=False)

# %% Check: monthly_revenue
from src.aggregate import monthly_revenue
monthly_revenue(df_transformed).show(30)

# %% Check: return_rate
from src.aggregate import return_rate
return_rate(df_transformed).show()

from pyspark.sql.functions import sum as spark_sum
from src.aggregate import total_revenue, revenue_by_region

print("Overall:", total_revenue(df_transformed).collect()[0]["total_revenue"])
print("Sum of regions:", revenue_by_region(df_transformed).agg(spark_sum("total_revenue")).collect()[0][0])

from src.aggregate import least_selling_by_quantity, least_selling_by_revenue
least_selling_by_quantity(df_transformed).select("product_name", "total_quantity", "unit_price").show(truncate=False)
least_selling_by_revenue(df_transformed).select("product_name", "total_revenue", "unit_price").show(truncate=False)

