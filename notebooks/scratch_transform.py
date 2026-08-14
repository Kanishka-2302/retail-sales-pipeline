from src.extract import get_spark_session, extract
from src.clean import clean_data
from src.transform import age_groups, calculate_revenue, value_tiers    

spark = get_spark_session()
df = extract(spark)
df_clean = clean_data(df)
df_clean.show(5)

df_step6 = age_groups(df_clean)
df_rev = calculate_revenue(df_step6)
df_step7 = value_tiers(df_rev)

#counting age groups
df_step7.groupBy("age_group").count().show()

#counting value tiers
df_step7.groupBy("value_tier").count().show()

df_step7.select("age", "age_group").show(20)

df_step7.select("revenue", "value_tier").show(20)

df_rev.select("product_name", "quantity", "revenue").show(50)

# %% Check date extraction
from src.transform import extract_date  
df_dates = extract_date(df_step7)
df_dates.select("order_date", "order_month", "order_year").show(10)


