from src.extract import get_spark_session, extract
from src.clean import clean_data
from src.transform import transform_data
from src.aggregate import (
    least_selling_by_quantity, least_selling_by_revenue, total_revenue, revenue_by_region, revenue_by_category,
    top_products_by_quantity, top_products_by_revenue,
    monthly_revenue, return_rate
)
from src.load import load_to_postgres
from src.config import CLEANED_DATA_PATH, CURATED_DATA_PATH

def run_pipeline():
    print("Starting pipeline...")

    spark = get_spark_session()

    # Extract
    df = extract(spark)
    print(f"Extracted {df.count()} rows")

    # Clean
    df_clean = clean_data(df)
    print(f"Cleaned data: {df_clean.count()} rows")

    # Transform
    df_transformed = transform_data(df_clean)
    print(f"Transformed data: {df_transformed.count()} rows")

    # Write cleaned and curated datasets to disk
    df_clean.write.parquet(CLEANED_DATA_PATH, mode="overwrite")
    df_transformed.write.parquet(CURATED_DATA_PATH, mode="overwrite")
    print("Cleaned and curated data written to disk")

    # Load curated data into Postgres
    load_to_postgres(df_transformed, table="curated_sales")
    print("Curated data loaded into Postgres")

    # KPI summary
    print("\n--- KPI Summary ---")
    print("Total Revenue:")
    total_revenue(df_transformed).show()

    print("Revenue by Region:")
    revenue_by_region(df_transformed).show()

    print("Revenue by Category:")
    revenue_by_category(df_transformed).show()

    print("Top Selling Products by Quantity:")
    top_products_by_quantity(df_transformed).show(truncate=False)

    print("Top Selling Products by Revenue:")
    top_products_by_revenue(df_transformed).show(truncate=False)

    print("Monthly Revenue Trend:")
    monthly_revenue(df_transformed).show(30)

    print("Return Rate:")
    return_rate(df_transformed).show()

    print("Least Selling Products by Quantity:")
    least_selling_by_quantity(df_transformed).show(truncate=False)

    print("Least Selling Products by Revenue:")
    least_selling_by_revenue(df_transformed).show(truncate=False)

    print("\nPipeline finished successfully.")

if __name__ == "__main__":
    run_pipeline()
