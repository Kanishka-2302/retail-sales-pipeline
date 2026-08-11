from pyspark.sql import SparkSession
from src.config import settings

def get_spark_session(app_name="RetailSalesPipeline"):
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars", settings.jdbc_jar_path)
        .getOrCreate()
    )

def extract(spark, path=settings.raw_data_path):
    return spark.read.csv(path, header=True, inferSchema=True)