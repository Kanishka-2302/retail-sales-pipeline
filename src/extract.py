from pyspark.sql import SparkSession
from src.config import RAW_DATA_PATH, JDBC_JAR_PATH

def get_spark_session(app_name="RetailSalesPipeline"):
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars", JDBC_JAR_PATH)
        .getOrCreate()
    )

def extract(spark, path=RAW_DATA_PATH):
    return spark.read.csv(path, header=True, inferSchema=True)