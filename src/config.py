import os
from dotenv import load_dotenv

load_dotenv()

# Paths
RAW_DATA_PATH = "data/raw/retail_sales_dataset.csv"
CLEANED_DATA_PATH = "data/cleaned/cleaned_sales"
CURATED_DATA_PATH = "data/curated/curated_sales"
QUANTITY_PLACEHOLDER_VALUE = 999

JDBC_JAR_PATH = "/Users/kanishkanadkarni/postgresql-42.7.4.jar"

# Database connection
DB_CONFIG = {
    "host": os.environ.get("DB_HOST"),
    "port": os.environ.get("DB_PORT"),
    "name": os.environ.get("DB_NAME"),
    "user": os.environ.get("DB_USER"),
    "password": os.environ.get("DB_PASSWORD"),
}

def jdbc_url():
    return f"jdbc:postgresql://{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['name']}"

def jdbc_properties():
    return {
        "user": DB_CONFIG["user"],
        "password": DB_CONFIG["password"],
        "driver": "org.postgresql.Driver",
    }
