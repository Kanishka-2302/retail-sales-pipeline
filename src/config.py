from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password: str

    raw_data_path: str = "data/raw/retail_sales_dataset.csv"
    cleaned_data_path: str = "data/cleaned/cleaned_sales"
    curated_data_path: str = "data/curated/curated_sales"
    jdbc_jar_path: str = "/Users/kanishkanadkarni/postgresql-42.7.4.jar"
    quantity_placeholder_value: int = 999

    class Config:
        env_file = ".env"

settings = Settings()

CLEANED_DATA_PATH = settings.cleaned_data_path
CURATED_DATA_PATH = settings.curated_data_path


def jdbc_url():
    return f"jdbc:postgresql://{settings.db_host}:{settings.db_port}/{settings.db_name}"

def jdbc_properties():
    return {
        "user": settings.db_user,
        "password": settings.db_password,
        "driver": "org.postgresql.Driver",
    }