from src.config import jdbc_url, jdbc_properties

def load_to_postgres(df, table):
    """Write the curated dataframe into Postgres via JDBC."""
    df.write.jdbc(
        url=jdbc_url(),
        table=table,
        mode="overwrite",
        properties=jdbc_properties()
    )

    