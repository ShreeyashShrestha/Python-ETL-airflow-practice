# We have setup our environment file (.env file). So in config.py, we are going to read information out of the environment variables so that our ETL pipeline script is able to read those information and do what it suppose to do.
# We will be writing configuration helper whose job is to read required settings from environment variables. It will also validate them and build a postgresql database connection string that psycopg will be able to use.

import os

# Helper functions to read environment variables with type conversion and validation. It fetches the value using key and if value is missing or empty it raises an error unless a default value is provided.
def env_str(key: str, default: str | None = None) -> str:
    val = os.getenv(key, default)
    if val is None or val.strip() == "":
        raise ValueError(f"Missing required environment variable: {key}")
    return val

# Helper function to read integer environment variables with type conversion and validation. 
def env_int(key: str, default: int | None = None) -> int:
    raw = os.getenv(key)
    if raw is None or raw.strip() == "":
        if default is None:
            raise ValueError(f"Missing required environment variable: {key}")
        return default
    return int(raw)

# Configuration class to hold all settings for the ETL pipeline. It reads settings from environment variables using the helper functions defined above. 
class Config:
    def __init__(self) -> None:
        self.pg_host = env_str("POSTGRES_HOST")
        self.pg_port = env_int("POSTGRES_PORT")
        self.pg_user = env_str("POSTGRES_USER")
        self.pg_password = env_str("POSTGRES_PASSWORD")
        self.pg_db = env_str("POSTGRES_DB")
        self.schema = env_str("APP_SCHEMA", "de_py_week2")
        self.csv_path = env_str("CSV_PATH", "/data/transactions2.csv")
        
        self.batch_size = env_int("BATCH_SIZE", 500) # number of records to process in each batch during ingestion
        self.max_retries = env_int("MAX_RETRIES", 5) # maximum number of retries for database connection attempts
        self.retry_backoff_seconds = env_int("RETRY_BACKOFF_SECONDS", 2) # base number of seconds to wait before retrying a failed database connection, multiplied by the attempt number
        
        self.use_copy = env_int("USE_COPY", 1) ==1 # whether to use PostgreSQL COPY command for bulk data ingestion (1 for true, 0 for false)
        self.lookback_hours = env_int("LOOKBACK_HOURS", 24) # number of hours to look back when processing recent transactions
        self.statement_timeout_ms = env_int("STATEMENT_TIMEOUT_MS", 30000) # maximum allowed time in milliseconds for a database statement to execute before timing out

# Method to build the PostgreSQL DSN (Data Source Name) string for connecting to the database.
    def dsn(self) -> str:
        # psycopg DSN
        return (
            f"host={self.pg_host} "
            f"port={self.pg_port} "
            f"dbname={self.pg_db} "
            f"user={self.pg_user} "
            f"password={self.pg_password}"
        )
