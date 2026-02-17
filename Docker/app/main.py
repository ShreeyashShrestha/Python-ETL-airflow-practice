import os
import logging
import pandas as pd
from sqlalchemy import text

from app.db import get_engine, wait_for_db

# we have enabled logging for our etl pipeline to log important information and errors if any.
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"), # we have set the default log level to INFO
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s", # log format to include timestamp, log level, logger name and the actual log message
)
logger = logging.getLogger("etl")
# Note: we are not producing the log file. We are just throwing it into the standard output(console). But we can also throw the logs into a file.

# we are running this etl pipeline which takes the data from our customers.csv, then it pushes the data into staging_customers table in our postgresql database, then it transforms the data and loads it into dim_customer table.
CSV_PATH = os.environ.get("CUSTOMERS_CSV", "/data/input/customers.csv")

#we have created a helper function split_name to split the full name into first name and last name.
def split_name(full_name: str) -> tuple[str, str]:
    parts = str(full_name).strip().split()
    if not parts:
        return ("Unknown", "Unknown")
    if len(parts) == 1:
        return (parts[0], "Unknown")
    return (parts[0], " ".join(parts[1:]))

def run():
    engine = get_engine() #creating the database engine.
    wait_for_db(engine) #waiting for our script to connect to the database.

    logger.info("Reading input CSV: %s", CSV_PATH)
    df = pd.read_csv(CSV_PATH) #reading the customers.csv file using pandas.

    required_cols = {"customer_id", "full_name", "email"} # simple data validation to check if the required columns are present in the csv file.
    missing = required_cols - set(df.columns)
    if missing:
        raise ValueError(f"CSV missing required columns: {missing}") #raising an error if any required column is missing.

    logger.info("Loading %s rows into staging_customers (replace load)", len(df))
    
    df.to_sql("staging_customers", engine, if_exists="append", index=False) #loading the data into staging_customers table in the database. Using append to preserve the table structure.

    logger.info("Transforming staging -> dim_customer")
    dim = df.copy()
    dim[["first_name", "last_name"]] = dim["full_name"].apply(lambda x: pd.Series(split_name(x))) #splitting the full_name column into first_name and last_name using the split_name helper function.
    dim = dim[["customer_id", "first_name", "last_name", "email"]] #selecting only the required columns for the dim_customer table.

    
    upsert_sql = text("""
        INSERT INTO dim_customer (customer_id, first_name, last_name, email, created_at)
        VALUES (:customer_id, :first_name, :last_name, :email, NOW())
        ON CONFLICT (customer_id) DO UPDATE SET
          first_name = EXCLUDED.first_name,
          last_name  = EXCLUDED.last_name,
          email      = EXCLUDED.email;
    """) #upsert query to insert or update the dim_customer table based on customer_id.

    with engine.begin() as conn:
        for row in dim.to_dict(orient="records"):
            conn.execute(upsert_sql, row)

    logger.info("ETL complete. Verifying row counts...")
    with engine.connect() as conn:
        stg = conn.execute(text("SELECT COUNT(*) FROM staging_customers")).scalar_one()
        cur = conn.execute(text("SELECT COUNT(*) FROM dim_customer")).scalar_one()
    logger.info("staging_customers=%s, dim_customer=%s", stg, cur) 

if __name__ == "__main__":
    run()