# This fuction will create a connection in database and after creating the connection it will hand back the connection that it creates back to the parent script that calls this function.

from contextlib import contextmanager
import psycopg
from psycopg import Connection
from psycopg.errors import OperationalError
from .config import Config
import time
from .logger import setup_logger

logger = setup_logger()

# Function to connect to the database with retry logic. It attempts to connect multiple times with exponential backoff in case of connection failures.
# We are trying to connect to postgresql and if the connection fails due to temporary issues like network glitches or database server being momentarily unavailable, we will retry the connection few times with increasing wait time.
# We are starting with attempt=0 in the beggining and it is going to loop until we reach the maximum retries that we have configured.
# So inside the while loop, it logs the attempt number and try to connect and if it connects it logs the connection and return the connection back from there.

def connect_with_retries(cfg: Config) -> Connection:
    attempt = 0
    while True:
        try:
            logger.info(f"Attempting to connect to the database (attempt {attempt + 1})")
            conn = psycopg.connect(cfg.dsn())
            logger.info("Database connection established")
            return conn
        except OperationalError as e:
            attempt += 1
            if attempt >= cfg.max_retries:
                logger.error(f"DB connection failed after {attempt} attempts: {e}")
                raise
            sleep_for = cfg.retry_backoff_seconds * attempt 
            logger.warning(f"DB connection failed (attempt {attempt}): {e}. Retrying in {sleep_for} seconds...")
            time.sleep(sleep_for)

# context manager allows us to use 'with' statement for managing database connections. 
# It ensures that the connection is properly closed after its usage, even if an error occurs during database operations.
@contextmanager
def get_conn(cfg: Config) -> Connection:
    conn = psycopg.connect(cfg.dsn()) # with the help of dsn method from config.py we are able to connect to the database
    try:
        yield conn # after the db connection is created, we yield it to the caller so that they can use it within the context. 
    finally:
        conn.close()

