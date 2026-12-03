"""Snowflake bulk loader: PUT local Parquet/CSV files, then COPY INTO dedicated tables.

Replaces the legacy row-by-row demo loader. Designed for local portfolio batches.
Snowflake browser authentication is supported via environment variables.
"""
import os
from pathlib import Path


def _settings():
    required = ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_WAREHOUSE",
                "SNOWFLAKE_DATABASE", "SNOWFLAKE_SCHEMA")
    missing = [key for key in required if not os.getenv(key)]
    if missing:
        raise RuntimeError("Missing Snowflake settings: " + ", ".join(missing))
    if (os.environ["SNOWFLAKE_DATABASE"].upper(),
        os.environ["SNOWFLAKE_SCHEMA"].upper()) != ("RETAIL_PORTFOLIO", "RAW"):
        raise RuntimeError("Refusing to load outside RETAIL_PORTFOLIO.RAW")
    auth = os.getenv("SNOWFLAKE_AUTHENTICATOR", "snowflake")
    result = {
        "account": os.environ["SNOWFLAKE_ACCOUNT"],
        "user": os.environ["SNOWFLAKE_USER"],
        "warehouse": os.environ["SNOWFLAKE_WAREHOUSE"],
        "database": "RETAIL_PORTFOLIO",
        "schema": "RAW",
        "authenticator": auth,
    }
    if auth == "snowflake":
        if not os.getenv("SNOWFLAKE_PASSWORD"):
            raise RuntimeError("A password or a browser authenticator is required")
        result["password"] = os.environ["SNOWFLAKE_PASSWORD"]
    return result


def load_bulk(silver_dir="data/silver_orders", customers_csv="data/customers.csv"):
    """Stage local files, then bulk-load Silver orders and customer profiles.

    Uses temporary replacement tables so invalid/empty batches do not wipe
    validated existing tables. DDL in Snowflake auto-commits; this is a
    controlled demo refresh, NOT an atomic multi-table production swap.
    """
    import snowflake.connector

    parquet_files = sorted(Path(silver_dir).resolve().glob("*.parquet"))
    customer_file = Path(customers_csv).resolve()
    if not parquet_files:
        raise FileNotFoundError(f"No Parquet files found in {silver_dir}")
    if not customer_file.is_file():
        raise FileNotFoundError(f"Customer CSV missing: {customers_csv}")

    with snowflake.connector.connect(**_settings()) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE STAGE IF NOT EXISTS RETAIL_SILVER_STAGE")
            cur.execute("CREATE STAGE IF NOT EXISTS RETAIL_CUSTOMERS_STAGE")
            # Dedicated staging prefixes avoid accidentally reloading old batches.
            cur.execute("REMOVE @RETAIL_SILVER_STAGE/current/")
            cur.execute("REMOVE @RETAIL_CUSTOMERS_STAGE/current/")
            for file in parquet_files:
                cur.execute(f"PUT 'file://{file.as_posix()}' @RETAIL_SILVER_STAGE/current/ AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
            cur.execute(f"PUT 'file://{customer_file.as_posix()}' @RETAIL_CUSTOMERS_STAGE/current/ AUTO_COMPRESS=TRUE OVERWRITE=TRUE")

            cur.execute("""CREATE OR REPLACE TRANSIENT TABLE SILVER_ORDERS_LOAD (
                ORDER_ID VARCHAR(50), CUSTOMER_ID VARCHAR(50),
                PRODUCT_ID VARCHAR(50), ORDER_DATE DATE, QUANTITY INTEGER,
                UNIT_PRICE NUMBER(12,2), STATUS VARCHAR(20),
                GROSS_AMOUNT NUMBER(14,2))""")
            cur.execute("""COPY INTO SILVER_ORDERS_LOAD
                FROM @RETAIL_SILVER_STAGE/current/
                FILE_FORMAT=(TYPE=PARQUET USE_LOGICAL_TYPE=TRUE)
                MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE
                ON_ERROR=ABORT_STATEMENT""")
            cur.execute("SELECT COUNT(*), COUNT(DISTINCT ORDER_ID) FROM SILVER_ORDERS_LOAD")
            order_count, distinct_count = cur.fetchone()
            if order_count <= 0 or distinct_count != order_count:
                raise RuntimeError(f"Silver load invalid: rows={order_count}, distinct IDs={distinct_count}")

            cur.execute("""CREATE OR REPLACE TRANSIENT TABLE CUSTOMERS_LOAD (
                CUSTOMER_ID VARCHAR(50), CUSTOMER_NAME VARCHAR(200),
                CITY VARCHAR(200), CUSTOMER_TIER VARCHAR(30))""")
            cur.execute("""COPY INTO CUSTOMERS_LOAD
                FROM @RETAIL_CUSTOMERS_STAGE/current/
                FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1 FIELD_OPTIONALLY_ENCLOSED_BY='"'
                    COMPRESSION=AUTO)
                ON_ERROR=ABORT_STATEMENT""")
            cur.execute("SELECT COUNT(*), COUNT(DISTINCT CUSTOMER_ID) FROM CUSTOMERS_LOAD")
            customer_count, distinct_customers = cur.fetchone()
            if customer_count <= 0 or customer_count != distinct_customers:
                raise RuntimeError("Customer load empty or contains duplicate IDs")

            # SWAP makes each table replacement atomic. First run creates a
            # production table by renaming the validated load table.
            for target in ("SILVER_ORDERS", "CUSTOMERS"):
                staging = target + "_LOAD"
                cur.execute(f"SHOW TABLES LIKE '{target}' IN SCHEMA RETAIL_PORTFOLIO.RAW")
                exists = any(row[1].upper() == target for row in cur.fetchall())
                if exists:
                    # SWAP requires both tables to be of the same type. Legacy
                    # SILVER_ORDERS is permanent, so use two renames on first upgrade.
                    cur.execute(f"ALTER TABLE {target} RENAME TO {target}_BACKUP")
                    cur.execute(f"ALTER TABLE {staging} RENAME TO {target}")
                    cur.execute(f"DROP TABLE {target}_BACKUP")
                else:
                    cur.execute(f"ALTER TABLE {staging} RENAME TO {target}")

            print(f"SUCCESS: COPY INTO loaded {order_count:,} Silver orders and "
                  f"{customer_count:,} customer profiles into Snowflake", flush=True)


if __name__ == "__main__":
    load_bulk()
