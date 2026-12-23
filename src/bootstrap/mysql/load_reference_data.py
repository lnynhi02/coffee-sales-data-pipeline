# ==================================================================================
# SCRIPT: Load CSV Files into MySQL Source Tables
# ==================================================================================
# Purpose:
#   - Load structured data from CSV files into MySQL source tables.
#   - These tables serve as dimension or lookup tables for the data pipeline.
#
# Source:
#   - CSV files located in the 'data/' directory:
#
# Target MySQL Tables: diamond_customers, stores, product_category, products, payment_method
#
# Notes:
#   - Make sure the MySQL server is running and accessible.
#   - Ensure table schemas in MySQL match the structure of the CSV files.
#   - Enable 'local_infile' on both server and client sides.
# ==================================================================================

import sys

import mysql.connector
from mysql.connector import errorcode

from src.utils.db_helper import get_mysql_config
from src.utils.log_handler import setup_logger
from src.utils.paths import DATA_DIR

logger = setup_logger(service="bootstrap", component="load_reference_data")

DATA_SEEDS = DATA_DIR / "seeds"

def connect_database(user, password, host, database):
    """Connect to MySQL database."""
    try:
        conn = mysql.connector.connect(
            user=user,
            password=password,
            host=host,
            database=database,
            allow_local_infile=True
        )
    except mysql.connector.Error as err:
        meta = {"host": host, "database": database, "errno": err.errno}
        if err.errno == errorcode.ER_ACCESS_DENIED_ERROR:
            logger.error("Wrong MySQL username or password", extra={"event": "DB_CONNECT_FAILED", "meta": meta})
        elif err.errno == errorcode.ER_BAD_DB_ERROR:
            logger.error("Database does not exist", extra={"event": "DB_CONNECT_FAILED", "meta": meta})
        else:
            logger.exception("Failed to connect to MySQL", extra={"event": "DB_CONNECT_FAILED", "meta": meta})
        logger.complete()
        sys.exit(1)
    else:
        logger.info("Connected to MySQL", extra={"event": "DB_CONNECTED", "meta": {"host": host, "database": database}})
        return conn
    
def load_data_to_table(cursor, table_name, csv_path) -> bool:
    """Load CSV files to tables. Return True if the load succeeded."""
    csv_path_str = csv_path.replace("\\", "/")

    load_query = f"""
    LOAD DATA LOCAL INFILE '{csv_path_str}'
    INTO TABLE `{table_name}`
    FIELDS TERMINATED BY ','
    ENCLOSED BY '"'
    LINES TERMINATED BY '\\n'
    IGNORE 1 ROWS
    SET updated_at = CURRENT_TIMESTAMP;
    """

    try:
        cursor.execute(load_query)
    except mysql.connector.Error as err:
        logger.error(
            "Failed to load CSV into table",
            extra={
                "event": "TABLE_LOAD_FAILED",
                "meta": {"table": table_name, "csv": csv_path, "errno": err.errno, "error": err.msg}
            }
        )
        return False

    # LOAD DATA silently truncates or converts bad values and only reports them as warnings
    level = "WARNING" if cursor.warning_count else "INFO"
    logger.log(
        level,
        "Loaded CSV into table",
        extra={
            "event": "TABLE_LOADED",
            "meta": {"table": table_name, "csv": csv_path, "rows": cursor.rowcount, "warnings": cursor.warning_count}
        }
    )
    return True

def main():
    # Configuration to connect to MySQL database
    mysql_config = get_mysql_config()

    conn = connect_database(**mysql_config)
    cursor = conn.cursor()

    # Load CSV files to each table
    tables_and_files = {
        'stores': str(DATA_SEEDS / 'stores.csv'),
        'payment_method': str(DATA_SEEDS / 'payment_method.csv'),
        'product_category': str(DATA_SEEDS / 'product_category.csv'),
        'products': str(DATA_SEEDS / 'products.csv'),
        'customers': str(DATA_SEEDS / 'customers.csv'),
        'customer_points': str(DATA_SEEDS / 'customer_points.csv'),
    }
    logger.info("Start loading reference data", extra={"event": "LOAD_STARTED", "meta": {"tables": list(tables_and_files)}})

    failed = []
    for table, csv_path in tables_and_files.items():
        if not load_data_to_table(cursor, table, csv_path):
            failed.append(table)

    conn.commit()
    cursor.close()
    conn.close()

    logger.log(
        "WARNING" if failed else "SUCCESS",
        "Finished loading reference data",
        extra={
            "event": "LOAD_FINISHED",
            "meta": {"loaded": len(tables_and_files) - len(failed), "failed_tables": failed}
        }
    )
    logger.complete()


if __name__ == "__main__":
    main()