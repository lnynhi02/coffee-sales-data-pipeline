# ==================================================================================
# SCRIPT: Create MySQL Source Tables for Data Pipeline
# ==================================================================================
# Purpose:
#   - Define and create raw source tables in a MySQL database.
#   - These tables serve as the initial input layer for the data pipeline.
#       → orders
#       → order_details
#       → customers
#       → products
#       → stores
#       → payment_methods
#   - These tables will be populated with sample or production data.
# ==================================================================================
import sys
from pathlib import Path

import mysql.connector
from mysql.connector import errorcode

from src.utils.db_helper import get_mysql_config
from src.utils.log_handler import setup_logger

logger = setup_logger(service="bootstrap", component="create_table")

MYSQL_CONFIG = get_mysql_config()

TABLES = {}
TABLES['stores'] = (
    "CREATE TABLE `stores` (" \
    "   `id` int," \
    "   `name` varchar(20) NOT NULL,"
    "   `address` varchar(250) NOT NULL," \
    "   `district` varchar(50) NOT NULL," \
    "   `city` varchar(50) NOT NULL," \
    "   `updated_at` DATETIME," \
    "   PRIMARY KEY (`id`)" \
    ") ENGINE=InnoDB"
)

TABLES['payment_method'] = (
    "CREATE TABLE `payment_method` (" \
    "   `id` int," \
    "   `method_name` varchar(25) NOT NULL," \
    "   `bank` varchar(25) NOT NULL," \
    "   `updated_at` DATETIME," \
    "   PRIMARY KEY (`id`)" \
    ") ENGINE=InnoDB"
)

TABLES['product_category'] = (
    "CREATE TABLE `product_category` (" \
    "   `id` int," \
    "   `name` varchar(25) NOT NULL," \
    "   `updated_at` DATETIME," \
    "   PRIMARY KEY (`id`)" \
    ") ENGINE=InnoDB"
)

TABLES['products'] = (
    "CREATE TABLE `products` (" \
    "   `id` varchar(25) NOT NULL," \
    "   `name` varchar(50) NOT NULL," \
    "   `category_id` int NOT NULL," \
    "   `unit_price` int NOT NULL," \
    "   `updated_at` DATETIME," \
    "   PRIMARY KEY (`id`)," \
    "   CONSTRAINT `products_fk_1` FOREIGN KEY (`category_id`)" \
    "       REFERENCES `product_category` (`id`) ON DELETE CASCADE" \
    ") ENGINE=InnoDB"
)

TABLES['customers'] = (
    "CREATE TABLE `customers` (" \
    "   `id` int NOT NULL," \
    "   `name` varchar(25) NOT NULL," \
    "   `phone_number` int NOT NULL," \
    "   `tier` ENUM('regular', 'bronze', 'silver', 'gold', 'diamond') NOT NULL," \
    "   `updated_at` DATETIME," \
    "   PRIMARY KEY (`id`)" \
    ") ENGINE=InnoDB"
)

TABLES["customer_points"] = (
    "CREATE TABLE `customer_points` (" \
    "   `customer_id` int NOT NULL," \
    "   `total_points` INT DEFAULT 0," \
    "   `total_spent` DECIMAL(10,2) DEFAULT 0," \
    "   `updated_at` DATETIME," \
    "   PRIMARY KEY (`customer_id`)," \
    "   CONSTRAINT `customer_points_fk_1` FOREIGN KEY (`customer_id`)" \
    "       REFERENCES `customers` (`id`) ON DELETE CASCADE" \
    ") ENGINE=InnoDB"
)

TABLES['orders'] = (
    "CREATE TABLE `orders` (" \
    "   `id` varchar(250) NOT NULL," \
    "   `timestamp` datetime NOT NULL," \
    "   `customer_id` int," \
    "   `store_id` int NOT NULL," \
    "   `payment_method_id` int NOT NULL," \
    "   `num_products` int NOT NULL," \
    "   PRIMARY KEY (`id`)," \
    "   CONSTRAINT `orders_fk_1` FOREIGN KEY (`store_id`)" \
    "       REFERENCES `stores` (`id`)," \
    "   CONSTRAINT `orders_fk_2` FOREIGN KEY (`payment_method_id`)" \
    "       REFERENCES `payment_method` (`id`) ON DELETE CASCADE" \
    ") ENGINE=InnoDB"
)

TABLES['order_details'] = (
    "CREATE TABLE `order_details` (" \
    "   `order_id` varchar(250) NOT NULL," \
    "   `product_id` varchar(25) NOT NULL," \
    "   `quantity` int NOT NULL," \
    "   `discount_percent` int NOT NULL DEFAULT 0," \
    "   `subtotal` int NOT NULL," \
    "   `is_recommended` BOOLEAN NOT NULL DEFAULT FALSE," \
    "   CONSTRAINT `order_details_fk_1` FOREIGN KEY (`order_id`)" \
    "       REFERENCES `orders` (`id`) ON DELETE CASCADE," \
    "   CONSTRAINT `order_details_fk_2` FOREIGN KEY (`product_id`)" \
    "       REFERENCES `products` (`id`) ON DELETE CASCADE" \
    ") ENGINE=InnoDB"
)


def connect_database():
    """Connect to MySQL database."""
    try:
        conn = mysql.connector.connect(**MYSQL_CONFIG)
    except mysql.connector.Error as err:
        meta = {"host": MYSQL_CONFIG["host"], "database": MYSQL_CONFIG["database"], "errno": err.errno}
        if err.errno == errorcode.ER_ACCESS_DENIED_ERROR:
            logger.error("Wrong MySQL username or password", extra={"event": "DB_CONNECT_FAILED", "meta": meta})
        elif err.errno == errorcode.ER_BAD_DB_ERROR:
            logger.error("Database does not exist", extra={"event": "DB_CONNECT_FAILED", "meta": meta})
        else:
            logger.exception("Failed to connect to MySQL", extra={"event": "DB_CONNECT_FAILED", "meta": meta})
        logger.complete()
        sys.exit(1)
    else:
        logger.info(
            "Connected to MySQL",
            extra={"event": "DB_CONNECTED", "meta": {"host": MYSQL_CONFIG["host"], "database": MYSQL_CONFIG["database"]}}
        )
        return conn

def create_table(cursor):
    """Create tables in MySQl database."""
    created, existed, failed = [], [], []
    for table_name in TABLES:
        table_description = TABLES[table_name]
        try:
            cursor.execute(table_description)
        except mysql.connector.Error as err:
            if err.errno == errorcode.ER_TABLE_EXISTS_ERROR:
                existed.append(table_name)
                logger.info("Table already exists", extra={"event": "TABLE_EXISTS", "meta": {"table": table_name}})
            else:
                failed.append(table_name)
                logger.error(
                    "Failed to create table",
                    extra={
                        "event": "TABLE_CREATE_FAILED",
                        "meta": {"table": table_name, "errno": err.errno, "error": err.msg}
                    }
                )
        else:
            created.append(table_name)
            logger.info("Table created", extra={"event": "TABLE_CREATED", "meta": {"table": table_name}})

    logger.log(
        "WARNING" if failed else "SUCCESS",
        "Finished creating tables",
        extra={
            "event": "CREATE_TABLES_FINISHED",
            "meta": {"created": created, "existed": existed, "failed": failed}
        }
    )

def main():
    conn = connect_database()
    cursor = conn.cursor()
    try:
        create_table(cursor)
    finally:
        conn.close()
        cursor.close()
        logger.complete()
        

if __name__ == "__main__":
    main()