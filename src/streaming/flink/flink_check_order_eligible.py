"""
Flink job 1/3: detect orders eligible for a product recommendation.

An order is eligible when its customer is in the 'diamond' tier and it was
paid through an 'ACB' payment method. Eligible orders, together with the IDs
of the products they contain, are upserted to ORDERS_ELIGIBLE_TOPIC.

    ./bin/flink run --python job/flink_check_order_eligible.py --pyFiles job/flink_common.py
"""

import os

from pyflink.table import EnvironmentSettings, TableEnvironment

from flink_common import (
    CDC_CUSTOMERS_TOPIC,
    CDC_ORDER_DETAILS_TOPIC,
    CDC_ORDERS_TOPIC,
    CDC_PAYMENT_METHOD_TOPIC,
    ORDERS_ELIGIBLE_TOPIC,
    consumer_group,
    debezium_table_options,
    upsert_kafka_json_options,
)

JOB_NAME = "check-order-eligible"
PARALLELISM = os.getenv("FLINK_PARALLELISM", "1")

ELIGIBLE_TIER = "diamond"
ELIGIBLE_BANK = "ACB"


# Transactional streams: only new orders matter, so start from the latest offset.
ORDERS_DDL = f"""
    CREATE TABLE orders (
        id STRING,
        `timestamp` BIGINT,
        customer_id INT,
        store_id INT,
        payment_method_id INT,
        num_products INT,
        PRIMARY KEY (id) NOT ENFORCED
    ) WITH ({debezium_table_options(CDC_ORDERS_TOPIC, consumer_group(JOB_NAME, CDC_ORDERS_TOPIC), "latest-offset")})
"""

ORDER_DETAILS_DDL = f"""
    CREATE TABLE order_details (
        order_id STRING,
        product_id STRING,
        quantity INT,
        discount_percent INT,
        subtotal INT,
        is_recommended BOOLEAN
    ) WITH ({debezium_table_options(CDC_ORDER_DETAILS_TOPIC, consumer_group(JOB_NAME, CDC_ORDER_DETAILS_TOPIC), "latest-offset")})
"""

# Reference tables: replay from the beginning to build the full current state.
CUSTOMERS_DDL = f"""
    CREATE TABLE customers (
        id INT,
        name STRING,
        phone_number INT,
        tier STRING,
        updated_at BIGINT,
        PRIMARY KEY (id) NOT ENFORCED
    ) WITH ({debezium_table_options(CDC_CUSTOMERS_TOPIC, consumer_group(JOB_NAME, CDC_CUSTOMERS_TOPIC), "earliest-offset")})
"""

PAYMENT_METHOD_DDL = f"""
    CREATE TABLE payment_method (
        id INT,
        method_name STRING,
        bank STRING,
        updated_at BIGINT,
        PRIMARY KEY (id) NOT ENFORCED
    ) WITH ({debezium_table_options(CDC_PAYMENT_METHOD_TOPIC, consumer_group(JOB_NAME, CDC_PAYMENT_METHOD_TOPIC), "earliest-offset")})
"""

ORDERS_ELIGIBLE_DDL = f"""
    CREATE TABLE eligible_orders (
        order_id STRING,
        order_created_at BIGINT,
        customer_id INT,
        customer_tier STRING,
        payment_method_id INT,
        num_products INT,
        ordered_products_id ARRAY<STRING>,
        eligible_checked_at BIGINT,
        PRIMARY KEY (order_id) NOT ENFORCED
    ) WITH ({upsert_kafka_json_options(ORDERS_ELIGIBLE_TOPIC)})
"""

ORDERS_ELIGIBLE_QUERY = f"""
    SELECT
        o.id AS order_id,
        o.`timestamp` AS order_created_at,
        c.id AS customer_id,
        c.tier AS customer_tier,
        pm.id AS payment_method_id,
        o.num_products,
        ARRAY_AGG(od.product_id) AS ordered_products_id,
        UNIX_TIMESTAMP() * 1000 AS eligible_checked_at
    FROM orders o
    JOIN order_details od
        ON od.order_id = o.id
    JOIN customers c
        ON c.id = o.customer_id
    JOIN payment_method pm
        ON pm.id = o.payment_method_id
    WHERE c.tier = '{ELIGIBLE_TIER}'
      AND pm.bank = '{ELIGIBLE_BANK}'
    GROUP BY o.id, o.`timestamp`, c.id, c.tier, pm.id, o.num_products
"""


def main() -> None:
    table_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    config = table_env.get_config()
    config.set("pipeline.name", JOB_NAME)   
    config.set("parallelism.default", PARALLELISM)

    for ddl in (ORDERS_DDL, ORDER_DETAILS_DDL, CUSTOMERS_DDL, PAYMENT_METHOD_DDL, ORDERS_ELIGIBLE_DDL):
        table_env.execute_sql(ddl)

    table_env.sql_query(ORDERS_ELIGIBLE_QUERY).execute_insert("eligible_orders").wait()


if __name__ == "__main__":
    main()
