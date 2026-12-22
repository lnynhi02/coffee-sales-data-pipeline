"""
Shared settings and Kafka helpers for the Flink jobs in this folder.

Submit every job with this module attached, so it can be imported both by the
client and by the Python workers on the TaskManagers:

    ./bin/flink run --python job/<job>.py --pyFiles job/flink_common.py

Naming conventions:
    - topics:          snake_case, plural nouns (e.g. product_recommendations)
    - consumer groups: "<job-name>.<topic>", built by consumer_group()
"""

import os

from pyflink.common import SimpleStringSchema
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092")

# Debezium CDC topics from MySQL.
CDC_ORDERS_TOPIC = "mysql.coffee_shop.orders"
CDC_ORDER_DETAILS_TOPIC = "mysql.coffee_shop.order_details"
CDC_CUSTOMERS_TOPIC = "mysql.coffee_shop.customers"
CDC_PAYMENT_METHOD_TOPIC = "mysql.coffee_shop.payment_method"
CDC_PRODUCTS_TOPIC = "mysql.coffee_shop.products"

# Topics written by the Flink jobs, in pipeline order.
ORDERS_ELIGIBLE_TOPIC = "orders_eligible"                                 # check-order-eligible
PRODUCT_RECOMMENDATIONS_TOPIC = "product_recommendations"                 # recommend-product
PRODUCT_RECOMMENDATIONS_STATUS_TOPIC = "product_recommendations_status"   # mark-recommendation


def consumer_group(job_name: str, topic: str) -> str:
    """Consumer group id for one topic read by one job, e.g. 'monitor-order.orders_eligible'."""
    return f"{job_name}.{topic}"


def kafka_json_options(topic: str, group_id: str, startup_mode: str):
    return f"""
        'connector' = 'kafka',
        'topic' = '{topic}',
        'properties.bootstrap.servers' = '{BOOTSTRAP_SERVERS}',
        'properties.group.id' = '{group_id}',
        'scan.startup.mode' = '{startup_mode}',
        'format' = 'json'
    """


def debezium_table_options(topic: str, group_id: str, startup_mode: str) -> str:
    """WITH clause options for a Kafka table that reads a Debezium JSON CDC topic."""
    return f"""
        'connector' = 'kafka',
        'topic' = '{topic}',
        'properties.bootstrap.servers' = '{BOOTSTRAP_SERVERS}',
        'properties.group.id' = '{group_id}',
        'scan.startup.mode' = '{startup_mode}',
        'format' = 'debezium-json',
        'debezium-json.schema-include' = 'true'
    """


def upsert_kafka_json_options(topic: str) -> str:
    """WITH clause options for an upsert-kafka table with JSON key and value."""
    return f"""
        'connector' = 'upsert-kafka',
        'topic' = '{topic}',
        'properties.bootstrap.servers' = '{BOOTSTRAP_SERVERS}',
        'key.format' = 'json',
        'value.format' = 'json'
    """


def kafka_source(topic, group_id, starting_offsets, deserializer):
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(BOOTSTRAP_SERVERS)
        .set_topics(topic)
        .set_group_id(group_id)
        .set_starting_offsets(starting_offsets)
        .set_value_only_deserializer(deserializer)
        .build()
    )


def kafka_string_sink(topic):
    """Kafka sink for a stream of strings (serialize records to JSON first)."""
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(BOOTSTRAP_SERVERS)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )
