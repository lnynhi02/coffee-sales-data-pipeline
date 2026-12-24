"""
Flink job 3/3: simulate the customer's answer to each product recommendation.

Reads recommendations from PRODUCT_RECOMMENDATIONS_TOPIC, marks each one as
'accepted' or 'refused' at random, and writes the result to
PRODUCT_RECOMMENDATIONS_STATUS_TOPIC.

    ./bin/flink run --python job/flink_mark_recommendation.py --pyFiles job/flink_common.py
"""

import time
import json
import random

from pyflink.common import SimpleStringSchema, Types, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer

from flink_common import (
    PRODUCT_RECOMMENDATIONS_STATUS_TOPIC,
    PRODUCT_RECOMMENDATIONS_TOPIC,
    consumer_group,
    kafka_source,
    kafka_string_sink,
)
3
JOB_NAME = "mark-recommendation"

ACCEPT_RATE = 0.8

def mark_recommendation_status(recommendation: dict) -> dict:
    recommendation["recommendation_status"] = "accepted" if random.random() < ACCEPT_RATE else "refused"
    recommendation["status_marked_at"] = time.time_ns() // 1_000_000
    return recommendation


def main():
    env = StreamExecutionEnvironment.get_execution_environment()

    recommendations_source = kafka_source(
        PRODUCT_RECOMMENDATIONS_TOPIC, consumer_group(JOB_NAME, PRODUCT_RECOMMENDATIONS_TOPIC),
        KafkaOffsetsInitializer.earliest(), SimpleStringSchema(),
    )

    (
        env.from_source(recommendations_source, WatermarkStrategy.no_watermarks(), "product-recommendations")
        .map(lambda message: json.loads(message), output_type=Types.PICKLED_BYTE_ARRAY())
        .map(lambda record: mark_recommendation_status(record))
        .map(lambda record: json.dumps(record, ensure_ascii=False), output_type=Types.STRING())
        .sink_to(kafka_string_sink(PRODUCT_RECOMMENDATIONS_STATUS_TOPIC))
    )

    env.execute(JOB_NAME)


if __name__ == "__main__":
    main()
