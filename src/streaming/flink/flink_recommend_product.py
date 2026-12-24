"""
Flink job 2/3: recommend a discounted product for each completed eligible order.

1. Read eligible orders from ORDERS_ELIGIBLE_TOPIC. The SQL job upserts an
   order every time a product is added, so GetCompletedOrder waits until the
   order holds all of its products (or stops changing) and emits it once.
2. Keep the product catalog from the MySQL CDC topic in broadcast state.
3. For each completed order, pick a random product the customer did not order,
   apply a random discount, and write the suggestion to
   PRODUCT_RECOMMENDATIONS_TOPIC.

    ./bin/flink run --python job/flink_recommend_product.py --pyFiles job/flink_common.py
"""

import json
import random
import time

from pyflink.common import ByteArraySchema, SimpleStringSchema, Types, WatermarkStrategy
from pyflink.datastream import BroadcastProcessFunction, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext
from pyflink.datastream.state import MapStateDescriptor, ValueStateDescriptor

from flink_common import (
    CDC_PRODUCTS_TOPIC,
    ORDERS_ELIGIBLE_TOPIC,
    PRODUCT_RECOMMENDATIONS_TOPIC,
    consumer_group,
    kafka_source,
    kafka_string_sink,
)

JOB_NAME = "recommend-product"

# Emit an incomplete order once it has not changed for this long.
ORDER_INACTIVITY_MS = 60_000

# Recommendation settings.
RECOMMEND_QUANTITY = 1
MIN_DISCOUNT_PERCENT = 30
MAX_DISCOUNT_PERCENT = 50

# product_id -> {"product_name", "product_price"}
PRODUCT_STATE_DESC = MapStateDescriptor("product", Types.STRING(), Types.PICKLED_BYTE_ARRAY())


class GetCompletedOrder(KeyedProcessFunction):
    """Emit each order once: as soon as it is complete, or after it goes quiet."""

    def open(self, runtime_context: RuntimeContext):
        self.order_state = runtime_context.get_state(
            ValueStateDescriptor("order_state", Types.PICKLED_BYTE_ARRAY())
        )
        self.timer_state = runtime_context.get_state(
            ValueStateDescriptor("timer_state", Types.LONG())
        )

    def process_element(self, order, ctx):
        product_count = len(order["ordered_products_id"])

        if product_count == order["num_products"]:
            timer_service = ctx.timer_service()
            previous = self.timer_state.value()
            if previous is not None:
                timer_service.delete_processing_time_timer(previous)
            
            self.order_state.clear()
            self.timer_state.clear()

            yield order
            return

        current = self.order_state.value()
        if current is not None and product_count < len(current["ordered_products_id"]):
            return  # older than the version already held

        self.order_state.update(order)
        timer_service = ctx.timer_service()
        previous = self.timer_state.value()
        if previous is not None:
            timer_service.delete_processing_time_timer(previous)

        fire_at = timer_service.current_processing_time() + ORDER_INACTIVITY_MS
        timer_service.register_processing_time_timer(fire_at)
        self.timer_state.update(fire_at)

    def on_timer(self, timestamp, ctx):
        order = self.order_state.value()
        if order is not None:
            yield order
            self.order_state.clear()
            self.timer_state.clear()


def parse_product_event(record) -> dict:
    """Debezium product event -> {"op": "upsert" | "delete" | "ignore", ...}."""
    payload = (record or {}).get("payload") or {}
    op = payload.get("op")

    if op in ("c", "r", "u"):
        after = payload["after"]
        return {
            "op": "upsert",
            "product_id": after["id"],
            "product_name": after["name"],
            "product_price": after["unit_price"],
        }
    if op == "d":
        return {"op": "delete", "product_id": payload["before"]["id"]}
    return {"op": "ignore"}


class RecommendProduct(BroadcastProcessFunction):
    """Suggest one discounted product the customer has not ordered yet."""

    def process_broadcast_element(self, event, ctx):
        products = ctx.get_broadcast_state(PRODUCT_STATE_DESC)
        if event["op"] == "upsert":
            products.put(event["product_id"], {
                "product_name": event["product_name"],
                "product_price": event["product_price"],
            })
        elif event["op"] == "delete":
            products.remove(event["product_id"])

    def process_element(self, order, ctx):
        products = ctx.get_broadcast_state(PRODUCT_STATE_DESC)
        ordered_ids = set(order.get("ordered_products_id") or [])

        candidates = [
            {"product_id": product_id, **info}
            for product_id, info in products.items()
            if product_id not in ordered_ids
        ]
        if not candidates:
            return

        product = random.choice(candidates)
        unit_price = int(product["product_price"])
        discount_percent = random.randint(MIN_DISCOUNT_PERCENT, MAX_DISCOUNT_PERCENT)
        subtotal = RECOMMEND_QUANTITY * unit_price * (100 - discount_percent) // 100

        yield {
            "order_id": order["order_id"],
            "order_created_at": order["order_created_at"],
            "customer_id": order["customer_id"],
            "customer_tier": order["customer_tier"],
            "recommend_product_id": product["product_id"],
            "recommend_product_name": product["product_name"],
            "recommend_product_quantity": RECOMMEND_QUANTITY,
            "recommend_product_discount_percent": discount_percent,
            "recommend_product_subtotal": subtotal,
            "is_recommended": True,
            "recommended_at": time.time_ns() // 1_000_000
        }


def main():
    env = StreamExecutionEnvironment.get_execution_environment()

    orders_source = kafka_source(
        ORDERS_ELIGIBLE_TOPIC, consumer_group(JOB_NAME, ORDERS_ELIGIBLE_TOPIC),
        KafkaOffsetsInitializer.latest(), ByteArraySchema(),
    )
    products_source = kafka_source(
        CDC_PRODUCTS_TOPIC, consumer_group(JOB_NAME, CDC_PRODUCTS_TOPIC),
        KafkaOffsetsInitializer.earliest(), SimpleStringSchema(),
    )

    # Upsert-kafka writes tombstones (null values) on delete: skip them.
    completed_orders = (
        env.from_source(orders_source, WatermarkStrategy.no_watermarks(), "orders-eligible")
        .filter(lambda message: message is not None)
        .map(lambda message: json.loads(bytes(message).decode("utf-8")))
        .key_by(lambda order: order["order_id"], key_type=Types.STRING())
        .process(GetCompletedOrder(), output_type=Types.PICKLED_BYTE_ARRAY())
    )

    # Debezium writes a tombstone after each delete event: skip it.
    product_events = (
        env.from_source(products_source, WatermarkStrategy.no_watermarks(), "products")
        .filter(lambda message: message is not None)
        .map(lambda message: parse_product_event(json.loads(message)))
        .filter(lambda event: event["op"] != "ignore")
    )

    recommendations = (
        completed_orders
        .connect(product_events.broadcast(PRODUCT_STATE_DESC))
        .process(RecommendProduct(), output_type=Types.PICKLED_BYTE_ARRAY())
    )

    (
        recommendations
        .map(lambda record: json.dumps(record, ensure_ascii=False), output_type=Types.STRING())
        .sink_to(kafka_string_sink(PRODUCT_RECOMMENDATIONS_TOPIC))
    )

    env.execute(JOB_NAME)


if __name__ == "__main__":
    main()
