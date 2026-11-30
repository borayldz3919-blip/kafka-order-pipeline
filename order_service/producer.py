"""
Order service = the PRODUCER.

Publishes "OrderPlaced" events to the `orders` topic.

Key ideas shown here:
  * The message KEY is the customer id -> all orders of one customer land on
    the same partition, so their order is preserved.
  * enable.idempotence=true -> if the producer retries after a network error,
    the broker de-duplicates the retry, so the event is written only once.

Examples:
  python -m order_service.producer                     # 10 random orders
  python -m order_service.producer --count 6 --customer alice
  python -m order_service.producer --forever --interval 1
  python -m order_service.producer --count 1 --duplicate   # same event sent twice
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

from common.config import BOOTSTRAP_SERVERS, CUSTOMERS, ORDERS_TOPIC
from common.console import colour, log, partition_tag

SERVICE = "order-service"

PRODUCTS = ["keyboard", "mouse", "monitor", "laptop", "headphones", "webcam"]


def build_producer():
    return Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": SERVICE,
            # --- Idempotent producer -------------------------------------
            # Kafka gives this producer an id and numbers every message.
            # If a retry arrives with a sequence number the broker has
            # already stored, the broker drops it -> no duplicates in the log.
            "enable.idempotence": True,
            # Wait until all in-sync replicas have the message (durability).
            "acks": "all",
            # Small batching window: better throughput, still feels instant.
            "linger.ms": 5,
        }
    )


def new_order(customer_id):
    return {
        "event_type": "OrderPlaced",
        "event_id": str(uuid.uuid4()),  # unique id used for de-duplication
        "order_id": random.randint(1000, 9999),
        "customer_id": customer_id,
        "product": random.choice(PRODUCTS),
        "amount": round(random.uniform(10, 500), 2),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def on_delivery(err, msg):
    """Called once Kafka confirms (or rejects) each message."""
    if err is not None:
        log(SERVICE, colour(f"delivery failed: {err}", "red"))
        return
    order = json.loads(msg.value())
    log(
        SERVICE,
        f"{partition_tag(msg.partition())} offset={msg.offset():<4} "
        f"key={msg.key().decode():<6} order #{order['order_id']} "
        f"{order['product']} ${order['amount']}",
    )


def send(producer, order):
    producer.produce(
        ORDERS_TOPIC,
        key=order["customer_id"],
        value=json.dumps(order),
        on_delivery=on_delivery,
    )
    producer.poll(0)  # serve delivery callbacks


def main():
    parser = argparse.ArgumentParser(description="Publish OrderPlaced events")
    parser.add_argument("--count", type=int, default=10, help="number of orders")
    parser.add_argument("--customer", help="always use this customer (e.g. alice)")
    parser.add_argument("--interval", type=float, default=0.3, help="seconds between orders")
    parser.add_argument("--forever", action="store_true", help="keep sending until Ctrl+C")
    parser.add_argument(
        "--duplicate",
        action="store_true",
        help="send every order TWICE with the same event_id (simulates a client resend)",
    )
    args = parser.parse_args()

    producer = build_producer()
    log(SERVICE, colour(f"connected to {BOOTSTRAP_SERVERS}", "grey"))

    sent = 0
    try:
        while args.forever or sent < args.count:
            order = new_order(args.customer or random.choice(CUSTOMERS))
            send(producer, order)
            if args.duplicate:
                # Same event (same event_id) published again, like an
                # application that resent a request after a timeout.
                # The broker cannot know it is a duplicate -> consumers must
                # be idempotent. See payment_service/consumer.py.
                send(producer, order)
                log(SERVICE, colour(f"re-sent event {order['event_id'][:8]} (duplicate!)", "yellow"))
            sent += 1
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
        log(SERVICE, colour(f"done, {sent} orders published", "green"))


if __name__ == "__main__":
    main()
