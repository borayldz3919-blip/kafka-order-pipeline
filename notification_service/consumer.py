"""
Notification service = CONSUMER GROUP "notification-service".

It reads the SAME `orders` topic as the payment service, but because it uses
a DIFFERENT group.id it gets its own copy of every event and keeps its own
offsets. The order service does not even know this service exists:
adding new consumers needs zero changes on the producer side.

Examples:
  python -m notification_service.consumer
  python -m notification_service.consumer --from-beginning   # replay everything
"""

import argparse
import json

from confluent_kafka import Consumer, KafkaException, OFFSET_BEGINNING

from common import control
from common.config import BOOTSTRAP_SERVERS, NOTIFICATION_GROUP, ORDERS_TOPIC
from common.console import colour, log, partition_tag

SERVICE = "notification-service"


def main():
    parser = argparse.ArgumentParser(description="Notification service")
    parser.add_argument(
        "--from-beginning",
        action="store_true",
        help="rewind this group's offsets to the start of the topic (replay)",
    )
    parser.add_argument("--group", default=NOTIFICATION_GROUP, help="consumer group id")
    parser.add_argument("--name", default=SERVICE, help="instance name")
    args = parser.parse_args()
    me = args.name

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": args.group,
            "client.id": me,
            "auto.offset.reset": "earliest",
            # Sending an e-mail twice is annoying but harmless, so here we let
            # Kafka commit offsets automatically every few seconds.
            "enable.auto.commit": True,
            "session.timeout.ms": 10000,
        }
    )

    def on_assign(c, partitions):
        if args.from_beginning:
            # Replay: Kafka keeps events after they are read, so we can
            # simply move our position back to offset 0.
            for p in partitions:
                p.offset = OFFSET_BEGINNING
            c.assign(partitions)
            log(me, colour("REPLAY -> rewinding to the beginning of every partition", "yellow"))
        ids = sorted(p.partition for p in partitions)
        log(me, colour(f"REBALANCE -> I now own partitions {ids}", "green"))

    consumer.subscribe([ORDERS_TOPIC], on_assign=on_assign)
    log(me, colour(f"joined group '{args.group}'", "grey"))

    control.clear_flags(me)
    try:
        while True:
            if control.take_flag(me, "stop"):  # clean stop requested by the dashboard
                break
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            order = json.loads(msg.value())
            log(
                me,
                f"{partition_tag(msg.partition())} offset={msg.offset():<4} "
                f"{colour('EMAIL', 'blue')} to {order['customer_id']}@example.com: "
                f"\"Your order #{order['order_id']} ({order['product']}) is confirmed\"",
            )
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        log(me, colour("left the group", "grey"))


if __name__ == "__main__":
    main()
