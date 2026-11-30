"""
Payment service = CONSUMER GROUP "payment-service".

Run it several times (in different terminals) to see Kafka split the
partitions between the instances, and re-balance when one stops.

Key ideas shown here:
  * Consumer group: instances with the same group.id SHARE the partitions.
  * Manual offset commit: we commit the offset only AFTER the payment is saved
    (at-least-once delivery). If we crash in between, Kafka re-delivers.
  * Idempotent consumer: re-delivered events are detected via event_id and
    the customer is never charged twice (see store.py).

Examples:
  python -m payment_service.consumer --name payment-1
  python -m payment_service.consumer --name payment-2 --delay 1
  python -m payment_service.consumer --name payment-1 --crash-after 3
"""

import argparse
import json
import os
import time

from confluent_kafka import Consumer, KafkaException

from common import control
from common.config import BOOTSTRAP_SERVERS, ORDERS_TOPIC, PAYMENT_GROUP
from common.console import colour, log, partition_tag
from payment_service import store


def main():
    parser = argparse.ArgumentParser(description="Payment service (idempotent consumer)")
    parser.add_argument("--name", default=f"payment-{os.getpid()}", help="instance name")
    parser.add_argument("--delay", type=float, default=0.0, help="seconds per message (simulate slow work)")
    parser.add_argument(
        "--crash-after",
        type=int,
        default=0,
        help="crash right after charging the N-th payment, BEFORE committing its offset",
    )
    args = parser.parse_args()
    me = args.name

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": PAYMENT_GROUP,
            "client.id": me,
            # New group starts from the oldest message in the topic.
            "auto.offset.reset": "earliest",
            # We decide when an offset is committed (after the DB write).
            "enable.auto.commit": False,
            # If an instance dies without saying goodbye, the group notices
            # after 10 s (default is 45 s - too slow for a live demo).
            "session.timeout.ms": 10000,
            "heartbeat.interval.ms": 3000,
        }
    )

    def on_assign(_consumer, partitions):
        ids = sorted(p.partition for p in partitions)
        log(me, colour(f"REBALANCE -> I now own partitions {ids}", "green"))

    def on_revoke(_consumer, partitions):
        ids = sorted(p.partition for p in partitions)
        log(me, colour(f"REBALANCE -> giving back partitions {ids}", "yellow"))

    consumer.subscribe([ORDERS_TOPIC], on_assign=on_assign, on_revoke=on_revoke)
    db = store.connect()
    log(me, colour(f"joined group '{PAYMENT_GROUP}', waiting for partitions...", "grey"))

    control.clear_flags(me)
    charged = 0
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
            where = f"{partition_tag(msg.partition())} offset={msg.offset():<4}"

            new_charge = store.charge_once(db, order, msg.partition(), msg.offset(), me)
            if new_charge:
                charged += 1
                log(
                    me,
                    f"{where} {colour('CHARGED', 'green')} {order['customer_id']:<6} "
                    f"${order['amount']:<7} order #{order['order_id']} "
                    f"(event {order['event_id'][:8]})",
                )
            else:
                store.record_duplicate(db, order, msg.partition(), msg.offset(), me)
                log(
                    me,
                    f"{where} {colour('DUPLICATE detected -> skipped', 'red')} "
                    f"event {order['event_id'][:8]} was already charged",
                )

            if args.delay:
                time.sleep(args.delay)

            crash_requested = args.crash_after and charged >= args.crash_after
            if new_charge and control.take_flag(me, "crash"):  # dashboard "Crash" button
                crash_requested = True
            if crash_requested:
                log(me, colour("CRASH! (payment saved, offset NOT committed)", "red"))
                os._exit(1)  # die instantly, like a power cut

            # Tell Kafka: "everything up to this message is done".
            consumer.commit(message=msg, asynchronous=False)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()  # leave the group cleanly -> immediate rebalance
        log(me, colour("left the group", "grey"))


if __name__ == "__main__":
    main()
