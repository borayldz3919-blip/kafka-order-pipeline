"""
Print consumer group members, their partitions, committed offsets and LAG.
(Kafka UI shows the same thing; this is a terminal fallback.)

  python -m scripts.group_status
  python -m scripts.group_status --group notification-service
"""

import argparse

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient

from common.config import BOOTSTRAP_SERVERS, ORDERS_TOPIC, PAYMENT_GROUP
from common.console import colour, partition_tag


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--group", default=PAYMENT_GROUP)
    args = parser.parse_args()

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    meta = admin.list_topics(ORDERS_TOPIC, timeout=10)
    partitions = sorted(meta.topics[ORDERS_TOPIC].partitions)

    # Who owns which partition right now?
    group = admin.describe_consumer_groups([args.group])[args.group].result()
    owner = {}
    print(colour(f"\nGroup '{args.group}'  state={group.state.name}  "
                 f"members={len(group.members)}", "bold"))
    for m in group.members:
        mine = sorted(tp.partition for tp in m.assignment.topic_partitions)
        print(f"  {m.client_id:<24} partitions {mine}")
        for p in mine:
            owner[p] = m.client_id

    # Committed offset of the group vs. end of each partition = lag.
    request = ConsumerGroupTopicPartitions(
        args.group, [TopicPartition(ORDERS_TOPIC, p) for p in partitions]
    )
    committed = {
        tp.partition: tp.offset
        for tp in admin.list_consumer_group_offsets([request])[args.group].result().topic_partitions
    }
    probe = Consumer({"bootstrap.servers": BOOTSTRAP_SERVERS, "group.id": "lag-probe"})

    print(colour(f"\n  {'partition':<10}{'committed':>10}{'end':>8}{'lag':>6}   owner", "bold"))
    total_lag = 0
    for p in partitions:
        _, end = probe.get_watermark_offsets(TopicPartition(ORDERS_TOPIC, p), timeout=10)
        done = committed.get(p, -1)
        lag = end - done if done >= 0 else end
        total_lag += lag
        print(f"  {partition_tag(p)}      {done if done >= 0 else '-':>10}{end:>8}{lag:>6}   "
              f"{owner.get(p, colour('nobody', 'red'))}")
    probe.close()
    print(colour(f"\n  total lag: {total_lag} messages waiting\n", "yellow" if total_lag else "green"))


if __name__ == "__main__":
    main()
