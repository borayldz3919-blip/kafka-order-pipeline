"""
Create the `orders` topic (6 partitions, replication factor 3) and print
where every partition lives.

  python -m scripts.setup_topics            # create if missing, then describe
  python -m scripts.setup_topics --recreate # delete + create (clean demo)
"""

import argparse
import time

from confluent_kafka.admin import AdminClient, NewTopic

from common.config import BOOTSTRAP_SERVERS, ORDERS_PARTITIONS, ORDERS_TOPIC, REPLICATION_FACTOR
from common.console import colour, partition_tag


def describe(admin):
    # A freshly created topic needs a moment to appear in the metadata.
    for _ in range(10):
        meta = admin.list_topics(timeout=10)
        t = meta.topics.get(ORDERS_TOPIC)
        if t is not None and not t.error and t.partitions:
            break
        time.sleep(1)
    print(colour(f"\nCluster has {len(meta.brokers)} brokers: "
                 f"{sorted(meta.brokers)}", "bold"))
    topic = meta.topics.get(ORDERS_TOPIC)
    if topic is None or topic.error:
        print(colour(f"topic '{ORDERS_TOPIC}' not found", "red"))
        return
    print(colour(f"Topic '{ORDERS_TOPIC}' has {len(topic.partitions)} partitions\n", "bold"))
    for pid in sorted(topic.partitions):
        p = topic.partitions[pid]
        print(f"  {partition_tag(pid)} leader=broker-{p.leader}  "
              f"replicas={p.replicas}  in-sync={p.isrs}")
    print()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--recreate", action="store_true", help="delete and create the topic again")
    args = parser.parse_args()

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    if args.recreate:
        for topic, fut in admin.delete_topics([ORDERS_TOPIC]).items():
            try:
                fut.result()
                print(colour(f"deleted topic '{topic}'", "yellow"))
            except Exception as e:
                print(colour(f"delete skipped: {e}", "grey"))
        time.sleep(3)  # give the cluster a moment to forget the topic

    new_topic = NewTopic(
        ORDERS_TOPIC,
        num_partitions=ORDERS_PARTITIONS,
        replication_factor=REPLICATION_FACTOR,
        config={"min.insync.replicas": "2"},
    )
    for topic, fut in admin.create_topics([new_topic]).items():
        try:
            fut.result()
            print(colour(f"created topic '{topic}' "
                         f"({ORDERS_PARTITIONS} partitions, RF={REPLICATION_FACTOR})", "green"))
        except Exception as e:
            if "TOPIC_ALREADY_EXISTS" in str(e):
                print(colour(f"topic '{topic}' already exists", "grey"))
            else:
                raise

    describe(admin)


if __name__ == "__main__":
    main()
