"""Shared settings for every service in the demo."""

import os

# Our services run on the host machine and talk to the brokers through
# the EXTERNAL listeners published by docker-compose.yml.
BOOTSTRAP_SERVERS = os.getenv(
    "BOOTSTRAP_SERVERS", "localhost:19092,localhost:29092,localhost:39092"
)

ORDERS_TOPIC = "orders"
ORDERS_PARTITIONS = 6
REPLICATION_FACTOR = 3

PAYMENT_GROUP = "payment-service"
NOTIFICATION_GROUP = "notification-service"

# SQLite file used by the payment service to remember processed events.
PAYMENTS_DB = os.getenv(
    "PAYMENTS_DB",
    os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "payments.db"),
)

CUSTOMERS = ["alice", "bob", "carol", "dave", "erin", "frank"]
