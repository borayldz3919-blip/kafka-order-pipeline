"""
Payment storage (SQLite) - this is where consumer-side IDEMPOTENCY lives.

The `payments` table uses the event_id as PRIMARY KEY. Charging a customer
and remembering "I already handled this event" is ONE insert in ONE
transaction, so:

  * first time we see an event  -> insert succeeds  -> customer is charged
  * same event delivered again  -> PRIMARY KEY clash -> we skip it

No matter how many times Kafka delivers a message, the customer is charged once.
"""

import os
import sqlite3
from datetime import datetime, timezone

from common.config import PAYMENTS_DB

SCHEMA = """
CREATE TABLE IF NOT EXISTS payments (
    event_id     TEXT PRIMARY KEY,
    order_id     INTEGER NOT NULL,
    customer_id  TEXT    NOT NULL,
    amount       REAL    NOT NULL,
    partition    INTEGER NOT NULL,
    kafka_offset INTEGER NOT NULL,
    processed_by TEXT    NOT NULL,
    charged_at   TEXT    NOT NULL
);
CREATE TABLE IF NOT EXISTS duplicates_skipped (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id     TEXT    NOT NULL,
    order_id     INTEGER NOT NULL,
    customer_id  TEXT    NOT NULL,
    amount       REAL    NOT NULL,
    partition    INTEGER NOT NULL,
    kafka_offset INTEGER NOT NULL,
    processed_by TEXT    NOT NULL,
    skipped_at   TEXT    NOT NULL
);
"""


def connect(path=PAYMENTS_DB):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    # Several payment-service instances may share this file during the demo.
    conn = sqlite3.connect(path, timeout=10)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(SCHEMA)
    conn.commit()
    return conn


def charge_once(conn, order, partition, offset, instance):
    """Charge the customer unless this event was already processed.

    Returns True if the customer was charged, False if it was a duplicate.
    """
    try:
        with conn:  # one transaction: commit on success, rollback on error
            conn.execute(
                "INSERT INTO payments VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    order["event_id"],
                    order["order_id"],
                    order["customer_id"],
                    order["amount"],
                    partition,
                    offset,
                    instance,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
        return True
    except sqlite3.IntegrityError:
        return False


def record_duplicate(conn, order, partition, offset, instance):
    """Only for reporting: remember that a duplicate was caught and skipped."""
    with conn:
        conn.execute(
            "INSERT INTO duplicates_skipped (event_id, order_id, customer_id, amount, "
            "partition, kafka_offset, processed_by, skipped_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                order["event_id"],
                order["order_id"],
                order["customer_id"],
                order["amount"],
                partition,
                offset,
                instance,
                datetime.now(timezone.utc).isoformat(),
            ),
        )


def reset(path=PAYMENTS_DB):
    if os.path.exists(path):
        conn = connect(path)
        with conn:
            conn.execute("DELETE FROM payments")
            conn.execute("DELETE FROM duplicates_skipped")
        conn.close()
