"""
Show what the payment service actually charged - the proof that duplicates
were never charged twice.

  python -m scripts.payments_report
  python -m scripts.payments_report --reset   # empty the payments table
"""

import argparse

from common.console import colour
from payment_service import store


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--reset", action="store_true", help="delete all stored payments")
    args = parser.parse_args()

    if args.reset:
        store.reset()
        print(colour("payments table emptied", "yellow"))
        return

    db = store.connect()
    total, unique = db.execute(
        "SELECT COUNT(*), COUNT(DISTINCT event_id) FROM payments"
    ).fetchone()

    print(colour("\nPayments per customer", "bold"))
    print(f"  {'customer':<10}{'payments':>10}{'total $':>12}")
    for customer, count, amount in db.execute(
        "SELECT customer_id, COUNT(*), ROUND(SUM(amount), 2) "
        "FROM payments GROUP BY customer_id ORDER BY customer_id"
    ):
        print(f"  {customer:<10}{count:>10}{amount:>12}")

    print(colour("\nWork done per instance", "bold"))
    for instance, count, parts in db.execute(
        "SELECT processed_by, COUNT(*), GROUP_CONCAT(DISTINCT partition) "
        "FROM payments GROUP BY processed_by ORDER BY processed_by"
    ):
        print(f"  {instance:<14} {count:>4} payments   partitions [{parts}]")

    print()
    print(f"  rows in payments table : {total}")
    print(f"  distinct event ids     : {unique}")
    ok = total == unique
    print("  " + colour("OK - no event was charged twice" if ok else "PROBLEM - double charge!",
                        "green" if ok else "red"))
    print()


if __name__ == "__main__":
    main()
