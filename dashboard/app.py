"""
Web demo panel: http://localhost:5000

One page to drive the whole demo with buttons and watch Kafka live:
  * send orders, duplicates, or a continuous stream (producer)
  * start / stop / crash payment-service instances (real separate processes)
  * start / replay the notification service
  * stop / start a Kafka broker (docker)
  * see partitions, who owns them, lag, and what was charged

  python -m dashboard.app
"""

import json
import logging
import os
import re
import subprocess
import sys
import threading
import time
from collections import deque
from datetime import datetime

from confluent_kafka import OFFSET_BEGINNING, Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from flask import Flask, jsonify, request, send_from_directory

from common import control
from common.config import (
    BOOTSTRAP_SERVERS,
    CUSTOMERS,
    NOTIFICATION_GROUP,
    ORDERS_PARTITIONS,
    ORDERS_TOPIC,
    PAYMENT_GROUP,
    REPLICATION_FACTOR,
)
from order_service.producer import build_producer, new_order
from payment_service import store

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATIC = os.path.join(ROOT, "dashboard", "static")
ANSI = re.compile(r"\x1b\[[0-9;]*m")
BROKERS = {1: "kafka-1", 2: "kafka-2", 3: "kafka-3"}

app = Flask(__name__, static_folder=None)
logging.getLogger("werkzeug").setLevel(logging.ERROR)  # no log line for every page refresh


# --------------------------------------------------------------------------
# Child processes: each payment / notification instance is a REAL process
# --------------------------------------------------------------------------
class Instance:
    def __init__(self, name, module):
        self.name = name
        self.module = module
        self.proc = None
        self.status = "stopped"  # stopped | starting | running | stopping | crashed
        self.lines = deque(maxlen=60)
        self.lock = threading.Lock()

    def start(self, *extra):
        with self.lock:
            if self.proc and self.proc.poll() is None:
                return
            control.clear_flags(self.name)
            env = dict(os.environ, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8")
            self.proc = subprocess.Popen(
                [sys.executable, "-m", self.module, "--name", self.name, *extra],
                cwd=ROOT,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            self.status = "starting"
            threading.Thread(target=self._read, args=(self.proc,), daemon=True).start()

    def _read(self, proc):
        for raw in proc.stdout:
            line = ANSI.sub("", raw.rstrip())
            if line.startswith("%"):  # librdkafka connection noise (e.g. while a broker is down)
                continue
            # drop the "HH:MM:SS name " prefix, keep time + message
            parts = line.split(" ", 2)
            if len(parts) == 3 and parts[1] == self.name:
                line = f"{parts[0]} {parts[2]}"
            self.lines.append(line)
            if "REBALANCE" in line or "CHARGED" in line or "EMAIL" in line:
                self.status = "running" if self.status == "starting" else self.status
        rc = proc.wait()
        if self.status == "stopping" or rc == 0:
            self.status = "stopped"
        else:
            self.status = "crashed"

    def stop(self):
        if not self.proc or self.proc.poll() is not None:
            self.status = "stopped" if self.status != "crashed" else "crashed"
            return
        self.status = "stopping"
        control.raise_flag(self.name, "stop")  # ask for a clean exit (leaves the group)

        def force_later(proc):
            try:
                proc.wait(timeout=12)
            except subprocess.TimeoutExpired:
                proc.kill()

        threading.Thread(target=force_later, args=(self.proc,), daemon=True).start()

    def crash_on_next_payment(self):
        control.raise_flag(self.name, "crash")
        self.lines.append(time.strftime("%H:%M:%S") + " [dashboard] will crash after the next payment...")

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def to_json(self):
        return {"name": self.name, "status": self.status, "log": list(self.lines)[-14:]}


INSTANCES = {
    "payment-1": Instance("payment-1", "payment_service.consumer"),
    "payment-2": Instance("payment-2", "payment_service.consumer"),
    "payment-3": Instance("payment-3", "payment_service.consumer"),
    "notification": Instance("notification", "notification_service.consumer"),
}


# --------------------------------------------------------------------------
# Observer: reads the topic with its own group to show what is in each partition
# --------------------------------------------------------------------------
class Observer:
    def __init__(self):
        self.recent = {p: deque(maxlen=8) for p in range(ORDERS_PARTITIONS)}
        self.seen = set()
        self.lock = threading.Lock()
        self.reassign = False

    def clear(self):
        with self.lock:
            for d in self.recent.values():
                d.clear()
            self.seen.clear()
        self.reassign = True

    def run(self):
        # assign() instead of subscribe(): the observer reads every partition
        # but never joins a consumer group, so it does not show up in Kafka UI.
        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": "dashboard-observer",
                "enable.auto.commit": False,
            }
        )
        assigned = False
        while True:
            if self.reassign or not assigned:
                try:
                    meta = consumer.list_topics(ORDERS_TOPIC, timeout=5)
                    tmeta = meta.topics.get(ORDERS_TOPIC)
                    if tmeta is None or tmeta.error or not tmeta.partitions:
                        time.sleep(1)
                        continue
                    consumer.assign(
                        [TopicPartition(ORDERS_TOPIC, p, OFFSET_BEGINNING) for p in tmeta.partitions]
                    )
                    assigned, self.reassign = True, False
                except Exception:
                    time.sleep(1)
                    continue
            msg = consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            try:
                order = json.loads(msg.value())
            except ValueError:
                continue
            with self.lock:
                dup = order.get("event_id") in self.seen
                self.seen.add(order.get("event_id"))
                self.recent.setdefault(msg.partition(), deque(maxlen=8)).append(
                    {
                        "offset": msg.offset(),
                        "customer": order.get("customer_id"),
                        "order_id": order.get("order_id"),
                        "amount": order.get("amount"),
                        "product": order.get("product"),
                        "event": str(order.get("event_id"))[:8],
                        "dup": dup,
                    }
                )

    def snapshot(self):
        with self.lock:
            return {p: list(d) for p, d in self.recent.items()}


OBSERVER = Observer()


# --------------------------------------------------------------------------
# Producer (in this process)
# --------------------------------------------------------------------------
PRODUCER = build_producer()
SENT = deque(maxlen=12)
STREAM = {"on": False}


def _on_sent(err, msg):
    if err is not None:
        SENT.append({"error": str(err)})
        return
    order = json.loads(msg.value())
    SENT.append(
        {
            "time": time.strftime("%H:%M:%S"),
            "partition": msg.partition(),
            "offset": msg.offset(),
            "customer": order["customer_id"],
            "order_id": order["order_id"],
            "amount": order["amount"],
            "event": order["event_id"][:8],
        }
    )


def produce(order):
    PRODUCER.produce(ORDERS_TOPIC, key=order["customer_id"], value=json.dumps(order), on_delivery=_on_sent)
    PRODUCER.poll(0)


def producer_loop():
    import random

    while True:
        if STREAM["on"]:
            produce(new_order(random.choice(CUSTOMERS)))
        PRODUCER.poll(0.1)
        time.sleep(1.0 if STREAM["on"] else 0.2)


# --------------------------------------------------------------------------
# State collector: asks Kafka every second, the page reads the cached result
# --------------------------------------------------------------------------
STATE = {"ok": False, "error": "starting..."}


def ensure_topic(admin):
    topic = NewTopic(
        ORDERS_TOPIC,
        num_partitions=ORDERS_PARTITIONS,
        replication_factor=REPLICATION_FACTOR,
        config={"min.insync.replicas": "2"},
    )
    for _, fut in admin.create_topics([topic]).items():
        try:
            fut.result()
        except Exception as e:  # already exists is fine
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise


def local_time(iso_utc):
    """Stored times are UTC; show them in the computer's local time."""
    try:
        return datetime.fromisoformat(iso_utc).astimezone().strftime("%H:%M:%S")
    except ValueError:
        return iso_utc[11:19]


EMPTY_GROUP = {"state": "UNKNOWN", "members": [], "owners": {}, "committed": {}}


def group_info(admin, group, partitions):
    desc = admin.describe_consumer_groups([group])[group].result(timeout=5)
    owners = {}
    members = []
    for m in desc.members:
        mine = sorted(tp.partition for tp in m.assignment.topic_partitions)
        members.append({"name": m.client_id, "partitions": mine})
        for p in mine:
            owners[p] = m.client_id
    req = ConsumerGroupTopicPartitions(group, [TopicPartition(ORDERS_TOPIC, p) for p in partitions])
    committed = {
        tp.partition: tp.offset
        for tp in admin.list_consumer_group_offsets([req])[group].result(timeout=5).topic_partitions
    }
    return {"state": desc.state.name, "members": members, "owners": owners, "committed": committed}


def collector_loop():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    probe = Consumer({"bootstrap.servers": BOOTSTRAP_SERVERS, "group.id": "dashboard-probe"})
    db = store.connect()
    topic_ready = False
    last_end = {}
    groups = {}
    failures = 0
    while True:
        try:
            if not topic_ready:
                ensure_topic(admin)
                topic_ready = True

            meta = admin.list_topics(ORDERS_TOPIC, timeout=5)
            alive = sorted(meta.brokers)
            tmeta = meta.topics.get(ORDERS_TOPIC)
            pids = sorted(tmeta.partitions) if tmeta and not tmeta.error else []

            # Group lookups can fail for a moment while a group coordinator moves
            # between brokers (restart, leader rebalance). Keep the last good answer.
            group_errors = 0
            for name in (PAYMENT_GROUP, NOTIFICATION_GROUP):
                try:
                    groups[name] = group_info(admin, name, pids)
                except Exception:
                    group_errors += 1
                    groups.setdefault(name, EMPTY_GROUP)
            if group_errors:
                failures += 1
                if failures >= 3:  # start over with a fresh client (fresh coordinator lookup)
                    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
                    failures = 0
            else:
                failures = 0
            pay, notif = groups[PAYMENT_GROUP], groups[NOTIFICATION_GROUP]
            recent = OBSERVER.snapshot()

            partitions = []
            for p in pids:
                pm = tmeta.partitions[p]
                try:
                    _, end = probe.get_watermark_offsets(TopicPartition(ORDERS_TOPIC, p), timeout=2)
                    last_end[p] = end
                except Exception:  # leader moving after a broker failure
                    end = last_end.get(p, 0)
                done = pay["committed"].get(p, -1)
                partitions.append(
                    {
                        "id": p,
                        "leader": pm.leader,
                        "replicas": pm.replicas,
                        "isr": pm.isrs,
                        "end": end,
                        "committed": done if done >= 0 else None,
                        "lag": end - done if done >= 0 else end,
                        "owner": pay["owners"].get(p),
                        "messages": recent.get(p, []),
                    }
                )

            total, distinct = db.execute(
                "SELECT COUNT(*), COUNT(DISTINCT event_id) FROM payments"
            ).fetchone()
            dups = db.execute("SELECT COUNT(*) FROM duplicates_skipped").fetchone()[0]
            per_customer = [
                {"customer": c, "count": n, "total": t}
                for c, n, t in db.execute(
                    "SELECT customer_id, COUNT(*), ROUND(SUM(amount), 2) FROM payments "
                    "GROUP BY customer_id ORDER BY customer_id"
                )
            ]
            per_instance = [
                {"name": i, "count": n}
                for i, n in db.execute(
                    "SELECT processed_by, COUNT(*) FROM payments GROUP BY processed_by ORDER BY processed_by"
                )
            ]
            recent_dups = [
                {"time": local_time(t), "customer": c, "order_id": o, "event": e[:8], "by": b}
                for t, c, o, e, b in db.execute(
                    "SELECT skipped_at, customer_id, order_id, event_id, processed_by "
                    "FROM duplicates_skipped ORDER BY id DESC LIMIT 5"
                )
            ]

            STATE.clear()
            STATE.update(
                {
                    "ok": True,
                    "brokers": [{"id": b, "name": n, "up": b in alive} for b, n in BROKERS.items()],
                    "partitions": partitions,
                    "payment_group": {"state": pay["state"], "members": pay["members"]},
                    "notification_group": {"state": notif["state"], "members": notif["members"]},
                    "payments": {
                        "total": total,
                        "distinct": distinct,
                        "duplicates": dups,
                        "per_customer": per_customer,
                        "per_instance": per_instance,
                        "recent_duplicates": recent_dups,
                    },
                }
            )
        except Exception as e:  # Kafka not up yet, broker restarting, ...
            STATE["ok"] = False
            STATE["error"] = str(e)
        time.sleep(1)


# --------------------------------------------------------------------------
# HTTP API
# --------------------------------------------------------------------------
@app.get("/")
def index():
    return send_from_directory(STATIC, "index.html")


@app.get("/api/state")
def state():
    out = dict(STATE)
    out["instances"] = {n: i.to_json() for n, i in INSTANCES.items()}
    out["sent"] = list(SENT)[::-1]
    out["stream"] = STREAM["on"]
    out["customers"] = CUSTOMERS
    return jsonify(out)


@app.post("/api/send")
def send():
    import random

    body = request.get_json(silent=True) or {}
    count = max(1, min(int(body.get("count", 1)), 50))
    customer = body.get("customer") or None
    duplicate = bool(body.get("duplicate"))
    for _ in range(count):
        order = new_order(customer or random.choice(CUSTOMERS))
        produce(order)
        if duplicate:
            produce(order)  # same event_id again -> consumers must be idempotent
    PRODUCER.flush(5)
    return jsonify(ok=True)


@app.post("/api/stream")
def stream():
    STREAM["on"] = bool((request.get_json(silent=True) or {}).get("on"))
    return jsonify(ok=True, on=STREAM["on"])


@app.post("/api/instance/<name>/<action>")
def instance(name, action):
    inst = INSTANCES.get(name)
    if inst is None:
        return jsonify(ok=False, error="unknown instance"), 404
    if action == "start":
        inst.start()
    elif action == "stop":
        inst.stop()
    elif action == "crash":
        inst.crash_on_next_payment()
    elif action == "replay":
        def replay():
            inst.stop()
            if inst.proc:
                inst.proc.wait(timeout=15)
            inst.start("--from-beginning")
        threading.Thread(target=replay, daemon=True).start()
    else:
        return jsonify(ok=False, error="unknown action"), 400
    return jsonify(ok=True)


@app.post("/api/broker/<int:broker_id>/<action>")
def broker(broker_id, action):
    container = BROKERS.get(broker_id)
    if container is None or action not in ("stop", "start"):
        return jsonify(ok=False), 400
    threading.Thread(
        target=subprocess.run, args=(["docker", action, container],), kwargs={"capture_output": True}, daemon=True
    ).start()
    return jsonify(ok=True)


@app.post("/api/reset")
def reset():
    """Stop every service, wipe payments, delete and recreate the topic."""
    STREAM["on"] = False
    for inst in INSTANCES.values():
        inst.stop()
    for inst in INSTANCES.values():
        if inst.proc:
            try:
                inst.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                inst.proc.kill()
        inst.lines.clear()
        inst.status = "stopped"
    store.reset()
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    for _, fut in admin.delete_topics([ORDERS_TOPIC]).items():
        try:
            fut.result()
        except Exception:
            pass
    time.sleep(3)
    ensure_topic(admin)
    OBSERVER.clear()
    SENT.clear()
    return jsonify(ok=True)


def shutdown_children():
    for inst in INSTANCES.values():
        if inst.alive():
            inst.stop()
    deadline = time.time() + 12
    for inst in INSTANCES.values():
        if inst.proc and inst.proc.poll() is None:
            try:
                inst.proc.wait(timeout=max(0.1, deadline - time.time()))
            except subprocess.TimeoutExpired:
                inst.proc.kill()


def main():
    for target in (OBSERVER.run, collector_loop, producer_loop):
        threading.Thread(target=target, daemon=True).start()
    print("\n  Kafka demo panel:  http://localhost:5000\n  Kafka UI:          http://localhost:8080\n")
    try:
        app.run(host="127.0.0.1", port=5000, threaded=True, use_reloader=False)
    finally:
        print("stopping services...")
        shutdown_children()


if __name__ == "__main__":
    main()
