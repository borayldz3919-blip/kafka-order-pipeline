# Kafka Order Pipeline

A small, runnable **event-driven order processing system** built on **Apache Kafka**.
It demonstrates the three core ideas of Kafka with live, observable behaviour:

| Concept | What you will see |
|---|---|
| **Partitions** | Orders are keyed by `customer_id`, so every order of one customer lands on the same partition and keeps its order. |
| **Consumers & consumer groups** | Two independent services read the same events. Instances of the same service share the partitions and re-balance when one joins or leaves. |
| **Idempotency** | The producer never writes a retry twice (`enable.idempotence=true`), and the payment service never charges a customer twice, even when Kafka re-delivers a message after a crash. |

> SE 4458 – Software Architecture & Design of Modern Large Scale Systems, Assignment 1

---

## Architecture

```mermaid
flowchart LR
    P["order-service<br/>(producer)"] -->|"OrderPlaced<br/>key = customer_id"| T

    subgraph K["Kafka cluster: 3 brokers, KRaft mode"]
        T["topic: orders<br/>6 partitions, replication factor 3"]
    end

    T --> G1
    T --> G2

    subgraph G1["consumer group: payment-service"]
        C1["payment-1"]
        C2["payment-2"]
        C3["payment-3"]
    end

    subgraph G2["consumer group: notification-service"]
        N1["notification"]
    end

    C1 & C2 & C3 --> DB[("payments.db<br/>event_id = PRIMARY KEY")]
```

* **order-service** publishes an `OrderPlaced` event for every order. It does not know who consumes it.
* **orders topic** has 6 partitions, each copied to all 3 brokers (replication factor 3, `min.insync.replicas=2`). One broker can fail without losing data or availability.
* **payment-service** charges the customer. Run 1 to 6 instances: Kafka divides the 6 partitions between them.
* **notification-service** sends a confirmation e-mail (printed to the terminal). Being a separate group, it receives every event too, with its own offsets.
* **Demo panel** (http://localhost:5000) is the web page used for the live demo: buttons to send orders, start/stop/crash services and stop brokers, with a live view of partitions, consumers and payments (see below).
* **Kafka UI** (http://localhost:8080) is an open-source tool ([Kafbat UI](https://github.com/kafbat/kafka-ui)) to browse the cluster itself: topics, partitions, messages, consumer groups and lag.

### Example event

```json
{
  "event_type": "OrderPlaced",
  "event_id": "5b0e7c1a-3c1d-4a43-9f43-0d8a5c1e9f20",
  "order_id": 4821,
  "customer_id": "alice",
  "product": "monitor",
  "amount": 249.9,
  "created_at": "2026-12-01T10:15:30+00:00"
}
```

---

## Key concepts in the code

### 1. Partitions and keys: `order_service/producer.py`

```python
producer.produce("orders", key=order["customer_id"], value=json.dumps(order))
```

Kafka hashes the key to choose a partition: `partition = hash(key) % 6`.
The same customer always maps to the same partition, and **ordering is guaranteed
inside a partition** (not across partitions).

### 2. Consumer groups and offsets: `payment_service/consumer.py`

```python
Consumer({"group.id": "payment-service", "enable.auto.commit": False, ...})
...
store.charge_once(db, order, ...)          # 1. do the work
consumer.commit(message=msg)               # 2. then commit the offset
```

* All instances with the same `group.id` share the topic's partitions. Each partition
  is owned by **exactly one** instance of the group, so the maximum parallelism of a
  group equals the number of partitions. A 7th instance would sit idle as a standby.
* Committing the offset **after** the work gives *at-least-once* delivery. If the
  service crashes between step 1 and step 2, Kafka delivers the message again.

### 3. Idempotency on both sides

**Producer side**, in `order_service/producer.py`:

```python
"enable.idempotence": True,   # broker drops retried duplicates (producer id + sequence number)
"acks": "all",                # wait for all in-sync replicas
```

**Consumer side**, in `payment_service/store.py`:

```sql
CREATE TABLE payments (event_id TEXT PRIMARY KEY, ...)
```

Charging and remembering *"this event is done"* is a single `INSERT` in a single
transaction. A re-delivered event violates the primary key and is skipped. The
customer is charged exactly once.

| Delivery guarantee | How | Risk |
|---|---|---|
| At-most-once | commit offset before processing | messages can be lost |
| **At-least-once** (used here) | commit offset after processing | duplicates, which are solved by the idempotent consumer |
| Exactly-once | Kafka transactions (read-process-write inside Kafka) | more complex, Kafka-to-Kafka only |

---

## Quick start

**Requirements:** Docker Desktop, and Python 3.9 or newer.

> **Note:** `localhost` means *your own computer*. The addresses below
> (http://localhost:5000 for the demo panel, http://localhost:8080 for Kafka UI)
> only open **after** you start the project on your machine with one of the options below.

### Option A: one click (Windows)

Double-click **`start_demo.bat`**. It starts the Kafka cluster, prepares Python,
creates the topic and opens the **demo panel** at http://localhost:5000.
`stop_demo.bat` shuts the cluster down.

### Option B: step by step

```bash
# 1. Start the Kafka cluster (3 brokers) and Kafka UI
docker compose up -d
docker compose ps            # wait until the brokers are "healthy" (~30-60 s)

# 2. Python environment
python -m venv .venv
# Windows:      .venv\Scripts\activate
# macOS/Linux:  source .venv/bin/activate
pip install -r requirements.txt

# 3. Create the topic (6 partitions, replication factor 3)
python -m scripts.setup_topics

# 4a. Web demo panel (starts/stops the services for you)
python -m dashboard.app          # then open http://localhost:5000

# 4b. ...or run the services yourself, each in its own terminal
python -m payment_service.consumer --name payment-1
python -m notification_service.consumer
python -m order_service.producer --forever --interval 1
```

Open **http://localhost:8080** to watch everything in Kafka UI.

### The demo panel

![demo panel](docs/dashboard.png)

`dashboard/app.py` is a small Flask app. Every payment and notification
instance it starts is a **real, separate Python process** running the same
code as above. The panel only sends them "stop" / "crash" signals and reads
their output. With it you can:

* send orders, a stream of orders, or the **same event twice**
* start, stop or **crash** payment-service instances and watch the partitions move
* replay the notification service from offset 0
* stop / start a Kafka broker and watch leaders and in-sync replicas change
* see charged payments, caught duplicates and the double-charge check

A full, step-by-step presentation script is in **[DEMO.md](DEMO.md)**.

### Useful commands

| Command | What it does |
|---|---|
| `python -m order_service.producer --count 6 --customer alice` | 6 orders for one customer (same partition) |
| `python -m order_service.producer --count 1 --duplicate` | send the same event twice |
| `python -m payment_service.consumer --name payment-2 --delay 1` | slow instance, which makes lag visible |
| `python -m payment_service.consumer --name payment-1 --crash-after 1` | crash after charging, before committing the offset |
| `python -m notification_service.consumer --from-beginning` | replay all events from offset 0 |
| `python -m scripts.group_status` | members, partitions, offsets and lag of a group |
| `python -m scripts.payments_report` | proof that no event was charged twice |
| `python -m scripts.setup_topics --recreate` | wipe the topic for a clean demo |
| `docker stop kafka-2` / `docker start kafka-2` | simulate a broker failure |
| `docker compose down -v` | stop everything and delete all data |

---

## Project structure

```
kafka-order-pipeline/
├── docker-compose.yml          # 3 Kafka brokers (KRaft) + Kafka UI
├── start_demo.bat              # Windows one-click start (cluster + panel)
├── stop_demo.bat
├── requirements.txt
├── common/
│   ├── config.py               # broker addresses, topic and group names
│   ├── console.py              # coloured terminal output
│   └── control.py              # stop / crash signals used by the panel
├── order_service/
│   └── producer.py             # idempotent producer, key = customer_id
├── payment_service/
│   ├── consumer.py             # consumer group, manual commits, crash simulation
│   └── store.py                # SQLite, event_id PRIMARY KEY = idempotency
├── notification_service/
│   └── consumer.py             # second consumer group, replay support
├── dashboard/
│   ├── app.py                  # Flask API, process control, Kafka state collector
│   └── static/index.html       # the live page
└── scripts/
    ├── setup_topics.py         # create and describe the topic
    ├── group_status.py         # partition assignment and lag
    └── payments_report.py      # double-charge check
```

---

## Troubleshooting

* **`python` is not found on Windows**: use `py` instead (`py -m venv .venv`).
* **Services print connection errors right after `docker compose up`**: the brokers are still starting. Wait until `docker compose ps` shows `healthy`.
* **A port is already in use (5000, 8080, 19092, 29092, 39092)**: stop the program using it, or change the left side of the port mapping in `docker-compose.yml`.
* **After a crash, the restarted instance waits a few seconds**: Kafka needs `session.timeout.ms` (10 s) to notice that the old instance is gone before it re-assigns its partitions.
* **Start from a clean state**: `python -m scripts.setup_topics --recreate` and `python -m scripts.payments_report --reset`.

## Tech stack

Apache Kafka 3.8 (KRaft) · Python 3 · Flask · [confluent-kafka](https://github.com/confluentinc/confluent-kafka-python) (librdkafka) · SQLite · Docker Compose · [Kafka UI](https://github.com/kafbat/kafka-ui)
