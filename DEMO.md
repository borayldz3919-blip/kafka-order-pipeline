# Live demo script

> **Easiest way: the web panel.** Double-click `start_demo.bat` (or run
> `python -m dashboard.app`) and open http://localhost:5000. Every scene below
> has a button there:
>
> | Scene | Panel buttons |
> |---|---|
> | 1. Cluster and partitions | header (3 brokers) and the Partitions card |
> | 2. Keys and partitions | choose `alice`, then **Send 5 for this customer**, then **Send 5 orders** |
> | 3. Two consumer groups | **Start** payment-1 and notification, then **Stream 1 order / s** |
> | 4. Scaling and rebalance | **Start** payment-2 and payment-3, then **Stop** one, and watch the *owner* column |
> | 5a. Duplicate event | **Send the same event twice**: a DUP chip appears and the "duplicates caught" counter goes up |
> | 5b. Crash before commit | with only payment-1 running: **Crash on next payment**, then **Send 1 order**, then **Restart**. The duplicate is caught after about 10 s |
> | 6. Broker failure / replay | **stop** next to broker-2, then **start**; **Replay from offset 0** on notification |
>
> Before presenting, press **Reset demo** for a clean state.
> The terminal version below shows the same things and is the backup plan.

About **10 minutes**. Use 4 terminals side by side, all opened in the project
folder with the virtual environment activated, plus a browser tab with
**http://localhost:8080** (Kafka UI).

| Terminal | Role |
|---|---|
| T1 | payment-1 |
| T2 | payment-2 / payment-3 |
| T3 | notification-service |
| T4 | producer and scripts |

---

## 0. Before the presentation (do this 10 minutes early)

```bash
docker compose up -d
docker compose ps                         # all 3 brokers "healthy"
python -m scripts.setup_topics --recreate # clean topic
python -m scripts.payments_report --reset # clean payments table
```

Open Kafka UI and check that you can see the cluster with **3 brokers**.

---

## Scene 1: The cluster and partitions (about 1 minute)

**T4**
```bash
python -m scripts.setup_topics
```

**Point out:**
* 3 brokers, and the `orders` topic with **6 partitions**.
* Every partition has a **leader** and **replicas on all 3 brokers**. If a broker dies, a replica takes over (Scene 6).

---

## Scene 2: Keys decide the partition (about 1.5 minutes)

**T4**
```bash
python -m order_service.producer --count 5 --customer alice
python -m order_service.producer --count 12
```

**Point out:**
* All of alice's orders go to the **same partition** with increasing offsets. That is how per-customer ordering is guaranteed.
* With random customers, each customer always gets the same partition colour.
* In Kafka UI, open **Topics, then orders, then Messages** and filter by partition to show the stored events.
* Events are **not deleted after reading**. They stay in the log (retention).

---

## Scene 3: Two consumer groups, one stream (about 1.5 minutes)

**T1**
```bash
python -m payment_service.consumer --name payment-1
```
**T3**
```bash
python -m notification_service.consumer
```

Both start by processing the events from Scene 2: a new group starts from the beginning.

**T4**: keep orders flowing:
```bash
python -m order_service.producer --forever --interval 1
```

**Point out:**
* Every order is **charged** in T1 **and** **e-mailed** in T3. Different groups each get **every** event.
* payment-1 owns **all 6 partitions** because it is the only member of its group.
* The producer does not know about either consumer. You could add a third service without touching it.

---

## Scene 4: Scaling and rebalancing (about 2 minutes)

Keep the producer running.

**T2**
```bash
python -m payment_service.consumer --name payment-2
```

**Point out:** both instances print `REBALANCE`. payment-1 gives back 3 partitions and payment-2 takes them. Now each order is processed by **one** of them, never both.

In a new tab of **T4**, or after stopping the producer:
```bash
python -m scripts.group_status
```
This shows which instance owns which partition, the committed offsets and the **lag**.

Now press **Ctrl+C in T2** (stop payment-2). payment-1 gets its partitions back immediately. No order is lost.

**Explain (slide):** a partition belongs to only **one** consumer of a group, so with 6 partitions at most 6 instances work in parallel. A 7th instance would sit idle as a hot standby. To scale further, you add partitions.

*Optional, to show lag:* start `python -m payment_service.consumer --name slow --delay 2` and watch the lag grow in `group_status` or in Kafka UI (**Consumers**).

---

## Scene 5: Idempotency (about 2.5 minutes). The key scene.

Stop the producer (Ctrl+C in T4). Keep only **payment-1** running in T1.

### 5a. The same event arrives twice

**T4**
```bash
python -m order_service.producer --count 1 --duplicate
```

**T1 shows:**
```
CHARGED   alice  $123.45  order #4821 (event 5b0e7c1a)
DUPLICATE detected -> skipped  event 5b0e7c1a was already charged
```

**Explain:**
* The producer has `enable.idempotence=true`, so Kafka itself drops **network retries**. But here the *application* resent the event, so Kafka stores it twice, and **the consumer must be idempotent**.
* The payment and the "already processed" marker are one row: `event_id` is the PRIMARY KEY.

### 5b. Crash between "charge" and "commit offset"

**T1**: stop payment-1 (Ctrl+C), then restart it in crash mode:
```bash
python -m payment_service.consumer --name payment-1 --crash-after 1
```
**T4**
```bash
python -m order_service.producer --count 1
```
**T1** charges the order, then prints `CRASH! (payment saved, offset NOT committed)` and exits.

Restart it normally in **T1**:
```bash
python -m payment_service.consumer --name payment-1
```
After a few seconds (the session timeout), Kafka **re-delivers the same message**, because its offset was never committed. The service prints **DUPLICATE detected -> skipped**.

**T4**
```bash
python -m scripts.payments_report
```
The report ends with `OK - no event was charged twice`.

**Explain:** this is **at-least-once delivery plus an idempotent consumer**, which gives an *effectively exactly-once* result. This is the standard pattern in production systems.

---

## Scene 6: Fault tolerance and replay (about 1.5 minutes, optional)

### Broker failure
**T4**: start the producer again (`--forever --interval 1`). In a new terminal:
```bash
docker stop kafka-2
python -m scripts.setup_topics      # leaders moved, in-sync replicas shrank
```
Orders keep flowing, because 2 of 3 replicas are still in sync (`min.insync.replicas=2`).
```bash
docker start kafka-2
```

### Replay
**T3**: stop the notification service, then:
```bash
python -m notification_service.consumer --from-beginning
```
Every past event is read again. Kafka is a **log**, not a queue. New services can rebuild their state from history.

---

## After the demo

```bash
docker compose down -v      # stops the cluster and deletes all data
```

## If something goes wrong live

* **Brokers not ready**: `docker compose ps`, then `docker compose restart`.
* **Messy state**: `python -m scripts.setup_topics --recreate` and `python -m scripts.payments_report --reset`.
* **Total failure**: play the backup screen recording.
