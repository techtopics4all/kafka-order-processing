"""Payment service: reads orders, charges them, and publishes what happened.

Usage: python payment_service.py [NAME]
"""
import sqlite3
import sys

from confluent_kafka import Consumer, Producer

from common import (BOOTSTRAP, DLQ, MAX_ATTEMPTS, ORDERS, PAYMENTS, RETRY,
                    from_bytes, get_header, to_bytes)
from fake_gateway import PermanentError, TemporaryError, charge

NAME = sys.argv[1] if len(sys.argv) > 1 else "payment-1"


def where_next(error: Exception, attempt: int) -> str:
    """Pick the topic for an order whose payment failed."""
    if isinstance(error, TemporaryError) and attempt < MAX_ATTEMPTS:
        return RETRY
    return DLQ


def handle(msg, producer, db):
    order = from_bytes(msg.value())
    order_id = order["order_id"]
    attempt = int(get_header(msg, "attempt", "1"))

    seen = db.execute("SELECT 1 FROM charged WHERE order_id = ?", (order_id,))
    if seen.fetchone():
        print(f"[{NAME}] {order_id} already charged, skipping the duplicate")
        return

    try:
        payment_id = charge(order, attempt)
    except (TemporaryError, PermanentError) as error:
        topic = where_next(error, attempt)
        next_attempt = attempt + 1 if topic == RETRY else attempt
        producer.produce(topic, key=msg.key(), value=msg.value(),
                         headers={"attempt": str(next_attempt), "error": str(error)})
        print(f"[{NAME}] {order_id} attempt {attempt} failed: {error} -> {topic}")
        return

    db.execute("INSERT INTO charged (order_id) VALUES (?)", (order_id,))
    db.commit()
    event = {"order_id": order_id, "customer_id": order["customer_id"],
             "total": order["total"], "payment_id": payment_id}
    producer.produce(PAYMENTS, key=msg.key(), value=to_bytes(event))
    print(f"[{NAME}] {order_id} paid {order['total']:.2f} "
          f"(partition {msg.partition()}, offset {msg.offset()}, attempt {attempt})")


def on_assign(consumer, partitions):
    print(f"[{NAME}] assigned partitions {[p.partition for p in partitions]}")


def main():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "payment-service",
        "client.id": NAME,                # shows up in Kafka's tools
        "auto.offset.reset": "earliest",  # a brand new group starts at the oldest order
        "enable.auto.commit": False,      # we commit, and only after the work is done
    })
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all",
                         "enable.idempotence": True})
    db = sqlite3.connect("payments.db")
    db.execute("CREATE TABLE IF NOT EXISTS charged (order_id TEXT PRIMARY KEY)")

    consumer.subscribe([ORDERS], on_assign=on_assign)
    try:
        while True:
            msg = consumer.poll(1.0)        # wait up to 1 second for a message
            if msg is None:
                continue
            if msg.error():
                print(f"[{NAME}] error: {msg.error()}")
                continue
            handle(msg, producer, db)
            producer.flush()                # make sure our events are stored...
            consumer.commit(message=msg, asynchronous=False)  # ...then move the offset
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()                    # leave the group cleanly


if __name__ == "__main__":
    main()
