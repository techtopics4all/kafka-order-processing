"""Notification service: tells customers their payment went through.

Usage: python notification_service.py
"""
from confluent_kafka import Consumer

from common import BOOTSTRAP, PAYMENTS, from_bytes


def main():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "notification-service",   # its own group, so it gets every event
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([PAYMENTS])
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            event = from_bytes(msg.value())
            print(f"[email] to {event['customer_id']}: order {event['order_id']} "
                  f"is paid, {event['total']:.2f} dollars")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
