"""Retry service: waits a few seconds, then puts failed orders back on 'orders'.

Usage: python retry_service.py
"""
import time

from confluent_kafka import Consumer, Producer

from common import BOOTSTRAP, ORDERS, RETRY, from_bytes, get_header

RETRY_DELAY = 5  # seconds to wait before an order gets another try


def main():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "retry-service",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all",
                         "enable.idempotence": True})
    consumer.subscribe([RETRY])
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            failed_at = msg.timestamp()[1] / 1000      # when it landed on the retry topic
            wait = failed_at + RETRY_DELAY - time.time()
            if wait > 0:
                time.sleep(wait)                       # older messages come first
            producer.produce(ORDERS, key=msg.key(), value=msg.value(),
                             headers=msg.headers())    # keeps the attempt number
            producer.flush()
            consumer.commit(message=msg, asynchronous=False)
            order_id = from_bytes(msg.value())["order_id"]
            print(f"[retry] {order_id} back on '{ORDERS}' for attempt "
                  f"{get_header(msg, 'attempt')}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
