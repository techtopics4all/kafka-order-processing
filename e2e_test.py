"""End-to-end test: send real orders through Kafka and check where each one ends up.

Start payment_service.py and retry_service.py first.
Usage: python e2e_test.py FIRST_NUMBER COUNT
"""
import sys
import time
import uuid

from confluent_kafka import Consumer

from common import BOOTSTRAP, DLQ, ORDERS, PAYMENTS, from_bytes, to_bytes
from order_service import make_order, producer

first, count = int(sys.argv[1]), int(sys.argv[2])
numbers = range(first, first + count)

# What we expect, from the gateway's rules
expected_dlq = {f"ord-{n:04d}" for n in numbers
                if make_order(n)["total"] > 2000 or n % 11 == 0}
expected_paid = {f"ord-{n:04d}" for n in numbers} - expected_dlq

# A brand new group id, so this test reads both topics from the start
reader = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"e2e-{uuid.uuid4()}",
                   "auto.offset.reset": "earliest"})
reader.subscribe([PAYMENTS, DLQ])

for n in numbers:
    order = make_order(n)
    producer.produce(ORDERS, key=order["customer_id"], value=to_bytes(order))
producer.flush()
print(f"sent {count} orders: expecting {len(expected_paid)} paid, {len(expected_dlq)} in the DLQ")

paid, dead = [], []
deadline = time.time() + 60
while time.time() < deadline and len(paid) + len(dead) < count:
    msg = reader.poll(1.0)
    if msg is None or msg.error():
        continue
    order_id = from_bytes(msg.value())["order_id"]
    if order_id not in expected_paid | expected_dlq:
        continue                      # left over from an earlier run
    (paid if msg.topic() == PAYMENTS else dead).append(order_id)
reader.close()

print(f"paid: {len(paid)}  dlq: {len(dead)}")
ok = (set(paid) == expected_paid and set(dead) == expected_dlq
      and len(paid) == len(set(paid)) and len(dead) == len(set(dead)))
print("PASS: every order ended up in exactly one place" if ok else "FAIL")
sys.exit(0 if ok else 1)
