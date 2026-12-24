"""Order service: creates orders and publishes them to the 'orders' topic.

Usage: python order_service.py COUNT [FIRST_NUMBER]
"""
import random
import sys

from confluent_kafka import Producer

from common import BOOTSTRAP, ORDERS, from_bytes, to_bytes

CATALOG = [("Keyboard", 49.99), ("Mouse", 19.99), ("Monitor", 189.00),
           ("USB cable", 9.99), ("Laptop", 1299.00)]

producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "acks": "all",               # wait until every in-sync replica has it
    "enable.idempotence": True,  # retries never write the same order twice
})


def make_order(number: int) -> dict:
    rng = random.Random(number)  # same number, same order, every run
    name, price = rng.choice(CATALOG)
    quantity = rng.randint(1, 3)
    return {
        "order_id": f"ord-{number:04d}",
        "customer_id": f"cust-{rng.randint(1, 5)}",
        "item": name,
        "quantity": quantity,
        "total": round(price * quantity, 2),
    }


def on_delivery(err, msg):
    if err:
        print(f"FAILED {msg.key().decode()}: {err}")
    else:
        order = from_bytes(msg.value())
        print(f"sent {order['order_id']} key={msg.key().decode()} "
              f"-> partition {msg.partition()}, offset {msg.offset()}")


def main():
    count = int(sys.argv[1])
    first = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    for number in range(first, first + count):
        order = make_order(number)
        producer.produce(
            ORDERS,
            key=order["customer_id"],    # same customer -> same partition
            value=to_bytes(order),
            on_delivery=on_delivery,
        )
        producer.poll(0)                 # run delivery callbacks that are ready
    producer.flush()                     # wait for every order to be stored


if __name__ == "__main__":
    main()
