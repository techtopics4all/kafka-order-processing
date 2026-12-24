"""Our first consumer: print every order on the 'orders' topic.

Usage: python first_consumer.py
"""
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "first-reader",          # consumers with the same id share the work
    "auto.offset.reset": "earliest",     # no saved offset yet? start at the beginning
})
consumer.subscribe(["orders"])

try:
    while True:
        msg = consumer.poll(1.0)         # wait up to 1 second for the next message
        if msg is None:
            continue                     # nothing new yet
        if msg.error():
            print("error:", msg.error())
            continue
        print(f"partition {msg.partition()} offset {msg.offset()} "
              f"key={msg.key().decode()} value={msg.value().decode()}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()                     # leave the group and save the offsets
