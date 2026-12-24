# Kafka order processing (Coder World)

Code for the video **Kafka Explained in 60 Minutes | Real-Time Order Processing**.

A small event-driven shop backend in Python with Apache Kafka:

| File | What it does |
|---|---|
| `common.py` | Broker address, topic names, JSON and header helpers |
| `fake_gateway.py` | A pretend payment gateway that fails on purpose, so every run is repeatable |
| `order_service.py` | Producer: publishes orders to `orders`, keyed by customer id |
| `first_consumer.py` | The simplest consumer: prints every order |
| `payment_service.py` | Consumer group `payment-service`: charges orders, manual commits, skips duplicates, sends failures to `orders-retry` or `orders-dlq` |
| `retry_service.py` | Waits 5 seconds, then puts failed orders back on `orders` |
| `notification_service.py` | Consumer group `notification-service`: one "email" per payment |
| `test_payment.py` | Unit tests for the gateway rules and the retry decision (no Kafka needed) |
| `e2e_test.py` | End-to-end test through a running Kafka |

The fake gateway's rules: orders over 2,000 dollars are declined (permanent error), every 7th order times out on its first try, and every 11th order times out on every try.

## Run it

Tested with Apache Kafka 4.4.0 (KRaft, one broker), Java 21, Python 3.13 and confluent-kafka 2.16.2.

```bash
# 1. Kafka (in the Kafka folder)
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties
bin/kafka-server-start.sh config/server.properties

# 2. Topics (with Kafka's bin folder on your PATH)
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders-retry --partitions 3
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders-dlq --partitions 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic payments --partitions 3

# 3. Python
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 4. Services (one terminal each)
python payment_service.py payment-1
python retry_service.py
python notification_service.py
python order_service.py 12          # send orders 1 to 12

# 5. Tests
python -m unittest -v
python e2e_test.py 101 20            # needs payment_service.py and retry_service.py running
```

Scale the payment service by starting more copies with other names (`payment-2`, `payment-3`); the group shares the 3 partitions.

## Practice prompt

> I built a Kafka order processing demo in Python with an order service, a payment service, a retry topic and a dead letter queue. Give me three small exercises to extend it, one at a time, and review my code after each one. Don't give me the answers unless I ask.

More videos: [Coder World on YouTube](https://www.youtube.com/@CoderWorld-o8l)
