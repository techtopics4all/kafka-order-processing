"""Settings and small helpers that every service shares."""
import json

BOOTSTRAP = "localhost:9092"   # where the Kafka broker listens

ORDERS = "orders"              # new orders, and orders coming back for a retry
RETRY = "orders-retry"         # orders waiting for another try
DLQ = "orders-dlq"             # dead letter queue: orders we gave up on
PAYMENTS = "payments"          # one event for every order that was paid

MAX_ATTEMPTS = 3               # first try plus two retries


def to_bytes(data: dict) -> bytes:
    return json.dumps(data).encode("utf-8")


def from_bytes(raw: bytes) -> dict:
    return json.loads(raw.decode("utf-8"))


def get_header(msg, name: str, default: str = "") -> str:
    for key, value in msg.headers() or []:
        if key == name:
            return value.decode("utf-8")
    return default
