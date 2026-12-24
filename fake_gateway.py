"""A pretend payment gateway, so every run of the demo fails the same way.

- Orders over 2,000 dollars are declined. That's a permanent error.
- Every 7th order times out on its first try. That's a temporary error.
- Every 11th order times out on every try, as if the gateway stays down.
"""


class TemporaryError(Exception):
    """Trying again later might work."""


class PermanentError(Exception):
    """Trying again will never work."""


def charge(order: dict, attempt: int) -> str:
    number = int(order["order_id"].split("-")[1])
    if order["total"] > 2000:
        raise PermanentError("card declined: amount over limit")
    if number % 11 == 0:
        raise TemporaryError("gateway timeout")
    if number % 7 == 0 and attempt == 1:
        raise TemporaryError("gateway timeout")
    return f"pay-{number}"
