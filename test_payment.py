"""Unit tests: the payment rules, with no Kafka needed.

Usage: python -m unittest -v
"""
import unittest

from common import DLQ, RETRY
from fake_gateway import PermanentError, TemporaryError, charge
from order_service import make_order
from payment_service import where_next


class GatewayTests(unittest.TestCase):
    def test_normal_order_is_paid(self):
        self.assertEqual(charge(make_order(1), attempt=1), "pay-1")

    def test_big_order_is_declined(self):
        with self.assertRaises(PermanentError):
            charge(make_order(5), attempt=1)   # 2 laptops, 2,598 dollars

    def test_seventh_order_works_on_second_try(self):
        with self.assertRaises(TemporaryError):
            charge(make_order(7), attempt=1)
        self.assertEqual(charge(make_order(7), attempt=2), "pay-7")


class WhereNextTests(unittest.TestCase):
    def test_temporary_error_is_retried(self):
        self.assertEqual(where_next(TemporaryError("timeout"), attempt=1), RETRY)

    def test_gives_up_after_max_attempts(self):
        self.assertEqual(where_next(TemporaryError("timeout"), attempt=3), DLQ)

    def test_permanent_error_goes_straight_to_dlq(self):
        self.assertEqual(where_next(PermanentError("declined"), attempt=1), DLQ)


if __name__ == "__main__":
    unittest.main()
