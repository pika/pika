"""Tests for pika.validators."""

import unittest

from pika import validators


class RequireStringTests(unittest.TestCase):

    def test_message_names_the_type_not_the_value(self):
        # repr() of an int past 4300 digits raises ValueError, and a large bytes would fill the message.
        for value in (10**5000, b'x' * 10_000_000):
            for check in (validators.require_string, validators.require_name):
                if check is validators.require_name and isinstance(
                        value, bytes):
                    continue
                with self.subTest(check=check.__name__,
                                  type=type(value).__name__), self.assertRaises(
                                      TypeError) as ctx:
                    check(value, 'routing_key')
                self.assertLess(len(str(ctx.exception)), 100)
                self.assertIn(type(value).__name__, str(ctx.exception))
