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


class ZeroOrGreaterTests(unittest.TestCase):

    def test_accepts_zero_and_positive(self):
        validators.zero_or_greater('prefetch_count', 0)
        validators.zero_or_greater('prefetch_count', 1)

    def test_rejects_negative(self):
        with self.assertRaises(ValueError):
            validators.zero_or_greater('prefetch_count', -1)

    def test_rejects_negative_fraction(self):
        # int(-0.5) is 0, so a truncating check used to let this through.
        with self.assertRaises(TypeError):
            validators.zero_or_greater('prefetch_count', -0.5)

    def test_rejects_non_integer(self):
        for value in (1.5, True, '3', None):
            with self.subTest(value=value), self.assertRaises(TypeError):
                validators.zero_or_greater('prefetch_count', value)
