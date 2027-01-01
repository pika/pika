"""Tests for SelectConnection _Timer and _Timeout classes."""

import contextlib
import math
import unittest
from unittest import mock

import pika._utils
from pika.adapters import select_connection
from tests.unit.connection_parameters_tests import _NonFloatNaN


def _now():
    # pika/pika#1184
    # Note that time is a float, and these tests depend
    # on exact math. Round up the value to ensure that
    # CI doesn't fail because of something like this:
    # raise self.failureException('6.000000000000028 != 6')
    # https://travis-ci.org/pika/pika/jobs/489828602
    return math.ceil(pika._utils.time_now())


class ChildTimeout(select_connection._Timeout):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.extra = 'e'

    def __eq__(self, other):
        if isinstance(other, ChildTimeout):
            return self.extra == other.extra and super().__eq__(other)
        return NotImplemented


class TimeoutClassTests(unittest.TestCase):
    """Test select_connection._Timeout class."""

    def test_properties(self):
        now = _now()

        def cb():
            pass

        timeout = select_connection._Timeout(now + 5.3, cb)
        self.assertIs(timeout.callback, cb)
        self.assertEqual(timeout.deadline, now + 5.3)

    def test_non_negative_deadline(self):
        select_connection._Timeout(0, lambda: None)
        select_connection._Timeout(5, lambda: None)

        with self.assertRaises(ValueError) as cm:
            select_connection._Timeout(-1, lambda: None)

        self.assertIn('deadline must be non-negative epoch number',
                      cm.exception.args[0])

    def test_non_callable_callback_raises(self):
        with self.assertRaises(TypeError) as cm:
            select_connection._Timeout(5, None)

        self.assertIn('callback must be a callable, but got',
                      cm.exception.args[0])

        with self.assertRaises(TypeError) as cm:
            select_connection._Timeout(5, {})

        self.assertIn('callback must be a callable, but got',
                      cm.exception.args[0])

    def test_eq(self):
        # Comparison should be by deadline only
        self.assertEqual(select_connection._Timeout(5, lambda: None),
                         select_connection._Timeout(5, lambda: 5))
        self.assertEqual(select_connection._Timeout(5, lambda: 5),
                         select_connection._Timeout(5, lambda: None))

        self.assertEqual(select_connection._Timeout(5, lambda: None),
                         ChildTimeout(5, lambda: 5))
        self.assertEqual(ChildTimeout(5, lambda: 5),
                         select_connection._Timeout(5, lambda: None))

        class Foreign:

            def __eq__(self, other):
                return 'foobar'

        self.assertEqual(
            select_connection._Timeout(5, lambda: None) == Foreign(), 'foobar')
        self.assertEqual(
            Foreign() == select_connection._Timeout(5, lambda: None), 'foobar')

    def test_ne(self):
        # Comparison should be by deadline only
        self.assertNotEqual(select_connection._Timeout(5, lambda: None),
                            select_connection._Timeout(10, lambda: None))
        self.assertNotEqual(select_connection._Timeout(10, lambda: None),
                            select_connection._Timeout(5, lambda: None))

        self.assertNotEqual(select_connection._Timeout(5, lambda: None),
                            ChildTimeout(10, lambda: None))
        self.assertNotEqual(ChildTimeout(10, lambda: None),
                            select_connection._Timeout(5, lambda: None))

        self.assertNotEqual(select_connection._Timeout(5, lambda: None), {
            'deadline': 5,
            'callback': lambda: None
        })
        self.assertNotEqual({
            'deadline': 5,
            'callback': lambda: None
        }, select_connection._Timeout(5, lambda: None))

        class Foreign:

            def __ne__(self, other):
                return 'foobar'

        self.assertEqual(
            select_connection._Timeout(5, lambda: None) != Foreign(), 'foobar')
        self.assertEqual(
            Foreign() != select_connection._Timeout(5, lambda: None), 'foobar')

    def test_lt(self):
        # Comparison should be by deadline only
        self.assertLess(select_connection._Timeout(5, lambda: None),
                        select_connection._Timeout(10, lambda: None))

        self.assertLess(select_connection._Timeout(5, lambda: None),
                        ChildTimeout(10, lambda: None))

        class Foreign:

            def __gt__(self, other):
                return 'foobar'

        self.assertEqual(
            select_connection._Timeout(5, lambda: None) < Foreign(), 'foobar')

        self.assertFalse(
            select_connection._Timeout(5, lambda: None) <
            select_connection._Timeout(5, lambda: None))

        self.assertFalse(
            select_connection._Timeout(5, lambda: None) <
            select_connection._Timeout(1, lambda: None))

    def test_gt(self):
        # Comparison should be by deadline only
        self.assertGreater(select_connection._Timeout(10, lambda: None),
                           select_connection._Timeout(5, lambda: None))

        self.assertGreater(select_connection._Timeout(10, lambda: None),
                           ChildTimeout(5, lambda: None))

        class Foreign:

            def __lt__(self, other):
                return 'foobar'

        self.assertEqual(
            select_connection._Timeout(5, lambda: None) > Foreign(), 'foobar')

        self.assertFalse(
            select_connection._Timeout(5, lambda: None) >
            select_connection._Timeout(5, lambda: None))

        self.assertFalse(
            select_connection._Timeout(1, lambda: None) >
            select_connection._Timeout(5, lambda: None))

    def test_le(self):
        # Comparison should be by deadline only
        self.assertLessEqual(select_connection._Timeout(5, lambda: None),
                             select_connection._Timeout(10, lambda: None))

        self.assertLessEqual(select_connection._Timeout(5, lambda: None),
                             select_connection._Timeout(5, lambda: None))

        self.assertLessEqual(select_connection._Timeout(5, lambda: None),
                             ChildTimeout(10, lambda: None))

        self.assertLessEqual(select_connection._Timeout(5, lambda: None),
                             ChildTimeout(5, lambda: None))

        class Foreign:

            def __ge__(self, other):
                return 'foobar'

        self.assertEqual(
            select_connection._Timeout(5, lambda: None) <= Foreign(), 'foobar')

        self.assertFalse(
            select_connection._Timeout(5, lambda: None) <=
            select_connection._Timeout(1, lambda: None))

    def test_ge(self):
        # Comparison should be by deadline only
        self.assertGreaterEqual(select_connection._Timeout(10, lambda: None),
                                select_connection._Timeout(5, lambda: None))

        self.assertGreaterEqual(select_connection._Timeout(5, lambda: None),
                                select_connection._Timeout(5, lambda: None))

        self.assertGreaterEqual(select_connection._Timeout(10, lambda: None),
                                ChildTimeout(5, lambda: None))

        self.assertGreaterEqual(select_connection._Timeout(5, lambda: None),
                                ChildTimeout(5, lambda: None))

        class Foreign:

            def __le__(self, other):
                return 'foobar'

        self.assertEqual(
            select_connection._Timeout(5, lambda: None) >= Foreign(), 'foobar')

        self.assertFalse(
            select_connection._Timeout(1, lambda: None) >=
            select_connection._Timeout(5, lambda: None))


class TimerClassTests(unittest.TestCase):
    """Test select_connection._Timer class."""

    def test_callback_error_preserves_other_ready_timeouts(self):
        timer = select_connection._Timer()
        pending = mock.Mock()
        cancelled = mock.Mock()

        def fail():
            timer.remove_timeout(to_cancel)
            raise RuntimeError('callback failed')

        with mock.patch('pika._utils.time_now', return_value=10) as now:
            failed = timer.call_later(1, fail)
            to_cancel = timer.call_later(2, cancelled)
            timer.call_later(3, pending)
            now.return_value = 14
            with self.assertRaisesRegex(RuntimeError, 'callback failed'):
                timer.process_timeouts()

            pending.assert_not_called()
            timer.process_timeouts()
            timer.process_timeouts()

        pending.assert_called_once_with()
        cancelled.assert_not_called()
        self.assertIsNone(failed.callback)
        self.assertEqual(timer._num_cancellations, 0)

    def test_close_empty(self):
        timer = select_connection._Timer()
        timer.close()
        self.assertIsNone(timer._timeout_heap)

    def test_close_non_empty(self):
        timer = select_connection._Timer()
        t1 = timer.call_later(10, lambda: 10)
        t2 = timer.call_later(20, lambda: 20)
        timer.close()
        self.assertIsNone(timer._timeout_heap)
        self.assertIsNone(t1.callback)
        self.assertIsNone(t2.callback)

    def test_no_timeouts_remaining_interval_is_none(self):
        timer = select_connection._Timer()
        self.assertIsNone(timer.get_remaining_interval())

    def test_call_later_non_negative_delay_check(self):
        now = _now()

        # 0 delay is okay
        with mock.patch('pika._utils.time_now', return_value=now):
            timer = select_connection._Timer()
            timer.call_later(0, lambda: None)
            assert timer._timeout_heap is not None
            self.assertEqual(timer._timeout_heap[0].deadline, now)
            self.assertEqual(timer.get_remaining_interval(), 0)

        # Positive delay is okay
        with mock.patch('pika._utils.time_now', return_value=now):
            timer = select_connection._Timer()
            timer.call_later(0.5, lambda: None)
            assert timer._timeout_heap is not None
            self.assertEqual(timer._timeout_heap[0].deadline, now + 0.5)
            self.assertEqual(timer.get_remaining_interval(), 0.5)

        # Negative delay raises ValueError
        timer = select_connection._Timer()
        with self.assertRaises(ValueError) as cm:
            timer.call_later(-5, lambda: None)
        self.assertIn('call_later: delay must be non-negative, but got',
                      cm.exception.args[0])

        # A NaN deadline never expires and breaks the heap order, so the
        # timers behind it would never fire either.
        for nan in (float('nan'), _NonFloatNaN()):
            timer = select_connection._Timer()
            with self.subTest(
                    nan=type(nan).__name__), self.assertRaises(ValueError):
                timer.call_later(nan, lambda: None)
            self.assertEqual(timer._timeout_heap, [])

    def test_call_later_single_timer_expires(self):
        now = _now()

        with mock.patch('pika._utils.time_now', return_value=now):
            bucket = []
            timer = select_connection._Timer()
            timer.call_later(5, lambda: bucket.append(1))

            # Nothing is ready to expire
            timer.process_timeouts()
            self.assertEqual(bucket, [])
            self.assertEqual(timer.get_remaining_interval(), 5)

        # Advance time by 5 seconds and expect the timer to expire
        with mock.patch('pika._utils.time_now', return_value=now + 5):
            self.assertEqual(timer.get_remaining_interval(), 0)
            timer.process_timeouts()
            self.assertEqual(bucket, [1])
            assert timer._timeout_heap is not None
            self.assertEqual(len(timer._timeout_heap), 0)
            self.assertIsNone(timer.get_remaining_interval())

    def test_call_later_multiple_timers(self):
        now = _now()

        bucket = []
        timer = select_connection._Timer()

        with mock.patch('pika._utils.time_now', return_value=now):
            timer.call_later(5, lambda: bucket.append(1))
            timer.call_later(5, lambda: bucket.append(2))
            timer.call_later(10, lambda: bucket.append(3))

            # Nothing is ready to fire yet
            self.assertEqual(timer.get_remaining_interval(), 5)
            timer.process_timeouts()
            self.assertEqual(bucket, [])
            self.assertEqual(timer.get_remaining_interval(), 5)

        # Advance time by 6 seconds and expect first two timers to expire
        with mock.patch('pika._utils.time_now', return_value=now + 6):
            self.assertEqual(timer.get_remaining_interval(), 0)
            timer.process_timeouts()
            self.assertEqual(bucket, [1, 2])
            assert timer._timeout_heap is not None
            self.assertEqual(len(timer._timeout_heap), 1)
            self.assertEqual(timer.get_remaining_interval(), 4)

        # Advance time by 10 seconds and expect the 3rd timeout to expire
        with mock.patch('pika._utils.time_now', return_value=now + 10):
            self.assertEqual(timer.get_remaining_interval(), 0)
            timer.process_timeouts()
            self.assertEqual(bucket, [1, 2, 3])
            assert timer._timeout_heap is not None
            self.assertEqual(len(timer._timeout_heap), 0)
            self.assertIsNone(timer.get_remaining_interval())

    def test_add_and_remove_timeout(self):
        now = _now()

        bucket = []
        timer = select_connection._Timer()

        with mock.patch('pika._utils.time_now', return_value=now):
            timer.call_later(10, lambda: bucket.append(3))  # t3
            t2 = timer.call_later(6, lambda: bucket.append(2))
            t1 = timer.call_later(5, lambda: bucket.append(1))

            # Nothing is ready to fire yet
            self.assertEqual(timer.get_remaining_interval(), 5)
            timer.process_timeouts()
            self.assertEqual(bucket, [])
            self.assertEqual(timer.get_remaining_interval(), 5)

            # Cancel t1 and t2 that haven't expired yet
            timer.remove_timeout(t1)
            self.assertIsNone(t1.callback)
            self.assertEqual(timer._num_cancellations, 1)
            timer.remove_timeout(t2)
            self.assertIsNone(t2.callback)
            self.assertEqual(timer._num_cancellations, 2)
            self.assertEqual(timer.get_remaining_interval(), 5)
            timer.process_timeouts()
            self.assertEqual(bucket, [])
            self.assertEqual(timer._num_cancellations, 2)
            self.assertEqual(timer.get_remaining_interval(), 5)
            assert timer._timeout_heap is not None
            self.assertEqual(len(timer._timeout_heap), 3)

        # Advance time by 6 seconds to expire t1 and t2 and verify they don't
        # fire
        with mock.patch('pika._utils.time_now', return_value=now + 6):
            self.assertEqual(timer.get_remaining_interval(), 0)
            timer.process_timeouts()
            self.assertEqual(bucket, [])
            self.assertEqual(timer._num_cancellations, 0)
            assert timer._timeout_heap is not None
            self.assertEqual(len(timer._timeout_heap), 1)
            self.assertEqual(timer.get_remaining_interval(), 4)

        # Advance time by 10 seconds to expire t3 and verify it fires
        with mock.patch('pika._utils.time_now', return_value=now + 10):
            self.assertEqual(timer.get_remaining_interval(), 0)
            timer.process_timeouts()
            self.assertEqual(bucket, [3])
            assert timer._timeout_heap is not None
            self.assertEqual(len(timer._timeout_heap), 0)
            self.assertIsNone(timer.get_remaining_interval())

    def test_gc_of_unexpired_timeouts(self):
        now = _now()
        bucket = []
        timer = select_connection._Timer()

        with contextlib.ExitStack() as stack:
            stack.enter_context(
                mock.patch.multiple(select_connection._Timer,
                                    _GC_CANCELLATION_THRESHOLD=1))
            stack.enter_context(
                mock.patch('pika._utils.time_now', return_value=now))
            t3 = timer.call_later(10, lambda: bucket.append(3))
            t2 = timer.call_later(6, lambda: bucket.append(2))
            t1 = timer.call_later(5, lambda: bucket.append(1))

            # Cancel t1 and check that it doesn't trigger GC because it's
            # not greater than half the timeouts
            timer.remove_timeout(t1)
            self.assertEqual(timer._num_cancellations, 1)
            timer.process_timeouts()
            self.assertEqual(timer._num_cancellations, 1)
            self.assertEqual(bucket, [])
            assert timer._timeout_heap is not None
            self.assertEqual(len(timer._timeout_heap), 3)
            self.assertEqual(timer.get_remaining_interval(), 5)

            # Cancel t3 and verify GC since it's now greater than half of
            # total timeouts
            timer.remove_timeout(t3)
            self.assertEqual(timer._num_cancellations, 2)
            timer.process_timeouts()
            self.assertEqual(bucket, [])
            assert timer._timeout_heap is not None
            self.assertEqual(len(timer._timeout_heap), 1)
            self.assertIs(t2, timer._timeout_heap[0])
            self.assertEqual(timer.get_remaining_interval(), 6)
            self.assertEqual(timer._num_cancellations, 0)

    def test_add_timeout_from_another_timeout(self):
        now = _now()
        bucket = []
        timer = select_connection._Timer()

        with mock.patch('pika._utils.time_now', return_value=now):
            t1 = timer.call_later(
                5, lambda: bucket.append(
                    timer.call_later(0, lambda: bucket.append(2))))

        # Advance time by 10 seconds and verify that t1 fires and creates t2,
        # but timer manager defers firing of t2 to next `process_timeouts` in
        # order to avoid IO starvation
        with mock.patch('pika._utils.time_now', return_value=now + 10):
            timer.process_timeouts()
            t2 = bucket.pop()
            self.assertIsInstance(t2, select_connection._Timeout)
            self.assertIsNot(t2, t1)
            self.assertEqual(bucket, [])
            assert timer._timeout_heap is not None
            self.assertEqual(len(timer._timeout_heap), 1)
            self.assertIs(t2, timer._timeout_heap[0])
            self.assertEqual(timer.get_remaining_interval(), 0)

            # t2 should now fire
            timer.process_timeouts()
            self.assertEqual(bucket, [2])
            self.assertEqual(timer.get_remaining_interval(), None)

    def test_cancel_unexpired_timeout_from_another_timeout(self):
        now = _now()
        bucket = []
        timer = select_connection._Timer()

        with mock.patch('pika._utils.time_now', return_value=now):
            t2 = timer.call_later(10, lambda: bucket.append(2))
            t1 = timer.call_later(5, lambda: timer.remove_timeout(t2))

            assert timer._timeout_heap is not None
            self.assertIs(t1, timer._timeout_heap[0])

        # Advance time by 6 seconds and check that t2 is cancelled, but not
        # removed from timeout heap
        with mock.patch('pika._utils.time_now', return_value=now + 6):
            timer.process_timeouts()
            self.assertIsNone(t2.callback)
            self.assertEqual(timer.get_remaining_interval(), 4)
            assert timer._timeout_heap is not None
            self.assertIs(t2, timer._timeout_heap[0])
            self.assertEqual(timer._num_cancellations, 1)

        # Advance time by 10 seconds and verify that t2 is removed without
        # firing
        with mock.patch('pika._utils.time_now', return_value=now + 10):
            timer.process_timeouts()
            self.assertEqual(bucket, [])
            self.assertIsNone(timer.get_remaining_interval())
            assert timer._timeout_heap is not None
            self.assertEqual(len(timer._timeout_heap), 0)
            self.assertEqual(timer._num_cancellations, 0)

    def test_cancel_expired_timeout_from_another_timeout(self):
        now = _now()
        bucket = []
        timer = select_connection._Timer()

        with mock.patch('pika._utils.time_now', return_value=now):
            t2 = timer.call_later(10, lambda: bucket.append(2))
            t1 = timer.call_later(
                5, lambda: (self.assertEqual(timer._num_cancellations, 0),
                            timer.remove_timeout(t2)))

            assert timer._timeout_heap is not None
            self.assertIs(t1, timer._timeout_heap[0])

        # Advance time by 10 seconds and check that t2 is cancelled and
        # removed from timeout heap
        with mock.patch('pika._utils.time_now', return_value=now + 10):
            timer.process_timeouts()
            self.assertEqual(bucket, [])
            self.assertIsNone(t2.callback)
            self.assertIsNone(timer.get_remaining_interval())
            assert timer._timeout_heap is not None
            self.assertEqual(len(timer._timeout_heap), 0)
            self.assertEqual(timer._num_cancellations, 0)
