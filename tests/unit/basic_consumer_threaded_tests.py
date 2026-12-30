"""Exercise the threaded consumer example's foreground wait."""

import unittest
from unittest import mock

from examples import basic_consumer_threaded as consumer


class ConsumerTests(unittest.TestCase):

    @mock.patch.object(consumer.pika, 'Connection')
    @mock.patch.object(consumer.time, 'sleep')
    def test_stops_when_connection_closes(self, sleep, connection):
        conn = connection.return_value
        type(conn).is_open = mock.PropertyMock(side_effect=[True, False])
        with mock.patch.object(consumer.threading.Event,
                               'wait',
                               side_effect=AssertionError('unbounded wait')):
            consumer.main()
        sleep.assert_called_once_with(1)
        conn.close.assert_not_called()

    @mock.patch.object(consumer.pika, 'Connection')
    @mock.patch.object(consumer.time, 'sleep', side_effect=KeyboardInterrupt)
    def test_interrupt_closes_connection(self, sleep, connection):
        conn = connection.return_value
        type(conn).is_open = mock.PropertyMock(return_value=True)
        with mock.patch.object(consumer.threading.Event,
                               'wait',
                               side_effect=AssertionError('unbounded wait')):
            consumer.main()
        sleep.assert_called_once_with(1)
        conn.close.assert_called_once_with()

    @mock.patch.object(consumer.pika, 'Connection')
    @mock.patch.object(consumer.time, 'sleep')
    def test_connection_closed_before_wait_does_not_sleep(
            self, sleep, connection):
        conn = connection.return_value
        type(conn).is_open = mock.PropertyMock(return_value=False)
        with mock.patch.object(consumer.threading.Event,
                               'wait',
                               side_effect=AssertionError('unbounded wait')):
            consumer.main()
        sleep.assert_not_called()
        conn.close.assert_not_called()
