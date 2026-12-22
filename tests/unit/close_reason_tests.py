"""A close whose reason cannot be encoded leaves the channel or connection as it was."""

import unittest
from unittest import mock

from pika import exceptions, frame, spec
from pika.adapters import thread_safe_connection
from tests.unit.connection_tests import ConstructibleConnection

TOO_LONG = 'x' * 256


class CloseReasonTests(unittest.TestCase):

    def setUp(self):
        self.connection = ConstructibleConnection(
            internal_connection_workflow=False)
        self.connection._set_connection_state(self.connection.CONNECTION_OPEN)
        self.connection._opened = True
        self.connection._adapter_emit_data = mock.Mock()
        self.channel = self.connection.channel(5)
        self.receive(spec.Channel.OpenOk())
        self.channel.basic_consume('q', mock.Mock(), consumer_tag='ctag')
        self.receive(spec.Basic.ConsumeOk('ctag'))

    def receive(self, method):
        self.connection._process_frame(frame.Method(5, method))

    def test_channel_close_with_a_reason_too_long_leaves_the_channel_open(self):
        with self.assertRaises(exceptions.ShortStringTooLong):
            self.channel.close(reply_text=TOO_LONG)
        self.assertTrue(self.channel.is_open)
        self.assertEqual(self.channel.consumer_tags, ['ctag'])

        self.channel.close()
        self.receive(spec.Basic.CancelOk('ctag'))
        self.receive(spec.Channel.CloseOk())
        self.assertTrue(self.channel.is_closed)

    def test_connection_close_with_a_reason_too_long_leaves_it_open(self):
        with self.assertRaises(exceptions.ShortStringTooLong):
            self.connection.close(reply_text=TOO_LONG)
        self.assertTrue(self.connection.is_open)
        self.assertTrue(self.channel.is_open)
        self.assertEqual(self.channel.consumer_tags, ['ctag'])

    def test_thread_safe_close_refuses_the_reason_before_cancelling(self):
        raw = mock.MagicMock(channel_number=5, is_open=True, is_closed=False)
        ch = thread_safe_connection.Channel(raw, mock.MagicMock())
        with mock.patch.object(ch, '_quiesce') as quiesce:
            with self.assertRaises(exceptions.ShortStringTooLong):
                ch.close(reply_text=TOO_LONG)
        quiesce.assert_not_called()
        raw.close.assert_not_called()


if __name__ == '__main__':
    unittest.main()
