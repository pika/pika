"""`Channel._close_now`, the close sent ahead of an RPC still awaiting its reply."""

import unittest
from unittest import mock

from pika import exceptions, frame, spec
from tests.unit.connection_tests import ConstructibleConnection


class CloseNowTests(unittest.TestCase):

    def setUp(self):
        self.connection = ConstructibleConnection(
            internal_connection_workflow=False)
        self.connection._set_connection_state(self.connection.CONNECTION_OPEN)
        self.connection._opened = True
        self.connection._adapter_emit_data = mock.Mock()
        self.channel = self.connection.channel(5)
        self.receive(spec.Channel.OpenOk())
        self.sent = []
        original = self.channel._send_method
        self.channel._send_method = lambda method, content=None: (
            self.sent.append(method), original(method, content))
        self.on_close = mock.Mock()
        self.channel.add_on_close_callback(self.on_close)

    def receive(self, method):
        self.connection._process_frame(frame.Method(5, method))

    def test_close_goes_out_ahead_of_the_rpc_queued_behind_a_pending_one(self):
        declare_ok = mock.Mock()
        qos_ok = mock.Mock()
        self.channel.queue_declare('q', callback=declare_ok)
        self.channel.basic_qos(prefetch_count=1, callback=qos_ok)

        self.channel._close_now(406, 'timed out')

        self.assertEqual([type(m) for m in self.sent],
                         [spec.Queue.Declare, spec.Channel.Close])
        self.assertTrue(self.channel.is_closing)
        self.receive(spec.Queue.DeclareOk('q', 0, 0))
        self.receive(spec.Channel.CloseOk())

        self.assertEqual([type(m) for m in self.sent],
                         [spec.Queue.Declare, spec.Channel.Close])
        qos_ok.assert_not_called()
        self.assertTrue(self.channel.is_closed)
        self.on_close.assert_called_once()
        reason = self.on_close.call_args[0][1]
        self.assertIsInstance(reason, exceptions.ChannelClosedByClient)
        self.assertEqual((reason.reply_code, reason.reply_text),
                         (406, 'timed out'))

    def test_crossing_broker_close_waits_for_the_close_ok(self):
        self.channel.queue_declare('q', callback=mock.Mock())
        self.channel._close_now(406, 'timed out')

        self.receive(spec.Channel.Close(404, 'missing queue'))
        self.assertIsInstance(self.sent[-1], spec.Channel.CloseOk)
        self.assertTrue(self.channel.is_closing)
        self.on_close.assert_not_called()

        self.receive(spec.Channel.CloseOk())
        self.assertTrue(self.channel.is_closed)
        self.on_close.assert_called_once()

    def test_refuses_a_closing_channel(self):
        self.channel.close()
        with self.assertRaises(exceptions.ChannelWrongStateError):
            self.channel._close_now(406, 'timed out')


if __name__ == '__main__':
    unittest.main()
