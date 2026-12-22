"""`Channel.basic_get` and its `empty_callback` on a real channel."""

import unittest
from unittest import mock

from pika import exceptions, frame, spec
from tests.unit.connection_tests import ConstructibleConnection


class BasicGetEmptyCallbackTests(unittest.TestCase):

    def setUp(self):
        self.connection = ConstructibleConnection(
            internal_connection_workflow=False)
        self.connection._set_connection_state(self.connection.CONNECTION_OPEN)
        self.connection._opened = True
        self.connection._adapter_emit_data = mock.Mock()
        self.channel = self.open_channel()

    def open_channel(self):
        channel = self.connection.channel(5)
        self.receive(spec.Channel.OpenOk())
        return channel

    def receive(self, method):
        self.connection._process_frame(frame.Method(5, method))

    def receive_message(self, body):
        self.receive(spec.Basic.GetOk(delivery_tag=1))
        self.connection._process_frame(
            frame.Header(5, len(body), spec.BasicProperties()))
        self.connection._process_frame(frame.Body(5, body))

    def test_empty_callback_runs_on_get_empty(self):
        on_message, on_empty = mock.Mock(), mock.Mock()
        self.channel.basic_get('q', on_message, empty_callback=on_empty)
        self.receive(spec.Basic.GetEmpty())
        on_empty.assert_called_once()
        self.assertIsInstance(on_empty.call_args[0][0].method,
                              spec.Basic.GetEmpty)
        on_message.assert_not_called()

    def test_empty_callback_of_a_get_that_got_a_message_never_runs(self):
        first_empty, second_empty = mock.Mock(), mock.Mock()
        on_message = mock.Mock()
        self.channel.basic_get('q', on_message, empty_callback=first_empty)
        self.receive_message(b'body')
        on_message.assert_called_once()
        # A Basic.GetEmpty no get is waiting for.
        self.receive(spec.Basic.GetEmpty())

        self.channel.basic_get('q', mock.Mock(), empty_callback=second_empty)
        self.receive(spec.Basic.GetEmpty())
        first_empty.assert_not_called()
        second_empty.assert_called_once()

    def test_refused_get_leaves_no_callback_for_a_reused_number(self):
        on_empty = mock.Mock()
        self.channel.close()
        self.receive(spec.Channel.CloseOk())
        with self.assertRaises(exceptions.ChannelWrongStateError):
            self.channel.basic_get('q', mock.Mock(), empty_callback=on_empty)

        replacement = self.open_channel()
        replacement.basic_get('q', mock.Mock())
        self.receive(spec.Basic.GetEmpty())
        on_empty.assert_not_called()

    def test_empty_callback_must_be_callable(self):
        with self.assertRaisesRegex(TypeError, 'empty_callback'):
            self.channel.basic_get('q', mock.Mock(), empty_callback='nope')


if __name__ == '__main__':
    unittest.main()
