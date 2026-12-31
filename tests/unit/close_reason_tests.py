"""A close reason that cannot be encoded."""

import threading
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

    def test_connection_close_with_a_reason_too_long_leaves_it_open(self):
        with self.assertRaises(exceptions.ShortStringTooLong):
            self.connection.close(reply_text=TOO_LONG)
        self.assertTrue(self.connection.is_open)
        self.assertTrue(self.channel.is_open)
        self.assertEqual(self.channel.consumer_tags, ['ctag'])

    def test_connection_close_with_a_reason_too_long_and_no_channels(self):
        self.channel.close()
        self.receive(spec.Basic.CancelOk('ctag'))
        self.receive(spec.Channel.CloseOk())
        with self.assertRaises(exceptions.ShortStringTooLong):
            self.connection.close(reply_text=TOO_LONG)
        self.assertTrue(self.connection.is_open)

    def test_thread_safe_close_refuses_the_reason_before_cancelling(self):
        raw = mock.MagicMock(channel_number=5,
                             is_open=True,
                             is_closed=False,
                             is_closing=False)
        ch = thread_safe_connection.Channel(raw, mock.MagicMock())
        with mock.patch.object(ch, '_quiesce') as quiesce, self.assertRaises(
                exceptions.ShortStringTooLong):
            ch.close(reply_text=TOO_LONG)
        quiesce.assert_not_called()
        raw.close.assert_not_called()

    def test_closing_an_opening_connection_accepts_any_reason(self):
        connection = ConstructibleConnection(internal_connection_workflow=False)
        connection._set_connection_state(connection.CONNECTION_TUNE)
        with mock.patch.object(connection, '_terminate_stream') as terminate:
            connection.close(320, TOO_LONG)
        self.assertIsInstance(terminate.call_args[0][0],
                              exceptions.ConnectionOpenAborted)

    def _thread_safe_channel(self, **raw_state):
        raw = mock.MagicMock(channel_number=5, **raw_state)
        wrapper = mock.MagicMock(_closed_reason=None, _blocking_waiters=[])
        wrapper._channel_waiters_lock = threading.Lock()
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()
        return thread_safe_connection.Channel(raw, wrapper), raw

    def test_thread_safe_close_of_a_closed_channel_accepts_any_reason(self):
        ch, raw = self._thread_safe_channel(is_open=False,
                                            is_closed=True,
                                            is_closing=False)
        with mock.patch.object(ch, '_quiesce'):
            ch.close(reply_text=TOO_LONG, timeout=1)
        raw.close.assert_not_called()

    def test_thread_safe_abort_replaces_a_reason_it_cannot_send(self):
        ch, _raw = self._thread_safe_channel(is_open=True,
                                             is_closed=False,
                                             is_closing=False)
        with mock.patch.object(ch, 'close') as close:
            ch.abort(reply_code=320, reply_text=TOO_LONG)
        close.assert_called_once_with(reply_code=320,
                                      reply_text='Normal shutdown',
                                      timeout=10)

    def test_thread_safe_abort_replaces_only_the_part_it_cannot_send(self):
        for code, text, sent in ((70000, 'disk full', (0, 'disk full')),
                                 (320, TOO_LONG, (320, 'Normal shutdown'))):
            with self.subTest(code=code, text=text[:10]):
                ch, _raw = self._thread_safe_channel(is_open=True,
                                                     is_closed=False,
                                                     is_closing=False)
                with mock.patch.object(ch, 'close') as close:
                    ch.abort(reply_code=code, reply_text=text)
                close.assert_called_once_with(reply_code=sent[0],
                                              reply_text=sent[1],
                                              timeout=10)

    def test_thread_safe_abort_replaces_an_unencodable_reply_code(self):
        ch, _raw = self._thread_safe_channel(is_open=True,
                                             is_closed=False,
                                             is_closing=False)
        with mock.patch.object(ch, 'close') as close:
            ch.abort(reply_code=70000, reply_text=TOO_LONG)
        close.assert_called_once_with(reply_code=0,
                                      reply_text='Normal shutdown',
                                      timeout=10)


if __name__ == '__main__':
    unittest.main()
