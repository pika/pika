"""Tests for pika.channel.Channel."""

import collections
import contextlib
import logging
import sys
import unittest
import warnings
from typing import cast
from unittest import mock

from pika import callback, channel, connection, data, exceptions, frame, spec


class ConnectionTemplate(connection.Connection):
    """
    Template for using as mock spec_set for the pika Connection class.

    It defines members accessed by the code under test that would be defined in the base class's
    constructor.
    """

    callbacks = None

    _adapter_connect_stream = connection.Connection._adapter_connect_stream
    _adapter_disconnect_stream = connection.Connection._adapter_disconnect_stream
    _adapter_emit_data = connection.Connection._adapter_emit_data
    _adapter_call_later = connection.Connection._adapter_call_later
    _adapter_remove_timeout = connection.Connection._adapter_remove_timeout
    _adapter_add_callback_threadsafe = (
        connection.Connection._adapter_add_callback_threadsafe)


class ChannelTests(unittest.TestCase):

    @staticmethod
    @mock.patch('pika.connection.Connection', autospec=ConnectionTemplate)
    def _create_connection(connection_class_mock=None):
        return connection_class_mock()

    def setUp(self):
        self.connection = self._create_connection()
        # The connection is autospec'd, so every capability property is a truthy
        # Mock unless told otherwise. That inverts the production default and
        # would hand `_on_cancel` the reply branch by accident in any test that
        # happens to leave the channel open, so pin it to what a broker without
        # the capability reports. Tests that want the reply set it to True.
        self.connection.accept_consumer_cancel_ok = False
        self._on_openok_callback = mock.Mock()
        self.obj = channel.Channel(self.connection, 1, self._on_openok_callback)
        # self.obj.callbacks is the autospec'd connection mock at runtime; expose it as a
        # Mock-typed handle so assertions on .add/.process/.remove/.cleanup type-check.
        self.callbacks = cast(mock.Mock, self.obj.callbacks)
        warnings.resetwarnings()

    def tearDown(self):
        del self.connection
        del self._on_openok_callback
        del self.obj
        warnings.resetwarnings()

    def test_init_invalid_channel_number(self):
        self.assertRaises(exceptions.InvalidChannelNumber, channel.Channel,
                          'Foo', self.connection, lambda *args: None)

    def test_init_channel_number(self):
        self.assertEqual(self.obj.channel_number, 1)

    def test_init_callbacks(self):
        self.assertEqual(self.obj.callbacks, self.connection.callbacks)

    def test_init_connection(self):
        self.assertEqual(self.obj.connection, self.connection)

    def test_init_content_frame_assembler(self):
        self.assertIsInstance(self.obj._content_assembler,
                              channel.ContentFrameAssembler)

    def test_init_blocked(self):
        self.assertIsInstance(self.obj._blocked, collections.deque)

    def test_init_blocking(self):
        self.assertEqual(self.obj._blocking, None)

    def test_init_on_flowok_callback(self):
        self.assertEqual(self.obj._on_flowok_callback, None)

    def test_init_has_on_flow_callback(self):
        self.assertEqual(self.obj._has_on_flow_callback, False)

    def test_init_on_openok_callback(self):
        self.assertEqual(self.obj._on_openok_callback, self._on_openok_callback)

    def test_init_state(self):
        self.assertEqual(self.obj._state, channel.Channel.CLOSED)

    def test_init_cancelled(self):
        self.assertIsInstance(self.obj._cancelled, set)

    def test_init_nowait_cancelled(self):
        self.assertIsInstance(self.obj._nowait_cancelled, collections.deque)
        self.assertEqual(len(self.obj._nowait_cancelled), 0)

    def test_init_consumers(self):
        self.assertEqual(self.obj._consumers, {})

    def test_init_flow(self):
        self.assertEqual(self.obj.flow_active, True)

    def test_init_on_getok_callback(self):
        self.assertEqual(self.obj._on_getok_callback, None)

    def test_add_callback(self):
        mock_callback = mock.Mock()
        self.obj.add_callback(mock_callback, [spec.Basic.Qos])
        self.connection.callbacks.add.assert_called_once_with(
            self.obj.channel_number, spec.Basic.Qos, mock_callback, True)

    def test_add_callback_multiple_replies(self):
        mock_callback = mock.Mock()
        self.obj.add_callback(mock_callback, [spec.Basic.Qos, spec.Basic.QosOk])
        calls = [
            mock.call(self.obj.channel_number, spec.Basic.Qos, mock_callback,
                      True),
            mock.call(self.obj.channel_number, spec.Basic.QosOk, mock_callback,
                      True)
        ]
        self.connection.callbacks.add.assert_has_calls(calls)

    def test_add_on_cancel_callback(self):
        mock_callback = mock.Mock()
        self.obj.add_on_cancel_callback(mock_callback)
        self.connection.callbacks.add.assert_called_once_with(
            self.obj.channel_number, spec.Basic.Cancel, mock_callback, False)

    def test_add_on_close_callback(self):
        mock_callback = mock.Mock()
        self.obj.add_on_close_callback(mock_callback)
        self.connection.callbacks.add.assert_called_once_with(
            self.obj.channel_number, '_on_channel_close', mock_callback, False,
            self.obj)

    def test_add_on_flow_callback(self):
        mock_callback = mock.Mock()
        self.obj.add_on_flow_callback(mock_callback)
        self.connection.callbacks.add.assert_called_once_with(
            self.obj.channel_number, spec.Channel.Flow, mock_callback, False)

    def test_add_on_return_callback(self):
        mock_callback = mock.Mock()
        self.obj.add_on_return_callback(mock_callback)
        self.connection.callbacks.add.assert_called_once_with(
            self.obj.channel_number, '_on_return', mock_callback, False)

    def _assert_remove_matching(self, expected_key, callback):
        """Assert the last remove_matching call targeted expected_key with a predicate that selects
        callback and rejects others.
        """
        prefix, key, predicate = (
            self.connection.callbacks.remove_matching.call_args[0])
        self.assertEqual(prefix, self.obj.channel_number)
        self.assertEqual(key, expected_key)
        self.assertTrue(predicate(callback))
        self.assertFalse(predicate(mock.Mock()))

    def test_remove_on_cancel_callback(self):
        mock_callback = mock.Mock()
        self.obj.remove_on_cancel_callback(mock_callback)
        self._assert_remove_matching(spec.Basic.Cancel, mock_callback)

    def test_remove_on_close_callback(self):
        mock_callback = mock.Mock()
        self.obj.remove_on_close_callback(mock_callback)
        self._assert_remove_matching('_on_channel_close', mock_callback)

    def test_remove_on_flow_callback(self):
        mock_callback = mock.Mock()
        self.obj.remove_on_flow_callback(mock_callback)
        self._assert_remove_matching(spec.Channel.Flow, mock_callback)

    def test_remove_on_return_callback(self):
        mock_callback = mock.Mock()
        self.obj.remove_on_return_callback(mock_callback)
        self._assert_remove_matching('_on_return', mock_callback)

    def test_remove_callback_with_replies(self):
        mock_callback = mock.Mock()
        self.connection.callbacks.remove_matching.return_value = True
        self.assertTrue(
            self.obj.remove_callback(mock_callback,
                                     [spec.Basic.Qos, spec.Basic.QosOk]))
        calls = [
            mock.call(self.obj.channel_number, spec.Basic.Qos, mock.ANY),
            mock.call(self.obj.channel_number, spec.Basic.QosOk, mock.ANY)
        ]
        self.connection.callbacks.remove_matching.assert_has_calls(calls)

    def test_remove_callback_all_replies(self):
        mock_callback = mock.Mock()
        self.connection.callbacks.keys.return_value = [spec.Basic.Qos]
        self.connection.callbacks.remove_matching.return_value = True
        self.assertTrue(self.obj.remove_callback(mock_callback))
        self.connection.callbacks.keys.assert_called_once_with(
            self.obj.channel_number)
        self.connection.callbacks.remove_matching.assert_called_once_with(
            self.obj.channel_number, spec.Basic.Qos, mock.ANY)

    def test_remove_callback_returns_false_when_absent(self):
        self.connection.callbacks.keys.return_value = [spec.Basic.Qos]
        self.connection.callbacks.remove_matching.return_value = False
        self.assertFalse(self.obj.remove_callback(mock.Mock()))

    def test_basic_ack_channel_closed(self):
        self.assertRaises(exceptions.ChannelWrongStateError, self.obj.basic_ack)

    @mock.patch('pika.channel.Channel._send_method')
    def test_basic_ack_calls_send_method(self, send_method):
        self.obj._set_state(self.obj.OPEN)
        self.obj.basic_ack(1, True)
        send_method.assert_called_once_with(spec.Basic.Ack(1, True))

    def test_basic_cancel_asynch(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._consumers['ctag0'] = logging.debug
        self.obj._rpc = mock.Mock(wraps=self.obj._rpc)
        self.obj.basic_cancel(consumer_tag='ctag0')

        self.assertTrue(self.obj._rpc.called)
        self.assertFalse(self.callbacks.add.called)

    def _cancel_nowait(self, consumer_tag):
        """Register a consumer, then cancel it with nowait."""
        self.obj._consumers[consumer_tag] = logging.debug
        self.obj.basic_cancel(consumer_tag=consumer_tag)

    def test_basic_cancel_asynch_retains_tag(self):
        # The tag is kept so basic_consume cannot reissue it while a delivery
        # dispatched before the cancel is still arriving, and the callback is
        # kept so that delivery still has somewhere to go; see _on_deliver.
        self.obj._set_state(self.obj.OPEN)
        self._cancel_nowait('ctag0')

        self.assertIn('ctag0', self.obj._cancelled)
        self.assertIn('ctag0', self.obj._consumers)
        self.assertEqual(list(self.obj._nowait_cancelled), ['ctag0'])

    def test_basic_cancel_asynch_evicts_oldest_tag_beyond_cap(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._MAX_RETAINED_CANCELLED_TAGS = 3

        for index in range(5):
            self._cancel_nowait(f'ctag{index}')

        # Retention is bounded and evicts in cancellation order.
        self.assertEqual(list(self.obj._nowait_cancelled),
                         ['ctag2', 'ctag3', 'ctag4'])
        self.assertEqual(self.obj._cancelled, {'ctag2', 'ctag3', 'ctag4'})

    def test_basic_cancel_asynch_retention_is_bounded_by_default(self):
        self.obj._set_state(self.obj.OPEN)
        cap = channel.Channel._MAX_RETAINED_CANCELLED_TAGS

        for index in range(cap + 200):
            self._cancel_nowait(f'ctag{index}')

        self.assertEqual(len(self.obj._cancelled), cap)
        self.assertEqual(len(self.obj._nowait_cancelled), cap)

    def test_basic_cancel_asynch_evicted_tag_may_be_reused(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._MAX_RETAINED_CANCELLED_TAGS = 1
        self._cancel_nowait('ctag0')
        self._cancel_nowait('ctag1')

        # 'ctag0' has been evicted, so it is no longer a duplicate.
        self.obj.basic_consume('queue', logging.debug, consumer_tag='ctag0')

        self.assertIn('ctag0', self.obj._consumers)
        self.assertNotIn('ctag0', self.obj._cancelled)

    def test_consumer_tags_excludes_a_cancelled_consumer(self):
        # The callback is kept past a cancel so an in-flight delivery still
        # reaches it, but the consumer is no longer active, and this is what
        # TwistedChannel.consumer_tags publishes (#1389).
        self.obj._set_state(self.obj.OPEN)
        self.obj._consumers['live'] = logging.debug
        self.obj._consumers['gone'] = logging.debug
        self.obj.basic_cancel(consumer_tag='gone')

        self.assertIn('gone', self.obj._consumers)
        self.assertEqual(self.obj.consumer_tags, ['live'])

    def test_delivery_while_closing_is_discarded(self):
        # A callback could not acknowledge this delivery: the channel refuses
        # the frame, and that exception would escape _on_deliver into frame
        # processing and abort the transport, which is what a routine
        # channel.close() did on SelectConnection. Discarded instead, as the
        # Java client discards while quiescing (#1389).
        self.obj._set_state(self.obj.CLOSING)
        received = []
        self.obj._consumers['ctag0'] = lambda *args: received.append(args)

        method = frame.Method(self.obj.channel_number,
                              spec.Basic.Deliver('ctag0', 1))
        header = frame.Header(self.obj.channel_number, 10,
                              spec.BasicProperties())
        with mock.patch.object(self.obj, 'basic_reject') as reject:
            self.obj._on_deliver(method, header, b'body')

        self.assertEqual(
            received, [], 'the delivery reached a callback that cannot '
            'acknowledge it')
        reject.assert_not_called()

    def _undecodable_header(self):
        header = frame.Header(self.obj.channel_number, 4,
                              spec.BasicProperties())
        header.decode_error = data._FieldNestingError('too deep')
        return header

    def test_undecodable_delivery_is_rejected_without_requeue(self):
        self.obj._set_state(self.obj.OPEN)
        received = []
        with mock.patch.object(self.obj, '_rpc'):
            self.obj.basic_consume('q',
                                   lambda *args: received.append(args),
                                   consumer_tag='ctag0')
        method = frame.Method(self.obj.channel_number,
                              spec.Basic.Deliver('ctag0', 7))
        with mock.patch.object(self.obj,
                               'basic_reject') as reject, self.assertLogs(
                                   'pika.channel', 'ERROR') as logs:
            self.obj._on_deliver(method, self._undecodable_header(), b'body')
        reject.assert_called_once_with(7, requeue=False)
        self.assertEqual(received, [])
        self.assertIn('rejected without requeueing', logs.output[0])

    def test_undecodable_delivery_to_auto_ack_consumer_is_only_discarded(self):
        self.obj._set_state(self.obj.OPEN)
        received = []
        with mock.patch.object(self.obj, '_rpc'):
            self.obj.basic_consume('q',
                                   lambda *args: received.append(args),
                                   auto_ack=True,
                                   consumer_tag='ctag0')
        method = frame.Method(self.obj.channel_number,
                              spec.Basic.Deliver('ctag0', 7))
        with mock.patch.object(self.obj,
                               'basic_reject') as reject, self.assertLogs(
                                   'pika.channel', 'ERROR') as logs:
            self.obj._on_deliver(method, self._undecodable_header(), b'body')
        reject.assert_not_called()
        self.assertEqual(received, [])
        self.assertNotIn('rejected', logs.output[0])

    def test_reused_consumer_tag_forgets_auto_ack(self):
        self.obj._set_state(self.obj.OPEN)
        with mock.patch.object(self.obj, '_rpc'):
            self.obj.basic_consume('q',
                                   mock.Mock(),
                                   auto_ack=True,
                                   consumer_tag='ctag0')
            self.obj._cleanup_consumer_ref('ctag0')
            self.obj.basic_consume('q', mock.Mock(), consumer_tag='ctag0')
        method = frame.Method(self.obj.channel_number,
                              spec.Basic.Deliver('ctag0', 7))
        with mock.patch.object(self.obj,
                               'basic_reject') as reject, self.assertLogs(
                                   'pika.channel', 'ERROR'):
            self.obj._on_deliver(method, self._undecodable_header(), b'body')
        reject.assert_called_once_with(7, requeue=False)

    def test_decodable_delivery_still_reaches_the_consumer(self):
        self.obj._set_state(self.obj.OPEN)
        received = []
        with mock.patch.object(self.obj, '_rpc'):
            self.obj.basic_consume('q',
                                   lambda *args: received.append(args),
                                   consumer_tag='ctag0')
        method = frame.Method(self.obj.channel_number,
                              spec.Basic.Deliver('ctag0', 7))
        header = frame.Header(self.obj.channel_number, 4,
                              spec.BasicProperties())
        with mock.patch.object(self.obj, 'basic_reject') as reject:
            self.obj._on_deliver(method, header, b'body')
        reject.assert_not_called()
        self.assertEqual(len(received), 1)

    def test_undecodable_getok_and_return_raise_the_decode_error(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._on_getok_callback = callback = mock.Mock()
        header = self._undecodable_header()
        for handler, method in (
            (self.obj._on_getok, spec.Basic.GetOk(7, False, '', 'q', 0)),
            (self.obj._on_return, spec.Basic.Return(312, 'NO_ROUTE', '', 'q')),
        ):
            with self.subTest(method=method.NAME), self.assertRaises(
                    data._FieldNestingError):
                handler(frame.Method(self.obj.channel_number, method), header,
                        b'body')
        callback.assert_not_called()

    def test_discarded_deliveries_are_reported_once_on_close(self):
        self.obj._set_state(self.obj.CLOSING)
        self.obj._closing_reason = exceptions.ChannelClosedByClient(0, 'bye')
        self.obj._consumers['ctag0'] = logging.debug
        method = frame.Method(self.obj.channel_number,
                              spec.Basic.Deliver('ctag0', 1))
        header = frame.Header(self.obj.channel_number, 10,
                              spec.BasicProperties())
        for _ in range(3):
            self.obj._on_deliver(method, header, b'body')

        with self.assertLogs('pika.channel', level='WARNING') as logs:
            self.obj._transition_to_closed()

        discarded = [r for r in logs.records if 'Discarded' in r.getMessage()]
        self.assertEqual(len(discarded), 1, logs.output)
        self.assertIn('Discarded 3 deliveries', discarded[0].getMessage())
        # Reset, so reopening the channel does not re-report the same count.
        self.assertEqual(self.obj._discarded_while_closing, 0)

    def test_close_without_discarded_deliveries_warns_about_nothing(self):
        self.obj._set_state(self.obj.CLOSING)
        self.obj._closing_reason = exceptions.ChannelClosedByClient(0, 'bye')

        with mock.patch.object(channel.LOGGER, 'warning') as warning:
            self.obj._transition_to_closed()

        self.assertEqual([
            call for call in warning.call_args_list if 'Discarded' in call[0][0]
        ], [])

    def test_delivery_in_the_cancel_window_reaches_the_consumer(self):
        # A cancel that expects Basic.CancelOk keeps the consumer registered
        # until the reply arrives, so a delivery the broker had already
        # dispatched must still be handled rather than rejected (#1389).
        self.obj._set_state(self.obj.OPEN)
        received = []
        self.obj._consumers['ctag0'] = lambda *args: received.append(args)
        self.obj.basic_cancel('ctag0', callback=mock.Mock())
        self.assertIn('ctag0', self.obj._cancelled)

        method = frame.Method(self.obj.channel_number,
                              spec.Basic.Deliver('ctag0', 1))
        header = frame.Header(self.obj.channel_number, 10,
                              spec.BasicProperties())
        with mock.patch.object(self.obj, 'basic_reject') as reject:
            self.obj._on_deliver(method, header, b'body')

        self.assertEqual(
            len(received), 1,
            'the delivery never reached the consumer, so it was '
            'dropped in the cancel window')
        self.assertEqual(received[0][3], b'body')
        reject.assert_not_called()

    def test_nowait_cancelled_consumer_still_receives_a_delivery_in_flight(
            self):
        # A nowait cancel has no CancelOk to order against, so the broker may
        # already have dispatched a delivery. Dropping it would lose the only
        # copy of an auto_ack message, so the callback is kept and the delivery
        # reaches it (#1389).
        self.obj._set_state(self.obj.OPEN)
        received = []
        self.obj._consumers['ctag0'] = lambda *args: received.append(args)
        self.obj.basic_cancel(consumer_tag='ctag0')
        self.assertIn('ctag0', self.obj._cancelled)

        method = frame.Method(self.obj.channel_number,
                              spec.Basic.Deliver('ctag0', 1))
        header = frame.Header(self.obj.channel_number, 10,
                              spec.BasicProperties())
        with mock.patch.object(self.obj, 'basic_reject') as reject:
            self.obj._on_deliver(method, header, b'body')

        self.assertEqual(
            len(received), 1,
            'the delivery was dropped, so an auto_ack message '
            'would have been lost')
        self.assertEqual(received[0][3], b'body')
        reject.assert_not_called()

    def test_basic_cancel_asynch_evicted_tag_delivery_is_not_rejected(self):
        # Once a tag is evicted past the cap the reservation lapses, so a
        # straggling delivery for it is logged as unexpected rather than as a
        # cancelled consumer's. Either way it is left unacknowledged for the
        # broker to redeliver, and nothing is rejected.
        self.obj._set_state(self.obj.OPEN)
        self.obj._MAX_RETAINED_CANCELLED_TAGS = 1
        self._cancel_nowait('ctag0')
        self._cancel_nowait('ctag1')

        self.assertNotIn('ctag0', self.obj._cancelled)
        self.assertNotIn('ctag0', self.obj._consumers)

        method = frame.Method(self.obj.channel_number,
                              spec.Basic.Deliver('ctag0', 1))
        header = frame.Header(self.obj.channel_number, 10,
                              spec.BasicProperties())
        with contextlib.ExitStack() as stack:
            reject = stack.enter_context(
                mock.patch.object(self.obj, 'basic_reject'))
            log_error = stack.enter_context(
                mock.patch.object(channel.LOGGER, 'error'))
            self.obj._on_deliver(method, header, b'body')

        reject.assert_not_called()
        log_error.assert_called_once()
        self.assertIn('Unexpected delivery', log_error.call_args[0][0])

    def test_basic_cancel_synch_not_queued_for_eviction(self):
        # A cancel that expects Basic.CancelOk retires its own entry in
        # _on_cancelok, so it must not be evicted out from under itself.
        self.obj._set_state(self.obj.OPEN)
        self.obj._consumers['ctag0'] = logging.debug

        self.obj.basic_cancel('ctag0', callback=mock.Mock())

        self.assertIn('ctag0', self.obj._cancelled)
        self.assertEqual(len(self.obj._nowait_cancelled), 0)

    def test_basic_cancel_asynch_with_user_callback_raises_value_error(self):
        self.obj._set_state(self.obj.OPEN)
        consumer_tag = 'ctag0'
        callback_mock = mock.Mock()
        self.obj._consumers[consumer_tag] = callback_mock
        self.assertRaises(TypeError,
                          self.obj.basic_cancel,
                          consumer_tag,
                          callback='bad-callback')

    @mock.patch('pika.channel.Channel._raise_if_not_open')
    def test_basic_cancel_calls_raise_if_not_open(self, raise_if_not_open):
        self.obj._set_state(self.obj.OPEN)
        consumer_tag = 'ctag0'
        callback_mock = mock.Mock()
        self.obj._consumers[consumer_tag] = mock.Mock()

        self.obj.basic_cancel(consumer_tag, callback=callback_mock)

        raise_if_not_open.assert_called_once_with()

    def test_basic_cancel_synch(self):
        self.obj._set_state(self.obj.OPEN)
        consumer_tag = 'ctag0'
        callback_mock = mock.Mock()
        self.obj._consumers[consumer_tag] = mock.Mock()

        self.obj.basic_cancel(consumer_tag, callback=callback_mock)

        # Verify consumer tag added to the cancelled list
        self.assertListEqual(list(self.obj._cancelled), [consumer_tag])
        # Verify one CancelOk callback retires the consumer, then completes the user's
        completions = [
            c[0][2]
            for c in self.callbacks.add.call_args_list
            if c[0][1] is spec.Basic.CancelOk and
            c[0][2] != self.obj._on_synchronous_complete
        ]
        self.assertEqual(len(completions), 1)
        reply = frame.Method(1, spec.Basic.CancelOk(consumer_tag='ctag0'))
        completions[0](reply)
        callback_mock.assert_called_once_with(reply)
        self.assertNotIn(consumer_tag, self.obj._consumers)
        # Verify Channel._on_synchronous_complete callback registered
        self.callbacks.add.assert_any_call(self.obj.channel_number,
                                           spec.Basic.CancelOk,
                                           self.obj._on_synchronous_complete,
                                           arguments={'consumer_tag': 'ctag0'})

    def test_basic_cancel_ok_completes_only_its_own_cancel(self):
        # A real CallbackManager, since the mock one cannot match arguments.
        self.connection.callbacks = callback.CallbackManager()
        chan = channel.Channel(self.connection, 2, lambda _ch: None)
        chan._set_state(chan.OPEN)
        chan._consumers.update({'ctag-a': mock.Mock(), 'ctag-b': mock.Mock()})
        on_cancel_a = mock.Mock()
        on_cancel_b = mock.Mock()

        chan.basic_cancel('ctag-a', callback=on_cancel_a)
        chan.basic_cancel('ctag-b', callback=on_cancel_b)
        reply_a = frame.Method(2, spec.Basic.CancelOk(consumer_tag='ctag-a'))
        self.connection.callbacks.process(2, reply_a.method, self.connection,
                                          reply_a)

        on_cancel_a.assert_called_once_with(reply_a)
        on_cancel_b.assert_not_called()

        reply_b = frame.Method(2, spec.Basic.CancelOk(consumer_tag='ctag-b'))
        self.connection.callbacks.process(2, reply_b.method, self.connection,
                                          reply_b)

        on_cancel_a.assert_called_once_with(reply_a)
        on_cancel_b.assert_called_once_with(reply_b)

    def test_basic_cancel_synch_no_user_callback_raises_value_error(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._consumers['ctag0'] = mock.Mock()

        with self.assertRaises(TypeError):
            self.obj.basic_cancel(consumer_tag='ctag0', callback='bad-callback')

        # Verify arg error detected raised without making state changes
        self.assertIn('ctag0', self.obj._consumers)
        self.assertEqual(len(self.obj._cancelled), 0)

    def test_basic_cancel_then_close(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        consumer_tag = 'ctag0'
        self.obj._consumers[consumer_tag] = mock.Mock()
        self.obj.basic_cancel(consumer_tag, callback=callback_mock)
        try:
            self.obj.close()
        except exceptions.ChannelClosed:
            self.fail('unable to cancel consumers as channel is closing')
        self.assertTrue(self.obj.is_closing)

    @mock.patch('pika.channel.Channel._rpc')
    def test_basic_cancel_unknown_tag_still_asks_the_broker(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        on_cancel = mock.Mock()
        self.obj.basic_cancel('ctag0', callback=on_cancel)
        rpc.assert_called_once_with(spec.Basic.Cancel(consumer_tag='ctag0'),
                                    on_cancel, [(spec.Basic.CancelOk, {
                                        'consumer_tag': 'ctag0'
                                    })])
        self.assertNotIn('ctag0', self.obj._cancelled)

    @mock.patch('pika.channel.Channel._rpc')
    def test_basic_cancel_nowait_unknown_tag_sends_nothing(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        self.obj.basic_cancel('ctag0')
        self.assertFalse(rpc.called)

    @mock.patch('pika.channel.Channel._rpc')
    def test_basic_cancel_of_a_nowait_cancelled_tag_keeps_its_retention(
            self, rpc):
        self.obj._set_state(self.obj.OPEN)
        self.obj._consumers['ctag0'] = mock.Mock()
        self.obj.basic_cancel('ctag0')
        rpc.reset_mock()

        on_cancel = mock.Mock()
        self.obj.basic_cancel('ctag0', callback=on_cancel)

        self.assertIs(rpc.call_args[0][1], on_cancel)
        self.assertIn('ctag0', self.obj._consumers)
        self.assertIn('ctag0', self.obj._cancelled)
        self.assertEqual(list(self.obj._nowait_cancelled), ['ctag0'])

    def _process(self, chan, method):
        reply = frame.Method(chan.channel_number, method)
        self.connection.callbacks.process(chan.channel_number, method,
                                          self.connection, reply)
        return reply

    def _real_channel(self):
        self.connection.callbacks = callback.CallbackManager()
        chan = channel.Channel(self.connection, 2, lambda _ch: None)
        chan._set_state(chan.OPEN)
        return chan

    def test_basic_cancel_of_a_cancelling_tag_completes_on_its_own_cancel_ok(
            self):
        chan = self._real_channel()
        chan._consumers['ctag-a'] = mock.Mock()
        first = mock.Mock()
        second = mock.Mock()

        chan.basic_cancel('ctag-a', callback=first)
        chan.basic_cancel('ctag-a', callback=second)
        reply_1 = self._process(chan,
                                spec.Basic.CancelOk(consumer_tag='ctag-a'))

        first.assert_called_once_with(reply_1)
        second.assert_not_called()
        self.assertNotIn('ctag-a', chan._consumers)

        reply_2 = self._process(chan,
                                spec.Basic.CancelOk(consumer_tag='ctag-a'))

        first.assert_called_once_with(reply_1)
        second.assert_called_once_with(reply_2)

    def test_basic_cancel_of_an_unknown_tag_completes_on_the_brokers_reply(
            self):
        chan = self._real_channel()
        on_cancel = mock.Mock()

        chan.basic_cancel('never-consumed', callback=on_cancel)
        reply = self._process(
            chan, spec.Basic.CancelOk(consumer_tag='never-consumed'))

        on_cancel.assert_called_once_with(reply)

    def test_a_stale_cancel_ok_does_not_complete_a_later_cancel_of_the_tag(
            self):
        chan = self._real_channel()
        chan._consumers['ctag-a'] = mock.Mock()
        chan.basic_cancel('ctag-a', callback=mock.Mock())
        chan.basic_cancel('ctag-a', callback=mock.Mock())
        self._process(chan, spec.Basic.CancelOk(consumer_tag='ctag-a'))
        chan.basic_consume('queue', mock.Mock(), consumer_tag='ctag-a')
        later = mock.Mock()
        chan.basic_cancel('ctag-a', callback=later)

        self._process(chan, spec.Basic.CancelOk(consumer_tag='ctag-a'))

        later.assert_not_called()

    def test_basic_consume_legacy_parameter_queue(self):
        # This is for the unlikely scenario where only
        # the first parameter is updated
        self.obj._set_state(self.obj.OPEN)
        with self.assertRaises(TypeError):
            self.obj.basic_consume('queue', 'whoops this should be a callback')

    def test_basic_consume_legacy_parameter_callback(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.basic_consume(callback_mock, 'queue')

    def test_queue_declare_legacy_parameter_callback(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.queue_declare(callback_mock, 'queue')

    def test_exchange_declare_legacy_parameter_callback(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.exchange_declare(callback_mock, 'exchange')

    def test_queue_bind_legacy_parameter_callback(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.queue_bind(callback_mock, 'queue', 'exchange')

    def test_basic_cancel_legacy_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.basic_cancel(callback_mock, 'tag')

    def test_basic_get_legacy_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.basic_get(callback_mock)

    def test_basic_qos_legacy_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.basic_get(callback_mock, 0, 0, False)

    def test_basic_recover_legacy_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.basic_recover(callback_mock, True)

    def test_confirm_delivery_legacy_no_parameters(self):
        self.obj._set_state(self.obj.OPEN)
        with self.assertRaises(TypeError):
            self.obj.confirm_delivery()

    def test_confirm_delivery_legacy_nowait_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.confirm_delivery(callback_mock, True)

    def test_exchange_bind_legacy_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.exchange_bind(callback_mock, 'destination', 'source',
                                   'routing_key', True)

    def test_exchange_delete_legacy_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.exchange_delete(callback_mock, 'exchange', True)

    def test_exchange_unbind_legacy_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.exchange_unbind(callback_mock, 'destination', 'source',
                                     'routing_key', True)

    def test_flow_legacy_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.flow(callback_mock, True)

    def test_queue_delete_legacy_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.queue_delete(callback_mock, 'queue', True, True)

    def test_queue_unbind_legacy_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.queue_unbind(callback_mock, 'queue', 'exchange',
                                  'routing_key')

    def test_queue_purge_legacy_parameter(self):
        self.obj._set_state(self.obj.OPEN)
        callback_mock = mock.Mock()
        with self.assertRaises(TypeError):
            self.obj.queue_purge(callback_mock, 'queue', True)

    def test_basic_consume_channel_closed(self):
        mock_callback = mock.Mock()
        mock_on_msg_callback = mock.Mock()
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.basic_consume,
                          'test-queue',
                          mock_on_msg_callback,
                          callback=mock_callback)

    @mock.patch('pika.channel.Channel._raise_if_not_open')
    def test_basic_consume_calls_raise_if_not_open(self, raise_if_not_open):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        mock_on_msg_callback = mock.Mock()
        self.obj.basic_consume('test-queue',
                               mock_on_msg_callback,
                               callback=mock_callback)
        raise_if_not_open.assert_called_once_with()

    def test_basic_consume_consumer_tag_no_completion_callback(self):
        self.obj._set_state(self.obj.OPEN)
        expectation = 'ctag1.'
        mock_on_msg_callback = mock.Mock()
        consumer_tag = self.obj.basic_consume('test-queue',
                                              mock_on_msg_callback)[:6]
        self.assertEqual(consumer_tag, expectation)

    def test_basic_consume_consumer_tag_with_completion_callback(self):
        self.obj._set_state(self.obj.OPEN)
        expectation = 'ctag1.'
        mock_callback = mock.Mock()
        mock_on_msg_callback = mock.Mock()
        consumer_tag = self.obj.basic_consume('test-queue',
                                              mock_on_msg_callback,
                                              callback=mock_callback)[:6]
        self.assertEqual(consumer_tag, expectation)

    def test_basic_consume_consumer_tag_cancelled_full(self):
        self.obj._set_state(self.obj.OPEN)
        expectation = 'ctag1.'
        mock_on_msg_callback = mock.Mock()
        for ctag in [f'ctag1.{ii}' for ii in range(11)]:
            self.obj._cancelled.add(ctag)
        self.assertEqual(
            self.obj.basic_consume('test-queue', mock_on_msg_callback)[:6],
            expectation)

    def test_basic_consume_consumer_tag_in_consumers(self):
        self.obj._set_state(self.obj.OPEN)
        consumer_tag = 'ctag1.0'
        mock_on_msg_callback = mock.Mock()
        mock_callback = mock.Mock()
        self.obj.basic_consume('test-queue',
                               mock_on_msg_callback,
                               consumer_tag=consumer_tag,
                               callback=mock_callback)
        self.assertIn(consumer_tag, self.obj._consumers)

    def test_basic_consume_duplicate_consumer_tag_raises(self):
        self.obj._set_state(self.obj.OPEN)
        consumer_tag = 'ctag1.0'
        mock_on_msg_callback = mock.Mock()
        mock_callback = mock.Mock()
        self.obj._consumers[consumer_tag] = logging.debug
        self.assertRaises(exceptions.DuplicateConsumerTag,
                          self.obj.basic_consume, 'test-queue',
                          mock_on_msg_callback, False, False, consumer_tag,
                          None, mock_callback)

    def test_basic_consume_that_fails_to_encode_leaves_no_consumer(self):
        self.obj._set_state(self.obj.OPEN)

        def encode(_channel_number, method, _content=None):
            method.encode()

        self.connection._send_method.side_effect = encode

        with self.assertRaises(exceptions.UnsupportedAMQPFieldException):
            self.obj.basic_consume('test-queue',
                                   mock.Mock(),
                                   auto_ack=True,
                                   consumer_tag='ctag1.0',
                                   arguments={'x-bad': object()})

        self.assertEqual(self.obj.consumer_tags, [])
        self.assertEqual(self.obj._auto_ack_consumers, set())
        self.connection._send_method.side_effect = None
        self.assertEqual(
            self.obj.basic_consume('test-queue',
                                   mock.Mock(),
                                   consumer_tag='ctag1.0'), 'ctag1.0')

    def test_basic_consume_consumers_callback_value(self):
        self.obj._set_state(self.obj.OPEN)
        consumer_tag = 'ctag1.0'
        mock_on_msg_callback = mock.Mock()
        self.obj.basic_consume('test-queue',
                               mock_on_msg_callback,
                               consumer_tag=consumer_tag)
        self.assertEqual(self.obj._consumers[consumer_tag],
                         mock_on_msg_callback)

    @mock.patch('pika.channel.Channel._rpc')
    def test_basic_consume_consumers_rpc_with_no_completion_callback(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        consumer_tag = 'ctag1.0'
        mock_on_msg_callback = mock.Mock()
        self.obj.basic_consume('test-queue',
                               mock_on_msg_callback,
                               exclusive=True,
                               consumer_tag=consumer_tag,
                               arguments={'x': 1})
        expectation = spec.Basic.Consume(queue='test-queue',
                                         consumer_tag=consumer_tag,
                                         no_ack=False,
                                         exclusive=True,
                                         arguments={'x': 1})
        rpc.assert_called_once_with(expectation, self.obj._on_eventok,
                                    [(spec.Basic.ConsumeOk, {
                                        'consumer_tag': consumer_tag
                                    })])

    @mock.patch('pika.channel.Channel._rpc')
    def test_basic_consume_consumers_rpc_with_completion_callback(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        consumer_tag = 'ctag1.0'
        mock_on_msg_callback = mock.Mock()
        mock_callback = mock.Mock()
        self.obj.basic_consume('test-queue',
                               mock_on_msg_callback,
                               auto_ack=True,
                               consumer_tag=consumer_tag,
                               arguments={'y': 2},
                               callback=mock_callback)
        expectation = spec.Basic.Consume(queue='test-queue',
                                         consumer_tag=consumer_tag,
                                         no_ack=True,
                                         exclusive=False,
                                         arguments={'y': 2})
        rpc.assert_called_once_with(expectation, mock_callback,
                                    [(spec.Basic.ConsumeOk, {
                                        'consumer_tag': consumer_tag
                                    })])

    def test_basic_get_requires_callback(self):
        self.obj._set_state(self.obj.OPEN)
        with self.assertRaises(TypeError):
            self.obj.basic_get('test-queue', None)

    @mock.patch('pika.channel.Channel._send_method')
    def test_basic_get_callback(self, _unused):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.basic_get('test-queue', mock_callback)
        self.assertEqual(self.obj._on_getok_callback, mock_callback)

    @mock.patch('pika.channel.Channel._send_method')
    def test_basic_get_send_method_called(self, send_method):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.basic_get('test-queue', mock_callback)
        send_method.assert_called_once_with(
            spec.Basic.Get(queue='test-queue', no_ack=False))

    @mock.patch('pika.channel.Channel._send_method')
    def test_basic_get_send_method_called_auto_ack(self, send_method):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.basic_get('test-queue', mock_callback, auto_ack=True)
        send_method.assert_called_once_with(
            spec.Basic.Get(queue='test-queue', no_ack=True))

    @mock.patch('pika.channel.Channel._send_method')
    def test_basic_get_raises_channel_wrong_state(self, send_method):
        for state in (self.obj.CLOSED, self.obj.CLOSING, self.obj.OPENING):
            with self.subTest(state=state):
                self.obj._set_state(state)
                with self.assertRaises(exceptions.ChannelWrongStateError):
                    self.obj.basic_get('test-queue', mock.Mock())
                self.assertIsNone(self.obj._on_getok_callback)
        send_method.assert_not_called()

    def test_basic_nack_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.basic_nack, 0, False, True)

    @mock.patch('pika.channel.Channel._send_method')
    def test_basic_nack_send_method_request(self, send_method):
        self.obj._set_state(self.obj.OPEN)
        self.obj.basic_nack(1, True, False)
        send_method.assert_called_once_with(spec.Basic.Nack(1, True, False))

    def test_publish_marshaled_outputs_the_frames_when_open(self):
        self.obj._set_state(self.obj.OPEN)
        frames = [b'method', b'header', b'body']
        self.obj._publish_marshaled(frames)
        self.obj.connection._output_marshaled_frames.assert_called_once_with(
            frames)

    def test_publish_marshaled_raises_when_not_open(self):
        self.obj._set_state(self.obj.CLOSED)
        with self.assertRaises(exceptions.ChannelWrongStateError):
            self.obj._publish_marshaled([b'method'])
        self.obj.connection._output_marshaled_frames.assert_not_called()

    def test_basic_publish_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.basic_publish, 'foo', 'bar', 'baz')

    def test_basic_publish_body_of_wrong_type_raises_type_error(self):
        self.obj._set_state(self.obj.OPEN)
        for body in (bytearray(b'x'), None):
            self.assertRaisesRegex(TypeError, 'body must be bytes or str',
                                   self.obj.basic_publish, '', 'rk', body)
        self.obj.connection._output_marshaled_frames.assert_not_called()

    def test_basic_publish_marshals_and_outputs_the_message(self):
        self.obj._set_state(self.obj.OPEN)
        properties = spec.BasicProperties(content_type='text/plain')
        self.obj.basic_publish('basic_publish_test', 'routing-key-fun',
                               b'This is my body', properties, False)
        self.obj.connection._marshal_message.assert_called_once_with(
            self.obj.channel_number,
            spec.Basic.Publish(exchange='basic_publish_test',
                               routing_key='routing-key-fun',
                               mandatory=False),
            (properties, b'This is my body'))
        self.obj.connection._output_marshaled_frames.assert_called_once_with(
            self.obj.connection._marshal_message.return_value)

    def test_basic_qos_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError, self.obj.basic_qos,
                          0, False, True)

    def test_basic_qos_invalid_prefetch_size_raises_error(self):
        self.obj._set_state(self.obj.OPEN)
        with self.assertRaises(ValueError) as ex:
            self.obj.basic_qos('foo', 123)
        self.assertEqual("invalid literal for int() with base 10: 'foo'",
                         ex.exception.args[0])
        with self.assertRaises(ValueError) as ex:
            self.obj.basic_qos(-1, 123)
        self.assertIn('prefetch_size', ex.exception.args[0])

    def test_basic_qos_invalid_prefetch_count_raises_error(self):
        self.obj._set_state(self.obj.OPEN)
        with self.assertRaises(ValueError) as ex:
            self.obj.basic_qos(123, 'foo')
        self.assertEqual("invalid literal for int() with base 10: 'foo'",
                         ex.exception.args[0])
        with self.assertRaises(ValueError) as ex:
            self.obj.basic_qos(123, -1)
        self.assertIn('prefetch_count', ex.exception.args[0])

    @mock.patch('pika.channel.Channel._rpc')
    def test_basic_qos_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.basic_qos(10, 20, True, callback=mock_callback)
        rpc.assert_called_once_with(spec.Basic.Qos(10, 20, True), mock_callback,
                                    [spec.Basic.QosOk])

    def test_basic_reject_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.basic_reject, 1, False)

    @mock.patch('pika.channel.Channel._send_method')
    def test_basic_reject_send_method_request_with_int_tag(self, send_method):
        self.obj._set_state(self.obj.OPEN)
        self.obj.basic_reject(1, False)
        send_method.assert_called_once_with(spec.Basic.Reject(1, False))

    def test_basic_reject_spec_with_int_tag(self):
        decoded = spec.Basic.Reject()
        decoded.decode(b''.join(spec.Basic.Reject(1, True).encode()))

        self.assertEqual(decoded.delivery_tag, 1)
        self.assertIs(decoded.requeue, True)

    @mock.patch('pika.channel.Channel._send_method')
    def test_basic_reject_send_method_request_with_long_tag(self, send_method):
        self.obj._set_state(self.obj.OPEN)

        # NOTE: we use `sys.maxsize` for compatibility with python 3, which
        # doesn't have `sys.maxint`
        self.obj.basic_reject(sys.maxsize, True)
        send_method.assert_called_once_with(spec.Basic.Reject(
            sys.maxsize, True))

    def test_basic_reject_spec_with_long_tag(self):
        # NOTE: we use `sys.maxsize` for compatibility with python 3, which
        # doesn't have `sys.maxint`
        decoded = spec.Basic.Reject()
        decoded.decode(b''.join(spec.Basic.Reject(sys.maxsize, True).encode()))

        self.assertEqual(decoded.delivery_tag, sys.maxsize)
        self.assertIs(decoded.requeue, True)

    def test_basic_recover_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError, self.obj.basic_qos,
                          0, False, True)

    @mock.patch('pika.channel.Channel._rpc')
    def test_basic_recover_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.basic_recover(True, callback=mock_callback)
        rpc.assert_called_once_with(spec.Basic.Recover(True), mock_callback,
                                    [spec.Basic.RecoverOk])

    def test_close_in_closing_state_raises_channel_wrong_state(self):
        self.obj._set_state(self.obj.CLOSING)
        self.assertRaises(exceptions.ChannelWrongStateError, self.obj.close)
        self.assertTrue(self.obj.is_closing)

    def test_close_in_closed_state_raises_channel_wrong_state_and_stays_closed(
            self):
        self.assertTrue(self.obj.is_closed)
        self.assertRaises(exceptions.ChannelWrongStateError, self.obj.close)
        self.assertTrue(self.obj.is_closed)

    def test_close_in_opening_state(self):
        self.obj._set_state(self.obj.OPENING)
        self.obj._rpc = mock.Mock(wraps=self.obj._rpc)
        self.obj._cleanup = mock.Mock(wraps=self.obj._cleanup)

        # close() called by user
        self.obj.close(200, 'Got to go')

        self.obj._rpc.assert_called_once_with(
            spec.Channel.Close(200, 'Got to go', 0, 0), self.obj._on_closeok,
            [spec.Channel.CloseOk])

        assert isinstance(self.obj._closing_reason,
                          exceptions.ChannelClosedByClient)
        self.assertEqual(self.obj._closing_reason.reply_code, 200)
        self.assertEqual(self.obj._closing_reason.reply_text, 'Got to go')
        self.assertEqual(self.obj._state, self.obj.CLOSING)

        # OpenOk method from broker
        self.obj._on_openok(
            frame.Method(self.obj.channel_number, spec.Channel.OpenOk()))
        self.assertEqual(self.obj._state, self.obj.CLOSING)
        self.assertEqual(self.callbacks.process.call_count, 0)

        # CloseOk method from broker
        self.obj._on_closeok(
            frame.Method(self.obj.channel_number, spec.Channel.CloseOk()))
        self.assertEqual(self.obj._state, self.obj.CLOSED)

        self.callbacks.process.assert_any_call(self.obj.channel_number,
                                               '_on_channel_close', self.obj,
                                               self.obj, mock.ANY)

        self.assertEqual(self.obj._cleanup.call_count, 1)

    def test_close_in_open_state_transitions_to_closing(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj.close()
        self.assertEqual(self.obj._state, channel.Channel.CLOSING)

    def test_close_basic_cancel_called(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._consumers['abc'] = None
        with mock.patch.object(self.obj, 'basic_cancel') as basic_cancel:
            self.obj.close()
            # this is not necessary but Pika currently cancels
            # every consumer before closing the channel
            basic_cancel.assert_called_once_with(consumer_tag='abc')

    def test_close_basic_cancel_called_for_all_consumers(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._consumers['abc'] = None
        self.obj._consumers['def'] = None
        with mock.patch.object(self.obj, 'basic_cancel') as basic_cancel:
            self.obj.close()
            assert basic_cancel.call_count == 2
            basic_cancel.assert_any_call(consumer_tag='abc')
            basic_cancel.assert_any_call(consumer_tag='def')

    def test_close_with_unencodable_reply_text_leaves_channel_open(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._consumers['abc'] = None
        with mock.patch.object(self.obj, 'basic_cancel') as basic_cancel:
            with self.assertRaises(exceptions.ShortStringTooLong):
                self.obj.close(reply_text='x' * 256)
            basic_cancel.assert_not_called()

        self.assertTrue(self.obj.is_open)
        self.assertIsNone(self.obj._closing_reason)
        self.assertIn('abc', self.obj._consumers)
        self.assertNotIn('abc', self.obj._cancelled)

        self.obj.close()
        self.assertTrue(self.obj.is_closing)

    def test_close_of_a_closing_or_closed_channel_reports_its_state_not_the_reason(
            self):
        for state in (self.obj.CLOSING, self.obj.CLOSED):
            with self.subTest(state=state):
                self.obj._set_state(state)
                with self.assertRaises(exceptions.ChannelWrongStateError):
                    self.obj.close(reply_text='x' * 256)

    def test_close_with_unencodable_reply_text_while_blocking_leaves_channel_open(
            self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._blocking = spec.Queue.Declare('q')
        with self.assertRaises(exceptions.ShortStringTooLong):
            self.obj.close(reply_text='x' * 256)

        self.assertTrue(self.obj.is_open)
        self.assertIsNone(self.obj._closing_reason)
        self.assertEqual(len(self.obj._blocked), 0)

        self.obj.close()
        self.assertTrue(self.obj.is_closing)
        self.assertEqual(len(self.obj._blocked), 1)
        self.assertIsInstance(self.obj._blocked[0][0], spec.Channel.Close)

    def test_close_in_opening_state_with_unencodable_reply_text_stays_opening(
            self):
        self.obj._set_state(self.obj.OPENING)
        with self.assertRaises(exceptions.ShortStringTooLong):
            self.obj.close(reply_text='x' * 256)

        self.assertTrue(self.obj.is_opening)
        self.assertFalse(self.obj.is_closing)
        self.assertIsNone(self.obj._closing_reason)

    def test_confirm_delivery_with_bad_callback_raises_type_error(self):
        self.assertRaises(TypeError, self.obj.confirm_delivery, 'bad-callback')

    def test_confirm_delivery_raises_channel_wrong_state(self):
        cb = mock.Mock()
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.confirm_delivery, cb)

    def test_confirm_delivery_raises_method_not_implemented_for_confirms(self):
        self.obj._set_state(self.obj.OPEN)
        # Since connection is a mock.Mock, overwrite the method def with False
        self.obj.connection.publisher_confirms = False
        self.assertRaises(exceptions.MethodNotImplemented,
                          self.obj.confirm_delivery, logging.debug)

    def test_confirm_delivery_raises_method_not_implemented_for_nack(self):
        self.obj._set_state(self.obj.OPEN)
        # Since connection is a mock.Mock, overwrite the method def with False
        self.obj.connection.basic_nack = False
        self.assertRaises(exceptions.MethodNotImplemented,
                          self.obj.confirm_delivery, logging.debug)

    def test_select_confirms_reports_the_select_as_soon_as_it_is_written(self):
        self.obj._set_state(self.obj.OPEN)
        written = []
        self.obj._send_method = mock.Mock(
            side_effect=lambda method, *args: written.append(method.NAME))
        self.obj._select_confirms(mock.Mock(), mock.Mock(),
                                  lambda: written.append('on_sent'))
        self.assertEqual(written, ['Confirm.Select', 'on_sent'])

    def test_select_confirms_reports_a_queued_select_when_it_is_written(self):
        self.obj._set_state(self.obj.OPEN)
        written = []
        self.obj._send_method = mock.Mock(
            side_effect=lambda method, *args: written.append(method.NAME))
        self.obj._blocking = spec.Queue.Declare.NAME
        self.obj._select_confirms(mock.Mock(), mock.Mock(),
                                  lambda: written.append('on_sent'))
        self.assertEqual(written, [])
        self.obj._on_synchronous_complete(mock.Mock())
        self.assertEqual(written, ['Confirm.Select', 'on_sent'])

    def test_confirm_delivery_async(self):
        self.obj._set_state(self.obj.OPEN)
        user_ack_nack_callback = mock.Mock()
        self.obj.confirm_delivery(ack_nack_callback=user_ack_nack_callback)

        self.assertEqual(self.callbacks.add.call_count, 2)
        self.callbacks.add.assert_any_call(self.obj.channel_number,
                                           spec.Basic.Ack,
                                           user_ack_nack_callback, False)
        self.callbacks.add.assert_any_call(self.obj.channel_number,
                                           spec.Basic.Nack,
                                           user_ack_nack_callback, False)

    def test_confirm_delivery_callback_without_nowait_selectok(self):
        self.obj._set_state(self.obj.OPEN)
        expectation = [
            self.obj.channel_number, spec.Confirm.SelectOk,
            self.obj._on_selectok
        ]
        self.obj.confirm_delivery(ack_nack_callback=logging.debug,
                                  callback=self.obj._on_selectok)
        self.callbacks.add.assert_called_with(*expectation, arguments=None)

    def test_confirm_delivery_callback_basic_ack(self):
        self.obj._set_state(self.obj.OPEN)
        expectation = (self.obj.channel_number, spec.Basic.Ack, logging.debug,
                       False)
        self.obj.confirm_delivery(ack_nack_callback=logging.debug)
        self.callbacks.add.assert_any_call(*expectation)

    def test_confirm_delivery_callback_basic_nack(self):
        self.obj._set_state(self.obj.OPEN)
        expectation = (self.obj.channel_number, spec.Basic.Nack, logging.debug,
                       False)
        self.obj.confirm_delivery(ack_nack_callback=logging.debug)
        self.callbacks.add.assert_any_call(*expectation)

    def test_confirm_delivery_no_callback_callback_call_count(self):
        self.obj._set_state(self.obj.OPEN)
        user_ack_nack_callback = mock.Mock()
        self.obj.confirm_delivery(ack_nack_callback=user_ack_nack_callback,
                                  callback=self.obj._on_selectok)
        expectation = [
            mock.call(*[
                self.obj.channel_number, spec.Basic.Ack, user_ack_nack_callback,
                False
            ]),
            mock.call(*[
                self.obj.channel_number, spec.Basic.Nack,
                user_ack_nack_callback, False
            ]),
            mock.call(*[
                self.obj.channel_number, spec.Confirm.SelectOk,
                self.obj._on_synchronous_complete
            ],
                      arguments=None),
            mock.call(*[
                self.obj.channel_number,
                spec.Confirm.SelectOk,
                self.obj._on_selectok,
            ],
                      arguments=None)
        ]
        self.assertEqual(self.callbacks.add.call_args_list, expectation)

    def test_confirm_delivery_callback_yes_basic_ack_callback(self):
        self.obj._set_state(self.obj.OPEN)
        user_callback = mock.Mock()
        expectation = [
            self.obj.channel_number, spec.Basic.Ack, user_callback, False
        ]
        expectation_item = mock.call(*expectation)
        self.obj.confirm_delivery(ack_nack_callback=user_callback)
        self.assertIn(expectation_item, self.callbacks.add.call_args_list)

    def test_confirm_delivery_callback_yes_basic_nack_callback(self):
        self.obj._set_state(self.obj.OPEN)
        user_callback = mock.Mock()
        expectation = [
            self.obj.channel_number, spec.Basic.Nack, user_callback, False
        ]
        expectation_item = mock.call(*expectation)
        self.obj.confirm_delivery(ack_nack_callback=user_callback)
        self.assertIn(expectation_item, self.callbacks.add.call_args_list)

    def test_confirm_delivery_first_call_does_not_remove_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj.confirm_delivery(ack_nack_callback=mock.Mock())
        self.callbacks.remove.assert_not_called()

    def test_confirm_delivery_replaces_previous_callback(self):
        self.obj._set_state(self.obj.OPEN)
        first_callback = mock.Mock()
        second_callback = mock.Mock()

        self.obj.confirm_delivery(ack_nack_callback=first_callback)
        self.obj.confirm_delivery(ack_nack_callback=second_callback)

        # The previously registered callback is removed for both Ack and Nack
        self.callbacks.remove.assert_any_call(self.obj.channel_number,
                                              spec.Basic.Ack, first_callback)
        self.callbacks.remove.assert_any_call(self.obj.channel_number,
                                              spec.Basic.Nack, first_callback)
        # The most recent callback is the one tracked for future replacement
        self.assertIs(self.obj._on_ack_nack_callback, second_callback)

    def test_consumer_tags(self):
        self.assertListEqual(self.obj.consumer_tags,
                             list(self.obj._consumers.keys()))

    def test_exchange_bind_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.exchange_bind, 'foo', 'bar', 'baz', None,
                          None)

    def test_exchange_bind_raises_value_error_on_invalid_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError, self.obj.exchange_bind, 'foo', 'bar',
                          'baz', None, 'callback')

    @mock.patch('pika.channel.Channel._rpc')
    def test_exchange_bind_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.exchange_bind('foo',
                               'bar',
                               'baz',
                               arguments={'x': 1},
                               callback=mock_callback)
        rpc.assert_called_once_with(
            spec.Exchange.Bind(0, 'foo', 'bar', 'baz', False, {'x': 1}),
            mock_callback, [spec.Exchange.BindOk])

    @mock.patch('pika.channel.Channel._rpc')
    def test_exchange_bind_rpc_request_nowait(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        self.obj.exchange_bind('foo', 'bar', 'baz', callback=None)
        rpc.assert_called_once_with(
            spec.Exchange.Bind(0, 'foo', 'bar', 'baz', True, {}), None, [])

    def test_exchange_declare_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.exchange_declare,
                          exchange='foo')

    def test_exchange_declare_raises_value_error_on_invalid_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError,
                          self.obj.exchange_declare,
                          'foo',
                          callback='callback')

    @mock.patch('pika.channel.Channel._rpc')
    def test_exchange_declare_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.exchange_declare('foo',
                                  exchange_type='topic',
                                  passive=True,
                                  durable=False,
                                  auto_delete=True,
                                  internal=False,
                                  arguments={'x': 1},
                                  callback=mock_callback)
        rpc.assert_called_once_with(
            spec.Exchange.Declare(0, 'foo', 'topic', True, False, True, False,
                                  False, {'x': 1}), mock_callback,
            [spec.Exchange.DeclareOk])

    @mock.patch('pika.channel.Channel._rpc')
    def test_exchange_declare_rpc_request_nowait(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        self.obj.exchange_declare('foo', callback=None)
        rpc.assert_called_once_with(
            spec.Exchange.Declare(0, 'foo', 'direct', False, False, False,
                                  False, True, {}), None, [])

    def test_exchange_delete_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.exchange_delete,
                          exchange='foo')

    def test_exchange_delete_raises_value_error_on_invalid_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError,
                          self.obj.exchange_delete,
                          'foo',
                          callback='callback')

    @mock.patch('pika.channel.Channel._rpc')
    def test_exchange_delete_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.exchange_delete('foo', if_unused=True, callback=mock_callback)
        rpc.assert_called_once_with(
            spec.Exchange.Delete(0, 'foo', if_unused=True, nowait=False),
            mock_callback, [spec.Exchange.DeleteOk])

    @mock.patch('pika.channel.Channel._rpc')
    def test_exchange_delete_rpc_request_nowait(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        self.obj.exchange_delete('foo', callback=None)
        rpc.assert_called_once_with(
            spec.Exchange.Delete(0, 'foo', if_unused=False, nowait=True), None,
            [])

    def test_exchange_unbind_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.exchange_unbind, None, 'foo', 'bar', 'baz')

    def test_exchange_unbind_raises_value_error_on_invalid_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError,
                          self.obj.exchange_unbind,
                          'foo',
                          'bar',
                          'baz',
                          callback='callback')

    @mock.patch('pika.channel.Channel._rpc')
    def test_exchange_unbind_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.exchange_unbind('foo',
                                 'bar',
                                 'baz',
                                 arguments={'x': 1},
                                 callback=mock_callback)
        rpc.assert_called_once_with(
            spec.Exchange.Unbind(0, 'foo', 'bar', 'baz', False, {'x': 1}),
            mock_callback, [spec.Exchange.UnbindOk])

    @mock.patch('pika.channel.Channel._rpc')
    def test_exchange_unbind_rpc_request_nowait(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        self.obj.exchange_unbind('foo', 'bar', 'baz', callback=None)
        rpc.assert_called_once_with(
            spec.Exchange.Unbind(0, 'foo', 'bar', 'baz', True, None), None, [])

    def test_flow_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError, self.obj.flow,
                          True, 'foo')

    def test_flow_raises_invalid_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError, self.obj.flow, True, 'foo')

    @mock.patch('pika.channel.Channel._rpc')
    def test_flow_on_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.flow(True, callback=mock_callback)
        rpc.assert_called_once_with(spec.Channel.Flow(True),
                                    self.obj._on_flowok, [spec.Channel.FlowOk])

    @mock.patch('pika.channel.Channel._rpc')
    def test_flow_off_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.flow(False, callback=mock_callback)
        rpc.assert_called_once_with(spec.Channel.Flow(False),
                                    self.obj._on_flowok, [spec.Channel.FlowOk])

    @mock.patch('pika.channel.Channel._rpc')
    def test_flow_on_flowok_callback(self, _rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.flow(True, callback=mock_callback)
        self.assertEqual(self.obj._on_flowok_callback, mock_callback)

    def test_is_closed_true(self):
        self.obj._set_state(self.obj.CLOSED)
        self.assertTrue(self.obj.is_closed)

    def test_is_closed_false(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertFalse(self.obj.is_closed)

    def test_is_closing_true(self):
        self.obj._set_state(self.obj.CLOSING)
        self.assertTrue(self.obj.is_closing)

    def test_is_closing_false(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertFalse(self.obj.is_closing)

    @mock.patch('pika.channel.Channel._rpc')
    def test_channel_open_add_callbacks_called(self, _rpc):
        with mock.patch.object(self.obj, '_add_callbacks') as _add_callbacks:
            self.obj.open()
            _add_callbacks.assert_called_once_with()

    def test_queue_bind_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.queue_bind, '', 'foo', 'bar', 'baz')

    def test_queue_bind_raises_value_error_on_invalid_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError,
                          self.obj.queue_bind,
                          'foo',
                          'bar',
                          'baz',
                          callback='callback')

    @mock.patch('pika.channel.Channel._rpc')
    def test_queue_bind_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.queue_bind('foo',
                            'bar',
                            'baz',
                            arguments={'x': 1},
                            callback=mock_callback)
        rpc.assert_called_once_with(
            spec.Queue.Bind(0, 'foo', 'bar', 'baz', False, {'x': 1}),
            mock_callback, [spec.Queue.BindOk])

    @mock.patch('pika.channel.Channel._rpc')
    def test_queue_bind_rpc_request_nowait(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        self.obj.queue_bind('foo', 'bar', 'baz', callback=None)
        rpc.assert_called_once_with(
            spec.Queue.Bind(0, 'foo', 'bar', 'baz', True, {}), None, [])

    def test_queue_declare_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.queue_declare,
                          queue='foo',
                          callback=None)

    def test_queue_declare_raises_value_error_on_invalid_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError,
                          self.obj.queue_declare,
                          'foo',
                          callback='callback')

    @mock.patch('pika.channel.Channel._rpc')
    def test_queue_declare_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.queue_declare('foo',
                               passive=False,
                               durable=True,
                               exclusive=False,
                               auto_delete=True,
                               arguments={'x': 1},
                               callback=mock_callback)
        rpc.assert_called_once_with(
            spec.Queue.Declare(0, 'foo', False, True, False, True, False,
                               {'x': 1}), mock_callback,
            [(spec.Queue.DeclareOk, {
                'queue': 'foo'
            })])

    @mock.patch('pika.channel.Channel._rpc')
    def test_queue_declare_rpc_request_nowait(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        self.obj.queue_declare('foo', callback=None)
        rpc.assert_called_once_with(
            spec.Queue.Declare(0, 'foo', False, False, False, False, True, {}),
            None, [])

    def test_queue_delete_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.queue_delete,
                          queue='foo')

    def test_queue_delete_raises_value_error_on_invalid_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError,
                          self.obj.queue_delete,
                          'foo',
                          callback='callback')

    @mock.patch('pika.channel.Channel._rpc')
    def test_queue_delete_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.queue_delete('foo', callback=mock_callback, if_unused=True)
        rpc.assert_called_once_with(
            spec.Queue.Delete(0, 'foo', True, False, False), mock_callback,
            [spec.Queue.DeleteOk])

    @mock.patch('pika.channel.Channel._rpc')
    def test_queue_delete_rpc_request_nowait(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        self.obj.queue_delete('foo', callback=None, if_empty=True)
        rpc.assert_called_once_with(
            spec.Queue.Delete(0, 'foo', False, True, True), None, [])

    def test_queue_purge_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.queue_purge,
                          queue='foo')

    def test_queue_purge_raises_value_error_on_invalid_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError,
                          self.obj.queue_purge,
                          'foo',
                          callback='callback')

    @mock.patch('pika.channel.Channel._rpc')
    def test_queue_purge_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.queue_purge('foo', callback=mock_callback)
        rpc.assert_called_once_with(spec.Queue.Purge(0, 'foo', False),
                                    mock_callback, [spec.Queue.PurgeOk])

    @mock.patch('pika.channel.Channel._rpc')
    def test_queue_purge_rpc_request_nowait(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        self.obj.queue_purge('foo', callback=None)
        rpc.assert_called_once_with(spec.Queue.Purge(0, 'foo', True), None, [])

    def test_queue_unbind_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj.queue_unbind,
                          'foo',
                          'bar',
                          'baz',
                          callback=None)

    def test_queue_unbind_raises_value_error_on_invalid_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError,
                          self.obj.queue_unbind,
                          'foo',
                          'bar',
                          'baz',
                          callback='callback')

    @mock.patch('pika.channel.Channel._rpc')
    def test_queue_unbind_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.queue_unbind('foo',
                              'bar',
                              'baz',
                              arguments={'x': 1},
                              callback=mock_callback)
        rpc.assert_called_once_with(
            spec.Queue.Unbind(0, 'foo', 'bar', 'baz', {'x': 1}), mock_callback,
            [spec.Queue.UnbindOk])

    def test_unbind_and_delete_raise_type_error_for_omitted_names(self):
        self.obj._set_state(self.obj.OPEN)
        for label, argument, call in (
            ('exchange_delete', 'exchange', lambda: self.obj.exchange_delete()),
            ('exchange_unbind destination', 'destination',
             lambda: self.obj.exchange_unbind(source='src')),
            ('exchange_unbind source', 'source',
             lambda: self.obj.exchange_unbind('dest')),
            ('queue_unbind exchange', 'exchange',
             lambda: self.obj.queue_unbind('q')),
        ):
            with self.subTest(label), self.assertRaisesRegex(
                    TypeError, f"required positional argument: '{argument}'"):
                call()

    def test_unbind_and_delete_reject_none_while_an_rpc_is_pending(self):
        # A queued method is only encoded once the pending reply arrives, so an
        # unchecked None would raise inside frame dispatch instead of here.
        chan = self._real_channel()
        chan.queue_declare('q', callback=mock.Mock())
        for label, argument, call in (
            ('exchange_delete', 'exchange', lambda: chan.exchange_delete(None)),
            ('exchange_unbind destination', 'destination',
             lambda: chan.exchange_unbind(None, 'src')),
            ('exchange_unbind source', 'source',
             lambda: chan.exchange_unbind('dest', None)),
            ('queue_unbind exchange', 'exchange',
             lambda: chan.queue_unbind('q', None)),
        ):
            with self.subTest(label), self.assertRaisesRegex(
                    TypeError, f'^{argument} must be a str or bytes'):
                call()
        self.assertEqual(len(chan._blocked), 0)

    def test_unbind_and_delete_accept_bytes_names(self):
        # 1.5.1 sent bytes names, so each must still encode.
        chan = self._real_channel()
        for label, call in (
            ('exchange_delete',
             lambda: chan.exchange_delete(b'logs', callback=mock.Mock())),
            ('exchange_unbind',
             lambda: chan.exchange_unbind(b'dest', b'src', callback=mock.Mock())
            ),
            ('queue_unbind',
             lambda: chan.queue_unbind('q', b'logs', callback=mock.Mock())),
        ):
            with self.subTest(label):
                call()
                method = chan.connection._send_method.call_args[0][1]
                self.assertIn(b'logs' if label != 'exchange_unbind' else b'src',
                              b''.join(method.encode()))
                chan._blocking = None

    def test_tx_commit_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError, self.obj.tx_commit,
                          None)

    @mock.patch('pika.channel.Channel._rpc')
    def test_tx_commit_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.tx_commit(callback=mock_callback)
        rpc.assert_called_once_with(spec.Tx.Commit(), mock_callback,
                                    [spec.Tx.CommitOk])

    @mock.patch('pika.channel.Channel._rpc')
    def test_tx_rollback_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.tx_rollback(callback=mock_callback)
        rpc.assert_called_once_with(spec.Tx.Rollback(), mock_callback,
                                    [spec.Tx.RollbackOk])

    @mock.patch('pika.channel.Channel._rpc')
    def test_tx_select_rpc_request(self, rpc):
        self.obj._set_state(self.obj.OPEN)
        mock_callback = mock.Mock()
        self.obj.tx_select(callback=mock_callback)
        rpc.assert_called_once_with(spec.Tx.Select(), mock_callback,
                                    [spec.Tx.SelectOk])

    # Test internal methods

    def test_add_callbacks_basic_cancel_empty_added(self):
        self.obj._add_callbacks()
        self.callbacks.add.assert_any_call(self.obj.channel_number,
                                           spec.Basic.Cancel,
                                           self.obj._on_cancel, False)

    def test_add_callbacks_basic_get_empty_added(self):
        self.obj._add_callbacks()
        self.callbacks.add.assert_any_call(self.obj.channel_number,
                                           spec.Basic.GetEmpty,
                                           self.obj._on_getempty, False)

    def test_add_callbacks_channel_close_added(self):
        self.obj._add_callbacks()
        self.callbacks.add.assert_any_call(self.obj.channel_number,
                                           spec.Channel.Close,
                                           self.obj._on_close_from_broker, True)

    def test_add_callbacks_channel_flow_added(self):
        self.obj._add_callbacks()
        self.callbacks.add.assert_any_call(self.obj.channel_number,
                                           spec.Channel.Flow, self.obj._on_flow,
                                           False)

    def test_cleanup(self):
        self.obj._cleanup()
        self.callbacks.cleanup.assert_called_once_with(
            str(self.obj.channel_number))

    def test_cleanup_releases_consumer_state(self):
        self.obj._set_state(self.obj.OPEN)
        self._cancel_nowait('ctag0')
        self.obj._consumers['ctag1'] = logging.debug

        self.obj._cleanup()

        self.assertEqual(self.obj._consumers, {})
        self.assertEqual(self.obj._cancelled, set())
        self.assertEqual(len(self.obj._nowait_cancelled), 0)

    def test_handle_content_frame_method_returns_none(self):
        frame_value = frame.Method(1, spec.Basic.Deliver('ctag0', 1))
        self.assertEqual(self.obj._handle_content_frame(frame_value), None)

    def test_handle_content_frame_sets_method_frame(self):
        frame_value = frame.Method(1, spec.Basic.Deliver('ctag0', 1))
        self.obj._handle_content_frame(frame_value)
        self.assertEqual(self.obj._content_assembler._method_frame, frame_value)

    def test_handle_content_frame_sets_header_frame(self):
        frame_value = frame.Header(1, 10, spec.BasicProperties())
        self.obj._handle_content_frame(frame_value)
        self.assertEqual(self.obj._content_assembler._header_frame, frame_value)

    def test_handle_content_frame_basic_deliver_called(self):
        method_value = frame.Method(1, spec.Basic.Deliver('ctag0', 1))
        self.obj._handle_content_frame(method_value)
        header_value = frame.Header(1, 10, spec.BasicProperties())
        self.obj._handle_content_frame(header_value)
        body_value = frame.Body(1, b'0123456789')
        with mock.patch.object(self.obj, '_on_deliver') as deliver:
            self.obj._handle_content_frame(body_value)
            deliver.assert_called_once_with(method_value, header_value,
                                            b'0123456789')

    def test_handle_content_frame_basic_get_called(self):
        method_value = frame.Method(1, spec.Basic.GetOk('ctag0', True))
        self.obj._handle_content_frame(method_value)
        header_value = frame.Header(1, 10, spec.BasicProperties())
        self.obj._handle_content_frame(header_value)
        body_value = frame.Body(1, b'0123456789')
        with mock.patch.object(self.obj, '_on_getok') as getok:
            self.obj._handle_content_frame(body_value)
            getok.assert_called_once_with(method_value, header_value,
                                          b'0123456789')

    def test_handle_content_frame_basic_return_called(self):
        method_value = frame.Method(
            1,
            spec.Basic.Return(999, 'Reply Text', 'exchange_value',
                              'routing.key'))
        self.obj._handle_content_frame(method_value)
        header_value = frame.Header(1, 10, spec.BasicProperties())
        self.obj._handle_content_frame(header_value)
        body_value = frame.Body(1, b'0123456789')
        with mock.patch.object(self.obj, '_on_return') as basic_return:
            self.obj._handle_content_frame(body_value)
            basic_return.assert_called_once_with(method_value, header_value,
                                                 b'0123456789')

    def test_has_content_true(self):
        self.assertTrue(spec.has_content(spec.Basic.GetOk.INDEX))

    def test_has_content_false(self):
        self.assertFalse(spec.has_content(spec.Basic.Ack.INDEX))

    def test_on_cancel_not_appended_cancelled(self):
        consumer_tag = 'ctag0'
        frame_value = frame.Method(1, spec.Basic.Cancel(consumer_tag))
        self.obj._on_cancel(frame_value)
        self.assertNotIn(consumer_tag, self.obj._cancelled)

    def test_on_cancel_removed_consumer(self):
        consumer_tag = 'ctag0'
        self.obj._consumers[consumer_tag] = logging.debug
        frame_value = frame.Method(1, spec.Basic.Cancel(consumer_tag))
        self.obj._on_cancel(frame_value)
        self.assertNotIn(consumer_tag, self.obj._consumers)

    def test_on_cancel_replies_cancelok_when_broker_accepts_it(self):
        consumer_tag = 'ctag0'
        self.obj._set_state(self.obj.OPEN)
        self.connection.accept_consumer_cancel_ok = True
        self.obj._send_method = mock.Mock()
        frame_value = frame.Method(1, spec.Basic.Cancel(consumer_tag))
        self.obj._on_cancel(frame_value)
        self.obj._send_method.assert_called_once_with(
            spec.Basic.CancelOk(consumer_tag=consumer_tag))

    def test_on_cancel_no_cancelok_when_broker_does_not_accept_it(self):
        self.obj._set_state(self.obj.OPEN)
        self.connection.accept_consumer_cancel_ok = False
        self.obj._send_method = mock.Mock()
        frame_value = frame.Method(1, spec.Basic.Cancel('ctag0'))
        self.obj._on_cancel(frame_value)
        self.obj._send_method.assert_not_called()

    def test_on_cancel_no_cancelok_when_channel_closing(self):
        self.obj._set_state(self.obj.CLOSING)
        self.connection.accept_consumer_cancel_ok = True
        self.obj._send_method = mock.Mock()
        frame_value = frame.Method(1, spec.Basic.Cancel('ctag0'))
        self.obj._on_cancel(frame_value)
        self.obj._send_method.assert_not_called()

    def test_on_cancel_replies_cancelok_with_user_cancel_in_flight(self):
        consumer_tag = 'ctag0'
        self.obj._set_state(self.obj.OPEN)
        self.connection.accept_consumer_cancel_ok = True
        self.obj._consumers[consumer_tag] = logging.debug
        self.obj._cancelled.add(consumer_tag)
        self.obj._send_method = mock.Mock()
        frame_value = frame.Method(1, spec.Basic.Cancel(consumer_tag))
        self.obj._on_cancel(frame_value)
        self.obj._send_method.assert_called_once_with(
            spec.Basic.CancelOk(consumer_tag=consumer_tag))
        # The user-initiated cancel still owns the cleanup on its Cancel-ok
        self.assertIn(consumer_tag, self.obj._consumers)

    def test_on_cancelok_removed_consumer(self):
        consumer_tag = 'ctag0'
        self.obj._consumers[consumer_tag] = logging.debug
        frame_value = frame.Method(1, spec.Basic.CancelOk(consumer_tag))
        self.obj._on_cancelok(frame_value, mock.Mock())
        self.assertNotIn(consumer_tag, self.obj._consumers)

    def test_on_close_from_broker_in_open_state(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._send_method = mock.Mock(wraps=self.obj._send_method)
        self.obj._cleanup = mock.Mock(wraps=self.obj._cleanup)

        method_frame = frame.Method(self.obj.channel_number,
                                    spec.Channel.Close(400, 'error'))
        self.obj._on_close_from_broker(method_frame)

        self.assertTrue(self.obj.is_closed,
                        f'Channel was not closed; state={self.obj._state}')

        self.obj._send_method.assert_called_once_with(spec.Channel.CloseOk())

        self.callbacks.process.assert_any_call(self.obj.channel_number,
                                               '_on_channel_close', self.obj,
                                               self.obj, mock.ANY)

        reason = self.callbacks.process.call_args_list[0][0][4]
        self.assertIsInstance(reason, exceptions.ChannelClosedByBroker)
        self.assertEqual((reason.reply_code, reason.reply_text), (400, 'error'))

        self.assertEqual(self.obj._cleanup.call_count, 1)

    def test_on_close_from_broker_in_closing_state(self):
        self.obj._set_state(self.obj.CLOSING)
        self.obj._cleanup = mock.Mock(wraps=self.obj._cleanup)

        method_frame = frame.Method(self.obj.channel_number,
                                    spec.Channel.Close(400, 'error'))
        self.obj._on_close_from_broker(method_frame)

        # Verify didn't alter state (will wait for CloseOk)
        self.assertTrue(self.obj.is_closing,
                        f'Channel was not closed; state={self.obj._state}')

        assert isinstance(self.obj._closing_reason,
                          exceptions.ChannelClosedByBroker)
        self.assertEqual(self.obj._closing_reason.reply_code, 400)
        self.assertEqual(self.obj._closing_reason.reply_text, 'error')

        self.assertFalse(self.callbacks.process.called,
                         self.callbacks.process.call_args_list)

        self.assertFalse(self.obj._cleanup.called)

    @mock.patch('logging.Logger.warning')
    def test_on_close_from_broker_warning(self, warning):
        self.obj._state = channel.Channel.OPEN
        method_frame = frame.Method(self.obj.channel_number,
                                    spec.Channel.Close(999, 'Test_Value'))
        self.obj._on_close_from_broker(method_frame)
        warning.assert_called_once_with(
            'Received remote Channel.Close (%s): %r on %s',
            method_frame.method.reply_code, method_frame.method.reply_text,
            self.obj)

        self.assertIsInstance(self.obj._closing_reason,
                              exceptions.ChannelClosedByBroker)

    def _verify_on_close_meta_transitions_to_closed(self, initial_state):
        self.obj._set_state(initial_state)
        self.obj._cleanup = mock.Mock(wraps=self.obj._cleanup)

        reason = Exception('Oops')
        self.obj._on_close_meta(reason)

        self.assertTrue(self.obj.is_closed)

        self.assertEqual(self.obj._cleanup.call_count, 1)

        self.assertEqual(self.callbacks.process.call_count, 2)

        self.callbacks.process.assert_any_call(self.obj.channel_number,
                                               '_on_channel_close', self.obj,
                                               self.obj, reason)

        self.callbacks.process.assert_any_call(
            self.obj.channel_number, self.obj._ON_CHANNEL_CLEANUP_CB_KEY,
            self.obj, self.obj)

    def test_on_close_meta_in_opening_state_transitions_to_closed(self):
        self._verify_on_close_meta_transitions_to_closed(self.obj.OPENING)

    def test_on_close_meta_in_open_state_transitions_to_closed(self):
        self._verify_on_close_meta_transitions_to_closed(self.obj.OPEN)

    def test_on_close_meta_in_closing_state_transitions_to_closed(self):
        self._verify_on_close_meta_transitions_to_closed(self.obj.CLOSING)

    def test_on_close_meta_in_closed_state_is_suppressed(self):
        self.obj._cleanup = mock.Mock(wraps=self.obj._cleanup)
        self.obj._set_state(self.obj.CLOSED)

        self.obj._on_close_meta(Exception('Internal error'))

        self.assertTrue(self.obj.is_closed)
        self.assertEqual(self.callbacks.process.call_count, 0)
        self.assertEqual(self.obj._cleanup.call_count, 0)

    def test_on_deliver_callback_called(self):
        self.obj._set_state(self.obj.OPEN)
        consumer_tag = 'ctag0'
        mock_callback = mock.Mock()
        self.obj._consumers[consumer_tag] = mock_callback
        method_value = frame.Method(1, spec.Basic.Deliver(consumer_tag, 1))
        header_value = frame.Header(1, 10, spec.BasicProperties())
        body_value = b'0123456789'
        self.obj._on_deliver(method_value, header_value, body_value)
        mock_callback.assert_called_with(self.obj, method_value.method,
                                         header_value.properties, body_value)

    def test_on_closeok(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._cleanup = mock.Mock(wraps=self.obj._cleanup)

        # Close from user
        self.obj.close(200, 'All is well')
        assert isinstance(self.obj._closing_reason,
                          exceptions.ChannelClosedByClient)
        self.assertEqual(self.obj._closing_reason.reply_code, 200)
        self.assertEqual(self.obj._closing_reason.reply_text, 'All is well')
        self.assertEqual(self.obj._state, self.obj.CLOSING)

        self.obj._on_closeok(
            frame.Method(self.obj.channel_number, spec.Channel.CloseOk()))

        self.assertTrue(self.obj.is_closed,
                        f'Channel was not closed; state={self.obj._state}')

        self.callbacks.process.assert_any_call(self.obj.channel_number,
                                               '_on_channel_close', self.obj,
                                               self.obj, mock.ANY)
        reason = self.callbacks.process.call_args_list[0][0][4]
        self.assertIsInstance(reason, exceptions.ChannelClosedByClient)
        self.assertEqual((reason.reply_code, reason.reply_text),
                         (200, 'All is well'))

        self.assertEqual(self.obj._cleanup.call_count, 1)

    def test_on_closeok_following_close_from_broker(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._cleanup = mock.Mock(wraps=self.obj._cleanup)

        # Close from user
        self.obj.close(0, 'All is well')
        assert isinstance(self.obj._closing_reason,
                          exceptions.ChannelClosedByClient)
        self.assertEqual(self.obj._closing_reason.reply_code, 0)
        self.assertEqual(self.obj._closing_reason.reply_text, 'All is well')
        self.assertEqual(self.obj._state, self.obj.CLOSING)

        # Close from broker before Channel.CloseOk
        self.obj._on_close_from_broker(
            frame.Method(self.obj.channel_number,
                         spec.Channel.Close(400, 'broker is having a bad day')))

        assert isinstance(self.obj._closing_reason,
                          exceptions.ChannelClosedByBroker)
        self.assertEqual((self.obj._closing_reason.reply_code,
                          self.obj._closing_reason.reply_text),
                         (400, 'broker is having a bad day'))
        self.assertEqual(self.obj._state, self.obj.CLOSING)

        self.obj._on_closeok(
            frame.Method(self.obj.channel_number, spec.Channel.CloseOk()))

        # Verify this completes closing of the channel
        self.assertTrue(self.obj.is_closed,
                        f'Channel was not closed; state={self.obj._state}')

        self.assertEqual(self.callbacks.process.call_count, 2)

        self.callbacks.process.assert_any_call(self.obj.channel_number,
                                               '_on_channel_close', self.obj,
                                               self.obj, mock.ANY)

        self.assertEqual(self.obj._cleanup.call_count, 1)

    @mock.patch('logging.Logger.debug')
    def test_on_getempty(self, debug):
        method_frame = frame.Method(self.obj.channel_number,
                                    spec.Basic.GetEmpty())
        self.obj._on_getempty(method_frame)
        debug.assert_called_with('Received Basic.GetEmpty: %r', method_frame)

    @mock.patch('logging.Logger.error')
    def test_on_getok_no_callback(self, error):
        method_value = frame.Method(1, spec.Basic.GetOk('ctag0', True))
        header_value = frame.Header(1, 10, spec.BasicProperties())
        body_value = b'0123456789'
        self.obj._on_getok(method_value, header_value, body_value)
        error.assert_called_with('Basic.GetOk received with no active callback')

    def test_on_getok_callback_called(self):
        mock_callback = mock.Mock()
        self.obj._on_getok_callback = mock_callback
        method_value = frame.Method(1, spec.Basic.GetOk('ctag0', True))
        header_value = frame.Header(1, 10, spec.BasicProperties())
        body_value = b'0123456789'
        self.obj._on_getok(method_value, header_value, body_value)
        mock_callback.assert_called_once_with(self.obj, method_value.method,
                                              header_value.properties,
                                              body_value)

    def test_on_getok_callback_reset(self):
        mock_callback = mock.Mock()
        self.obj._on_getok_callback = mock_callback
        method_value = frame.Method(1, spec.Basic.GetOk('ctag0', True))
        header_value = frame.Header(1, 10, spec.BasicProperties())
        body_value = b'0123456789'
        self.obj._on_getok(method_value, header_value, body_value)
        self.assertIsNone(self.obj._on_getok_callback)

    @mock.patch('logging.Logger.debug')
    def test_on_confirm_selectok(self, debug):
        method_frame = frame.Method(self.obj.channel_number,
                                    spec.Confirm.SelectOk())
        self.obj._on_selectok(method_frame)
        debug.assert_called_with('Confirm.SelectOk Received: %r', method_frame)

    @mock.patch('logging.Logger.debug')
    def test_on_eventok(self, debug):
        method_frame = frame.Method(self.obj.channel_number,
                                    spec.Basic.GetEmpty())
        self.obj._on_eventok(method_frame)
        debug.assert_called_with('Discarding frame %r', method_frame)

    @mock.patch('logging.Logger.warning')
    def test_on_flow(self, warning):
        self.obj._has_on_flow_callback = False
        method_frame = frame.Method(self.obj.channel_number,
                                    spec.Channel.Flow())
        self.obj._on_flow(method_frame)
        warning.assert_called_with('Channel.Flow received from server')

    @mock.patch('logging.Logger.warning')
    def test_on_flow_with_callback(self, warning):
        method_frame = frame.Method(self.obj.channel_number,
                                    spec.Channel.Flow())
        self.obj._on_flowok_callback = logging.debug
        self.obj._on_flow(method_frame)
        self.assertEqual(len(warning.call_args_list), 1)

    @mock.patch('logging.Logger.warning')
    def test_on_flowok(self, warning):
        method_frame = frame.Method(self.obj.channel_number,
                                    spec.Channel.FlowOk())
        self.obj._on_flowok(method_frame)
        warning.assert_called_with('Channel.FlowOk received with no active '
                                   'callbacks')

    def test_on_flowok_calls_callback(self):
        method_frame = frame.Method(self.obj.channel_number,
                                    spec.Channel.FlowOk())
        mock_callback = mock.Mock()
        self.obj._on_flowok_callback = mock_callback
        self.obj._on_flowok(method_frame)
        mock_callback.assert_called_once_with(method_frame.method.active)

    def test_on_flowok_callback_reset(self):
        method_frame = frame.Method(self.obj.channel_number,
                                    spec.Channel.FlowOk())
        mock_callback = mock.Mock()
        self.obj._on_flowok_callback = mock_callback
        self.obj._on_flowok(method_frame)
        self.assertIsNone(self.obj._on_flowok_callback)

    def test_on_openok_no_callback(self):
        self.obj._on_openok_callback = None
        method_value = frame.Method(1, spec.Channel.OpenOk())
        self.obj._on_openok(method_value)
        self.assertEqual(self.obj._state, self.obj.OPEN)

    def test_on_openok_callback_called(self):
        mock_callback = mock.Mock()
        self.obj._on_openok_callback = mock_callback
        method_value = frame.Method(1, spec.Channel.OpenOk())
        self.obj._on_openok(method_value)
        mock_callback.assert_called_once_with(self.obj)

    def test_onreturn(self):
        method_value = frame.Method(
            1,
            spec.Basic.Return(999, 'Reply Text', 'exchange_value',
                              'routing.key'))
        header_value = frame.Header(1, 10, spec.BasicProperties())
        body_value = b'0123456789'
        self.obj._on_return(method_value, header_value, body_value)
        self.callbacks.process.assert_called_with(self.obj.channel_number,
                                                  '_on_return', self.obj,
                                                  self.obj, method_value.method,
                                                  header_value.properties,
                                                  body_value)

    @mock.patch('pika.channel.Channel._rpc')
    def test_on_synchronous_complete(self, rpc):
        mock_callback = mock.Mock()
        expectation = [
            spec.Queue.Unbind(0, 'foo', 'bar', 'baz'), mock_callback,
            [spec.Queue.UnbindOk]
        ]
        self.obj._blocked = collections.deque([expectation])
        self.obj._on_synchronous_complete(
            frame.Method(self.obj.channel_number, spec.Basic.Ack(1)))
        rpc.assert_called_once_with(*expectation)

    def test_repr(self):
        text = repr(self.obj)
        self.assertTrue(text.startswith('<Channel'), text)

    def test_rpc_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError, self.obj._rpc,
                          spec.Basic.Cancel('tag_abc'))

    def test_rpc_while_blocking_appends_blocked_collection(self):
        self.obj._set_state(self.obj.OPEN)
        self.obj._blocking = spec.Confirm.Select()
        acceptable_replies = [(spec.Basic.CancelOk, {
            'consumer_tag': 'tag_abc'
        })]
        expectation = [
            spec.Basic.Cancel('tag_abc'), lambda *args: None, acceptable_replies
        ]
        self.obj._rpc(*expectation)
        self.assertIn([*expectation, None], self.obj._blocked)

    def test_rpc_throws_value_error_with_unacceptable_replies(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError, self.obj._rpc,
                          spec.Basic.Cancel('tag_abc'), logging.debug, 'Foo')

    def test_rpc_throws_type_error_with_invalid_callback(self):
        self.obj._set_state(self.obj.OPEN)
        self.assertRaises(TypeError, self.obj._rpc, spec.Channel.Open(1),
                          ['foo'], [spec.Channel.OpenOk])

    def test_rpc_enters_blocking_and_adds_on_synchronous_complete(self):
        self.obj._set_state(self.obj.OPEN)
        method_frame = spec.Channel.Open()
        self.obj._rpc(method_frame, None, [spec.Channel.OpenOk])
        self.assertEqual(self.obj._blocking, method_frame.NAME)
        self.callbacks.add.assert_called_with(self.obj.channel_number,
                                              spec.Channel.OpenOk,
                                              self.obj._on_synchronous_complete,
                                              arguments=None)

    def test_rpc_not_blocking_and_no_on_synchronous_complete_when_no_replies(
            self):
        self.obj._set_state(self.obj.OPEN)
        method_frame = spec.Channel.Open()
        self.obj._rpc(method_frame, None, acceptable_replies=[])
        self.assertIsNone(self.obj._blocking)
        with self.assertRaises(AssertionError):
            self.callbacks.add.assert_called_with(
                mock.ANY,
                mock.ANY,
                self.obj._on_synchronous_complete,
                arguments=mock.ANY)

    def test_rpc_adds_callback(self):
        self.obj._set_state(self.obj.OPEN)
        method_frame = spec.Channel.Open()
        mock_callback = mock.Mock()
        self.obj._rpc(method_frame, mock_callback, [spec.Channel.OpenOk])
        self.callbacks.add.assert_called_with(self.obj.channel_number,
                                              spec.Channel.OpenOk,
                                              mock_callback,
                                              arguments=None)

    def test_send_method(self):
        expectation = [2, 3]
        self.obj._send_method(*expectation)
        cast(mock.Mock,
             self.obj.connection)._send_method.assert_called_once_with(
                 self.obj.channel_number, *expectation)

    def test_set_state(self):
        self.obj._state = channel.Channel.CLOSED
        self.obj._set_state(channel.Channel.OPENING)
        self.assertEqual(self.obj._state, channel.Channel.OPENING)

    def test_raise_if_not_open_raises_channel_wrong_state(self):
        self.assertRaises(exceptions.ChannelWrongStateError,
                          self.obj._raise_if_not_open)

    def test_no_side_effects_from_send_method_error(self):
        self.obj._set_state(self.obj.OPEN)

        self.assertIsNone(self.obj._blocking)

        with contextlib.ExitStack() as stack:
            cb_add_mock = stack.enter_context(
                mock.patch.object(self.obj.callbacks, 'add'))
            send_method_mock = stack.enter_context(
                mock.patch.object(self.obj,
                                  '_send_method',
                                  side_effect=TypeError))
            stack.enter_context(self.assertRaises(TypeError))
            self.obj.queue_delete('', callback=lambda _frame: None)

        self.assertEqual(send_method_mock.call_count, 1)
        self.assertIsNone(self.obj._blocking)
        self.assertEqual(cb_add_mock.call_count, 0)
