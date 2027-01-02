"""Tests for pika.connection.Connection."""

import copy
import enum
import platform
import random
import ssl
import struct
import threading
import unittest
from contextlib import ExitStack
from unittest import mock

import pika
from pika import channel, connection, credentials, exceptions, frame, spec
from pika._utils import override
from pika.adapters.utils import io_services_utils


def dummy_callback():
    """Callback method to use in tests."""


class ConstructibleConnection(connection.Connection):
    """Adds dummy overrides for `Connection`'s abstract methods so that we can instantiate and test
    it.
    """

    @override
    def _adapter_connect_stream(self):
        raise NotImplementedError

    @override
    def _adapter_disconnect_stream(self):
        raise NotImplementedError

    @override
    def _adapter_call_later(self, delay, callback):
        raise NotImplementedError

    @override
    def _adapter_remove_timeout(self, timeout_id):
        raise NotImplementedError

    @override
    def _adapter_add_callback_threadsafe(self, callback):
        raise NotImplementedError

    @override
    def _adapter_emit_data(self, data):
        raise NotImplementedError


class ConnectionTests(unittest.TestCase):

    def setUp(self):

        class ChannelTemplate(channel.Channel):
            channel_number = None

        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            self.connection = ConstructibleConnection()
            self.connection._set_connection_state(
                connection.Connection.CONNECTION_OPEN)
            self.connection._opened = True

        self.channel = mock.Mock(spec=ChannelTemplate)
        self.channel.channel_number = 1
        self.channel.is_open = True
        self.channel.is_closing = False
        self.channel.is_closed = False
        self.connection._channels[self.channel.channel_number] = self.channel

    def tearDown(self):
        del self.connection
        del self.channel

    def test_constructor_does_not_mutate_caller_ssl_options(self):
        """Constructing a Connection must not mutate the caller's parameters."""
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ssl_options = connection.SSLOptions(context)
        params = connection.ConnectionParameters(ssl_options=ssl_options)

        original_deepcopy = copy.deepcopy
        entered = threading.Event()
        release = threading.Event()
        observed_cleared = []
        watched = []

        def pausing_deepcopy(obj, memo=None):
            if isinstance(obj, connection.ConnectionParameters):
                entered.set()
                # Hold open the window where the caller's object used to
                # have ssl_options cleared so the watcher can observe it
                release.wait(5)
            return original_deepcopy(obj, memo)

        def watcher():
            watched.append(entered.wait(5))
            if params.ssl_options is None:
                observed_cleared.append(True)
            release.set()

        with mock.patch.object(connection.copy, 'deepcopy', pausing_deepcopy):
            thread = threading.Thread(target=watcher)
            thread.start()
            with mock.patch.object(ConstructibleConnection,
                                   '_adapter_connect_stream'):
                conn = ConstructibleConnection(params)
            thread.join(10)

        self.assertEqual(watched, [True],
                         'watcher never saw construction reach deepcopy')
        self.assertFalse(
            observed_cleared, "caller's parameters.ssl_options was observed "
            'cleared during construction')
        self.assertIs(params.ssl_options, ssl_options)
        self.assertIs(conn.params.ssl_options, ssl_options)
        self.assertIsNot(conn.params, params)
        self.assertEqual(conn.params.host, params.host)

    def test_constructor_copies_parameters_without_writing_to_them(self):
        caller = []

        class RecordingParameters(connection.ConnectionParameters):

            def __setattr__(self, name, value):
                if caller and self is caller[0]:
                    writes.append(name)
                super().__setattr__(name, value)

        writes = []
        ssl_options = connection.SSLOptions(
            ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
        params = RecordingParameters(host='broker.example',
                                     credentials=credentials.PlainCredentials(
                                         'u', 'p'),
                                     ssl_options=ssl_options)
        caller.append(params)
        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            conn = ConstructibleConnection(params)
        self.assertEqual(writes, [])
        self.assertIs(params.ssl_options, ssl_options)
        self.assertIsNot(conn.params, params)
        self.assertIsNot(conn.params.credentials, params.credentials)
        self.assertEqual(conn.params.host, 'broker.example')
        self.assertIs(conn.params.ssl_options, ssl_options)

    def test_constructor_keeps_ssl_options_a_custom_copy_drops(self):

        class DroppingParameters(connection.ConnectionParameters):

            def __deepcopy__(self, memo):
                return connection.ConnectionParameters(host=self.host)

        ssl_options = connection.SSLOptions(
            ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            conn = ConstructibleConnection(
                DroppingParameters(ssl_options=ssl_options))
        self.assertIs(conn.params.ssl_options, ssl_options)

    @mock.patch('pika.connection.Connection._on_close_ready')
    def test_close_calls_on_close_ready_when_no_channels(
            self, on_close_ready_mock):
        self.connection._channels = {}
        self.connection.close()
        self.assertTrue(on_close_ready_mock.called,
                        'on_close_ready_mock should have been called')

    @mock.patch('pika.connection.Connection._on_close_ready')
    def test_close_closes_open_channels(self, on_close_ready):
        self.connection.close()
        self.channel.close.assert_called_once_with(200, 'Normal shutdown')
        self.assertFalse(on_close_ready.called)

    @mock.patch('pika.connection.Connection._on_close_ready')
    def test_close_closes_opening_channels(self, on_close_ready):
        self.channel.is_open = False
        self.channel.is_closing = False
        self.channel.is_closed = False
        self.connection.close()
        self.channel.close.assert_called_once_with(200, 'Normal shutdown')
        self.assertFalse(on_close_ready.called)

    @mock.patch('pika.connection.Connection._on_close_ready')
    def test_close_does_not_close_closing_channels(self, on_close_ready):
        self.channel.is_open = False
        self.channel.is_closing = True
        self.channel.is_closed = False
        self.connection.close()
        self.assertFalse(self.channel.close.called)
        self.assertFalse(on_close_ready.called)

    @mock.patch('pika.connection.Connection._close_channels')
    def test_close_raises_wrong_state_when_already_closed_or_closing(
            self, close_channels):
        for closed_state in (self.connection.CONNECTION_CLOSED,
                             self.connection.CONNECTION_CLOSING):
            self.connection.connection_state = closed_state
            with self.assertRaises(exceptions.ConnectionWrongStateError):
                self.connection.close()
            self.assertEqual(self.channel.close.call_count, 0)
            self.assertEqual(self.connection.connection_state, closed_state)

    @mock.patch('pika.connection.Connection._rpc')
    def test_update_secret_raises_wrong_state_when_not_open(self, rpc):
        connection_states = (self.connection.CONNECTION_CLOSED,
                             self.connection.CONNECTION_CLOSING,
                             self.connection.CONNECTION_INIT,
                             self.connection.CONNECTION_START,
                             self.connection.CONNECTION_PROTOCOL,
                             self.connection.CONNECTION_TUNE)
        for connection_state in connection_states:
            self.connection.connection_state = connection_state
            with self.assertRaises(exceptions.ConnectionWrongStateError):
                self.connection.update_secret(mock.Mock(), mock.Mock())

    @mock.patch('pika.connection.Connection._send_method')
    def test_update_secret_sends_method(self, send_method):
        """Make sure it sends the update secret method."""
        new_secret = mock.Mock()
        reason = mock.Mock()
        self.connection.connection_state = self.connection.CONNECTION_OPEN
        self.connection.update_secret(new_secret, reason, dummy_callback)
        send_method.assert_called_with(
            0, spec.Connection.UpdateSecret(new_secret, reason))

    def _receive_update_secret_ok(self):
        """Process one Connection.UpdateSecretOk and return its frame."""
        method_frame = frame.Method(0, spec.Connection.UpdateSecretOk())
        self.connection._process_frame(method_frame)
        return method_frame

    @mock.patch('pika.connection.Connection._send_method')
    def test_update_secret_ok_goes_to_the_oldest_unanswered_call(
            self, _send_method):
        self.connection.connection_state = self.connection.CONNECTION_OPEN
        first, second = mock.Mock(), mock.Mock()
        self.connection.update_secret('first', 'reason', first)
        self.connection.update_secret('second', 'reason', second)

        first_ok = self._receive_update_secret_ok()
        first.assert_called_once_with(first_ok)
        second.assert_not_called()
        second_ok = self._receive_update_secret_ok()
        first.assert_called_once_with(first_ok)
        second.assert_called_once_with(second_ok)

    @mock.patch('pika.connection.Connection._send_method')
    def test_update_secret_without_callback_consumes_its_own_reply(
            self, _send_method):
        self.connection.connection_state = self.connection.CONNECTION_OPEN
        callback = mock.Mock()
        self.connection.update_secret('first', 'reason')
        self.connection.update_secret('second', 'reason', callback)

        self._receive_update_secret_ok()
        callback.assert_not_called()
        second_ok = self._receive_update_secret_ok()
        callback.assert_called_once_with(second_ok)

    def test_update_secret_that_fails_to_send_leaves_no_callback(self):
        self.connection.connection_state = self.connection.CONNECTION_OPEN
        unsent, sent = mock.Mock(), mock.Mock()
        with self.assertRaises(AssertionError):
            self.connection.update_secret(1, 'reason', unsent)

        with mock.patch.object(self.connection, '_send_method'):
            self.connection.update_secret('secret', 'reason', sent)
        ok = self._receive_update_secret_ok()
        unsent.assert_not_called()
        sent.assert_called_once_with(ok)

    def test_update_secret_pending_at_connection_loss_is_dropped(self):
        self.connection.connection_state = self.connection.CONNECTION_OPEN
        callback = mock.Mock()
        with mock.patch.object(self.connection, '_send_method'):
            self.connection.update_secret('secret', 'reason', callback)

        self.connection._on_stream_terminated(
            exceptions.StreamLostError('lost'))
        self._receive_update_secret_ok()
        callback.assert_not_called()

    @mock.patch('logging.Logger.critical')
    def test_deliver_frame_to_channel_with_frame_for_unknown_channel(
            self, critical_mock):
        unknown_channel_num = 99
        self.assertNotIn(unknown_channel_num, self.connection._channels)

        unexpected_frame = frame.Method(unknown_channel_num, mock.Mock())
        self.connection._deliver_frame_to_channel(unexpected_frame)

        critical_mock.assert_called_once_with(
            'Received %s frame for unregistered channel %i on %s',
            unexpected_frame.NAME, unknown_channel_num, self.connection)

    @mock.patch('pika.connection.Connection._on_close_ready')
    def test_on_channel_cleanup_with_closing_channels(self, on_close_ready):
        r"""If connection is closing but closing channels remain, do not call \ _on_close_ready."""
        self.channel.is_open = False
        self.channel.is_closing = True
        self.channel.is_closed = False

        self.connection.close()
        self.assertFalse(on_close_ready.called,
                         '_on_close_ready should not have been called')

    @mock.patch('pika.connection.Connection._on_close_ready')
    def test_on_channel_cleanup_closing_state_last_channel_calls_on_close_ready(
            self, on_close_ready_mock):
        self.connection.connection_state = self.connection.CONNECTION_CLOSING

        self.connection._on_channel_cleanup(self.channel)

        self.assertTrue(on_close_ready_mock.called,
                        '_on_close_ready should have been called')

    @mock.patch('pika.connection.Connection._on_close_ready')
    def test_on_channel_cleanup_closing_state_more_channels_no_on_close_ready(
            self, on_close_ready_mock):
        self.connection.connection_state = self.connection.CONNECTION_CLOSING
        channel_mock = mock.Mock(channel_number=99, is_closing=True)
        self.connection._channels[99] = channel_mock

        self.connection._on_channel_cleanup(self.channel)

        self.assertFalse(on_close_ready_mock.called,
                         '_on_close_ready should not have been called')

    @mock.patch('pika.connection.Connection._on_close_ready')
    def test_on_channel_cleanup_non_closing_state(self, on_close_ready):
        """If connection isn't closing _on_close_ready should not be called."""
        self.connection._on_channel_cleanup(mock.Mock())
        self.assertFalse(on_close_ready.called,
                         '_on_close_ready should not have been called')

    def test_on_stream_terminated_cleans_up(self):
        """_on_stream_terminated cleans up heartbeat, adapter, and channels."""
        heartbeat = mock.Mock()
        self.connection._heartbeat_checker = heartbeat
        self.connection._adapter_disconnect_stream = mock.Mock()

        original_exc = Exception('something terrible')
        self.connection._on_stream_terminated(original_exc)

        heartbeat.stop.assert_called_once_with()

        self.channel._on_close_meta.assert_called_once_with(original_exc)

        self.assertTrue(self.connection.is_closed)

    def test_on_stream_terminated_does_not_duplicate_blocked_callbacks(self):
        """
        A terminate re-init cycle must not accumulate the internal Connection.Blocked/Unblocked
        callbacks (issue #1052).

        _on_stream_terminated removes them and _init_connection_state re-adds them; a broken
        _remove_callbacks leaves the originals in place so the re-add doubles the count.
        """
        params = connection.ConnectionParameters(blocked_connection_timeout=60)
        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            conn = ConstructibleConnection(params)
        conn._set_connection_state(connection.Connection.CONNECTION_OPEN)
        conn._opened = True
        conn._adapter_disconnect_stream = mock.Mock()

        before_blocked = conn.callbacks.pending(0, spec.Connection.Blocked)
        before_unblocked = conn.callbacks.pending(0, spec.Connection.Unblocked)
        self.assertEqual(before_blocked, 1)
        self.assertEqual(before_unblocked, 1)

        conn._on_stream_terminated(Exception('boom'))

        self.assertEqual(conn.callbacks.pending(0, spec.Connection.Blocked),
                         before_blocked)
        self.assertEqual(conn.callbacks.pending(0, spec.Connection.Unblocked),
                         before_unblocked)

    def test_on_stream_terminated_does_not_inflate_one_shot_callbacks(self):
        """
        A terminate re-init cycle must not inflate the one-shot call counter of the internal
        Connection.Close/Connection.Start handlers (issue #1052).

        Unlike the blocked/unblocked handlers, these are bound methods added with one_shot=True, so
        a re-add compares equal and add() bumps the existing entry's counter instead of appending.
        pending() therefore stays at 1 while the handler silently gains an extra life, surviving its
        first invocation.
        """
        self.connection._adapter_disconnect_stream = mock.Mock()
        callbacks = self.connection.callbacks

        def call_counts(method_cls):
            return [
                entry[callbacks.CALLS]
                for entry in callbacks._stack['0'][method_cls.NAME]
            ]

        self.assertEqual(call_counts(spec.Connection.Close), [1])
        self.assertEqual(call_counts(spec.Connection.Start), [1])

        self.connection._on_stream_terminated(Exception('boom'))

        self.assertEqual(call_counts(spec.Connection.Close), [1])
        self.assertEqual(call_counts(spec.Connection.Start), [1])

    def test_on_stream_terminated_invokes_connection_closed_callback(self):
        """_on_stream_terminated invokes `Connection.ON_CONNECTION_CLOSED` callbacks."""
        process_mock = mock.Mock(wraps=self.connection.callbacks.process)
        self.connection.callbacks.process = process_mock

        self.connection._adapter_disconnect_stream = mock.Mock()

        self.connection._on_stream_terminated(Exception(1, 'error text'))

        process_mock.assert_called_once_with(
            0, self.connection.ON_CONNECTION_CLOSED, self.connection,
            self.connection, mock.ANY)

        with self.assertRaises(AssertionError):
            process_mock.assert_any_call(0, self.connection.ON_CONNECTION_ERROR,
                                         self.connection, self.connection,
                                         mock.ANY)

    def test_on_stream_terminated_invokes_protocol_on_connection_error_and_closed(
            self):
        r"""_on_stream_terminated invokes `ON_CONNECTION_ERROR` with \ `IncompatibleProtocolError`
        and `ON_CONNECTION_CLOSED` callbacks.
        """
        with mock.patch.object(self.connection.callbacks,
                               'process') as process_mock:

            self.connection._adapter_disconnect_stream = mock.Mock()

            self.connection._set_connection_state(
                self.connection.CONNECTION_PROTOCOL)
            self.connection._opened = False

            original_exc = exceptions.StreamLostError(1, 'error text')
            self.connection._on_stream_terminated(original_exc)

            self.assertEqual(process_mock.call_count, 1)

            process_mock.assert_any_call(0, self.connection.ON_CONNECTION_ERROR,
                                         self.connection, self.connection,
                                         mock.ANY)

            conn_exc = process_mock.call_args_list[0][0][4]
            self.assertIs(type(conn_exc), exceptions.IncompatibleProtocolError)
            self.assertSequenceEqual(conn_exc.args, [repr(original_exc)])

    def test_on_stream_terminated_invokes_auth_on_connection_error_and_closed(
            self):
        r"""_on_stream_terminated invokes `ON_CONNECTION_ERROR` with \ `ProbableAuthenticationError`
        and `ON_CONNECTION_CLOSED` callbacks.
        """
        with mock.patch.object(self.connection.callbacks,
                               'process') as process_mock:

            self.connection._adapter_disconnect_stream = mock.Mock()

            self.connection._set_connection_state(
                self.connection.CONNECTION_START)
            self.connection._opened = False

            original_exc = exceptions.StreamLostError(1, 'error text')
            self.connection._on_stream_terminated(original_exc)

            self.assertEqual(process_mock.call_count, 1)

            process_mock.assert_any_call(0, self.connection.ON_CONNECTION_ERROR,
                                         self.connection, self.connection,
                                         mock.ANY)

            conn_exc = process_mock.call_args_list[0][0][4]
            self.assertIs(type(conn_exc),
                          exceptions.ProbableAuthenticationError)
            self.assertSequenceEqual(conn_exc.args, [repr(original_exc)])

    def test_on_stream_terminated_invokes_access_denied_on_connection_error_and_closed(
            self):
        r"""_on_stream_terminated invokes `ON_CONNECTION_ERROR` with \ `ProbableAccessDeniedError`
        and `ON_CONNECTION_CLOSED` callbacks.
        """
        with mock.patch.object(self.connection.callbacks,
                               'process') as process_mock:

            self.connection._adapter_disconnect_stream = mock.Mock()

            self.connection._set_connection_state(
                self.connection.CONNECTION_TUNE)
            self.connection._opened = False

            original_exc = exceptions.StreamLostError(1, 'error text')
            self.connection._on_stream_terminated(original_exc)

            self.assertEqual(process_mock.call_count, 1)

            process_mock.assert_any_call(0, self.connection.ON_CONNECTION_ERROR,
                                         self.connection, self.connection,
                                         mock.ANY)

            conn_exc = process_mock.call_args_list[0][0][4]
            self.assertIs(type(conn_exc), exceptions.ProbableAccessDeniedError)
            self.assertSequenceEqual(conn_exc.args, [repr(original_exc)])

    def test_on_stream_terminated_pre_open_error_chains_original(self):
        """A pre-open heuristic error keeps the original error as its `__cause__` (pika/pika#1390),
        so the chained traceback is not lost when `StreamLostError` is replaced.
        """
        with mock.patch.object(self.connection.callbacks,
                               'process') as process_mock:
            self.connection._adapter_disconnect_stream = mock.Mock()

            self.connection._set_connection_state(
                self.connection.CONNECTION_START)
            self.connection._opened = False

            original_exc = exceptions.StreamLostError(1, 'error text')
            self.connection._on_stream_terminated(original_exc)

            conn_exc = process_mock.call_args_list[0][0][4]
            self.assertIs(type(conn_exc),
                          exceptions.ProbableAuthenticationError)
            self.assertIs(conn_exc.__cause__, original_exc)

    def test_on_stream_terminated_keeps_decode_failure_out_of_deduction(self):
        """Pre-open frame decode failures keep `StreamLostError` instead of an inferred handshake
        error (pika/pika#1886).
        """
        cases = (
            (self.connection.CONNECTION_PROTOCOL,
             exceptions.InvalidFrameError('malformed frame'),
             'Probably incompatible Protocol Versions'),
            (self.connection.CONNECTION_PROTOCOL,
             exceptions.InvalidFieldTypeException(b'Z'),
             'Probably incompatible Protocol Versions'),
            (self.connection.CONNECTION_START,
             exceptions.InvalidFrameError('malformed tune'),
             'probable authentication error'),
        )
        self.connection._adapter_disconnect_stream = mock.Mock()
        for state, cause, forbidden_log in cases:
            with self.subTest(state=state, cause=type(cause).__name__):
                self.connection._set_connection_state(state)
                self.connection._opened = False

                stream_err = exceptions.StreamLostError(
                    f'Stream connection lost: {cause!r}',
                    host=self.connection.params.host,
                    port=self.connection.params.port)
                stream_err.__cause__ = cause

                with ExitStack() as stack:
                    logs = stack.enter_context(
                        self.assertLogs(connection.LOGGER, level='INFO'))
                    process_mock = stack.enter_context(
                        mock.patch.object(self.connection.callbacks, 'process'))
                    self.connection._on_stream_terminated(stream_err)

                conn_exc = process_mock.call_args_list[0][0][4]
                self.assertIs(conn_exc, stream_err)
                self.assertIs(conn_exc.__cause__, cause)
                self.assertFalse(
                    any(forbidden_log in msg for msg in logs.output),
                    logs.output)

    @mock.patch('pika.connection.Connection._adapter_connect_stream')
    def test_new_conn_should_use_first_channel(self, connect):
        """_next_channel_number in new conn should always be 1."""
        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            conn = ConstructibleConnection()

        self.assertEqual(1, conn._next_channel_number())

    def test_next_channel_number_returns_lowest_unused(self):
        """_next_channel_number must return lowest available channel number."""
        for channel_num in range(1, 50):
            self.connection._channels[channel_num] = mock.Mock(is_closed=False)
        expectation = random.randint(5, 49)
        del self.connection._channels[expectation]
        self.assertEqual(self.connection._next_channel_number(), expectation)

    def test_add_callbacks(self):
        """Make sure the callback adding works."""
        self.connection.callbacks = mock.Mock(spec=self.connection.callbacks)
        for test_method, expected_key in (
            (self.connection.add_on_open_callback,
             self.connection.ON_CONNECTION_OPEN_OK),
            (self.connection.add_on_close_callback,
             self.connection.ON_CONNECTION_CLOSED)):
            self.connection.callbacks.reset_mock()
            test_method(dummy_callback)
            self.connection.callbacks.add.assert_called_once_with(
                0, expected_key, dummy_callback, False)

    def test_add_on_close_callback(self):
        """Make sure the add on close callback is added."""
        self.connection.callbacks = mock.Mock(spec=self.connection.callbacks)
        self.connection.add_on_open_callback(dummy_callback)
        self.connection.callbacks.add.assert_called_once_with(
            0, self.connection.ON_CONNECTION_OPEN_OK, dummy_callback, False)

    def test_add_on_open_error_callback(self):
        """Make sure the add on open error callback is added."""
        self.connection.callbacks = mock.Mock(spec=self.connection.callbacks)
        # Test with remove default first (also checks default is True)
        self.connection.add_on_open_error_callback(dummy_callback)
        self.connection.callbacks.remove.assert_called_once_with(
            0, self.connection.ON_CONNECTION_ERROR,
            self.connection._default_on_connection_error)
        self.connection.callbacks.add.assert_called_once_with(
            0, self.connection.ON_CONNECTION_ERROR, dummy_callback, False)

    def test_an_overly_nested_start_raises_and_is_reported_as_stream_lost(self):
        # Built by hand because encode_table refuses this depth; the innermost
        # table is empty, so the decoder must refuse a container with no members.
        inner = b'F\x00\x00\x00\x00'
        for _ in range(32):
            body = b'\x01k' + inner
            inner = b'F' + struct.pack('>I', len(body)) + body
        body = b'\x01k' + inner
        server_properties = struct.pack('>I', len(body)) + body
        payload = (struct.pack('>IBB', spec.Connection.Start.INDEX, 0, 9) +
                   server_properties + struct.pack('>I', 5) + b'PLAIN' +
                   struct.pack('>I', 5) + b'en_US')
        raw_frame = (struct.pack('>BHI', spec.FRAME_METHOD, 0, len(payload)) +
                     payload + b'\xce')
        with self.assertRaisesRegex(exceptions.InvalidFrameError,
                                    'more than 32 deep') as raised:
            self.connection._on_data_available(raw_frame)

        with mock.patch.object(self.connection.callbacks,
                               'process') as process_mock:
            self.connection._adapter_disconnect_stream = mock.Mock()
            self.connection._set_connection_state(
                self.connection.CONNECTION_PROTOCOL)
            self.connection._opened = False

            # Wrapped as the adapter does, in BaseConnection._proto_connection_lost.
            stream_err = exceptions.StreamLostError(
                f'Stream connection lost: {raised.exception!r}',
                host=self.connection.params.host,
                port=self.connection.params.port)
            stream_err.__cause__ = raised.exception
            self.connection._on_stream_terminated(stream_err)

        conn_exc = process_mock.call_args_list[0][0][4]
        self.assertIs(type(conn_exc), exceptions.StreamLostError)
        self.assertIs(conn_exc.__cause__, raised.exception)

    def _stream_lost_before_open(self, state, cause):
        """Return the open error reported for a stream lost in *state* with *cause*."""
        with mock.patch.object(self.connection.callbacks,
                               'process') as process_mock:
            self.connection._adapter_disconnect_stream = mock.Mock()
            self.connection._set_connection_state(state)
            self.connection._opened = False
            stream_err = exceptions.StreamLostError(
                f'Stream connection lost: {cause!r}')
            stream_err.__cause__ = cause
            self.connection._on_stream_terminated(stream_err)
        return process_mock.call_args_list[0][0][4]

    def test_a_frame_pika_could_not_handle_is_not_reported_as_a_guess(self):
        for state in (self.connection.CONNECTION_PROTOCOL,
                      self.connection.CONNECTION_START,
                      self.connection.CONNECTION_TUNE):
            for cause in (struct.error('unpack requires a buffer'),
                          KeyError(0x000A00FF),
                          IndexError('index out of range'),
                          TypeError('heartbeat callback must not return None'),
                          ValueError('heartbeat must not be negative'),
                          exceptions.ShortStringTooLong(b'v' * 256)):
                with self.subTest(state=state, cause=type(cause).__name__):
                    conn_exc = self._stream_lost_before_open(state, cause)
                    self.assertIs(type(conn_exc), exceptions.StreamLostError)
                    self.assertIs(conn_exc.__cause__, cause)

    def test_a_socket_error_before_open_is_still_reported_as_a_guess(self):
        for state, expected in (
            (self.connection.CONNECTION_PROTOCOL,
             exceptions.IncompatibleProtocolError),
            (self.connection.CONNECTION_START,
             exceptions.ProbableAuthenticationError),
            (self.connection.CONNECTION_TUNE,
             exceptions.ProbableAccessDeniedError),
        ):
            for cause in (ConnectionResetError(104, 'Connection reset by peer'),
                          io_services_utils._AsyncTransportBase.RxEndOfFile(),
                          ssl.SSLEOFError(8, 'EOF occurred in violation'),
                          ssl.SSLError(1, 'unexpected eof while reading')):
                with self.subTest(state=state, cause=type(cause).__name__):
                    conn_exc = self._stream_lost_before_open(state, cause)
                    self.assertIs(type(conn_exc), expected)

    def test_a_broker_close_before_open_is_still_reported_as_a_guess(self):
        for state, reply_code, expected in (
            (self.connection.CONNECTION_START, 403,
             exceptions.ProbableAuthenticationError),
            (self.connection.CONNECTION_TUNE, 530,
             exceptions.ProbableAccessDeniedError),
        ):
            with self.subTest(state=state), mock.patch.object(
                    self.connection.callbacks, 'process') as process_mock:
                self.connection._adapter_disconnect_stream = mock.Mock()
                self.connection._set_connection_state(state)
                self.connection._opened = False
                self.connection._on_stream_terminated(
                    exceptions.ConnectionClosedByBroker(reply_code, 'refused'))
                self.assertIs(type(process_mock.call_args_list[0][0][4]),
                              expected)

    def test_channel(self):
        """Test the channel method."""
        self.connection._next_channel_number = mock.Mock(return_value=42)
        test_channel = mock.Mock(spec=channel.Channel)
        self.connection._create_channel = mock.Mock(return_value=test_channel)
        self.connection._add_channel_callbacks = mock.Mock()
        ret_channel = self.connection.channel(on_open_callback=dummy_callback)
        self.assertEqual(test_channel, ret_channel)
        self.connection._create_channel.assert_called_once_with(
            42, dummy_callback)
        self.connection._add_channel_callbacks.assert_called_once_with(42)
        test_channel.open.assert_called_once_with()

    def test_channel_with_number_of_unfinished_channel_raises(self):
        self.connection._create_channel = mock.Mock()
        for state in (channel.Channel.OPENING, channel.Channel.OPEN,
                      channel.Channel.CLOSING):
            with self.subTest(state=state):
                existing = channel.Channel(self.connection, 5, None)
                existing._set_state(state)
                self.connection._channels[5] = existing
                with self.assertRaisesRegex(ValueError, 'already in use'):
                    self.connection.channel(5)
                self.assertIs(self.connection._channels[5], existing)
        self.connection._create_channel.assert_not_called()

    def test_channel_bound_is_max_channels_not_negotiated_channel_max(self):
        self.connection.params.channel_max = 100
        self.connection._create_channel = mock.Mock()
        self.connection._add_channel_callbacks = mock.Mock()
        self.connection.channel(101)
        self.connection._create_channel.assert_called_once_with(101, None)

    def test_channel_raises_no_free_channels_at_negotiated_channel_max(self):
        # setUp registers channel 1, so a limit of 1 leaves no room for a new channel.
        self.connection.params.channel_max = 1
        self.connection._create_channel = mock.Mock()
        for number in (None, 0, 2):
            with self.subTest(number=number), self.assertRaises(
                    exceptions.NoFreeChannels):
                self.connection.channel(number)
        self.connection._create_channel.assert_not_called()
        self.assertEqual(list(self.connection._channels), [1])

    def test_channel_reports_an_invalid_number_before_the_limit(self):
        self.connection.params.channel_max = 1
        self.connection._create_channel = mock.Mock()
        for number, message in ((-1, 'must be between'),
                                (channel.MAX_CHANNELS + 1,
                                 'must be between'), (1, 'already in use')):
            with self.subTest(number=number), self.assertRaisesRegex(
                    ValueError, message):
                self.connection.channel(number)
        self.connection._create_channel.assert_not_called()

    def test_next_channel_number_stays_within_channel_max(self):
        self.connection.params.channel_max = 3
        open_channel = mock.Mock(is_closed=False)
        closed_channel = mock.Mock(is_closed=True)
        self.connection._channels = {
            1: open_channel,
            3: closed_channel,
            100: closed_channel
        }
        self.assertEqual(self.connection._next_channel_number(), 2)
        self.connection._channels[2] = closed_channel
        with self.assertRaises(exceptions.NoFreeChannels):
            self.connection._next_channel_number()

    def test_channel_reuses_closed_number_at_negotiated_channel_max(self):
        self.connection.params.channel_max = 1
        self.channel.is_open = False
        self.channel.is_closed = True
        self.connection._create_channel = mock.Mock()
        self.connection._add_channel_callbacks = mock.Mock()
        self.connection.channel(1)
        self.connection._create_channel.assert_called_once_with(1, None)

    def test_channel_with_number_out_of_range_raises_without_creating(self):
        self.connection._create_channel = mock.Mock()
        for number in (-1, channel.MAX_CHANNELS + 1):
            with self.subTest(number=number), self.assertRaisesRegex(
                    ValueError, 'must be between'):
                self.connection.channel(number)
        self.connection._create_channel.assert_not_called()

    def test_channel_with_non_int_number_raises_invalid_channel_number(self):
        # setUp registers channel 1, so 1.0 and True must fail the type check
        # rather than the in-use check.
        self.connection._create_channel = mock.Mock()
        for number in ('5', '', 0.0, 1.0, -1.0, channel.MAX_CHANNELS + 1.0,
                       True, False):
            with self.subTest(number=number), self.assertRaises(
                    exceptions.InvalidChannelNumber) as raised:
                self.connection.channel(number)
            self.assertIs(raised.exception.args[0], number)
        self.connection._create_channel.assert_not_called()

    def test_channel_with_zero_allocates_next_number(self):
        self.connection._next_channel_number = mock.Mock(return_value=42)
        self.connection._create_channel = mock.Mock()
        self.connection.channel(0)
        self.connection._create_channel.assert_called_once_with(42, None)
        self.assertIn(42, self.connection._channels)

    def test_channel_with_explicit_number_uses_it(self):
        # setUp registers channel 1; free it so the lower bound is exercised.
        self.connection._channels.clear()
        self.connection._next_channel_number = mock.Mock()
        for number in (1, 2, channel.MAX_CHANNELS):
            with self.subTest(number=number):
                test_channel = mock.Mock(spec=channel.Channel)
                self.connection._create_channel = mock.Mock(
                    return_value=test_channel)
                self.connection._add_channel_callbacks = mock.Mock()
                self.assertIs(self.connection.channel(number), test_channel)
                self.connection._create_channel.assert_called_once_with(
                    number, None)
                self.connection._add_channel_callbacks.assert_called_once_with(
                    number)
                self.assertIs(self.connection._channels[number], test_channel)
                test_channel.open.assert_called_once_with()
        self.connection._next_channel_number.assert_not_called()

    def test_channel_with_int_subclass_number_uses_plain_int(self):

        class IntNumber(enum.IntEnum):
            FIVE = 5

        class MixinNumber(int, enum.Enum):
            SIX = 6

        class LyingInt(int):

            def __int__(self):
                return 7

            def __str__(self):
                return '7'

        self.connection._create_channel = mock.Mock()
        with self.assertRaisesRegex(ValueError, 'must be between'):
            self.connection.channel(LyingInt(70000))
        for number, expected in ((IntNumber.FIVE, 5), (MixinNumber.SIX, 6),
                                 (LyingInt(8), 8)):
            with self.subTest(number=number):
                self.connection.channel(number)
                registered = self.connection._create_channel.call_args[0][0]
                self.assertIs(type(registered), int)
                self.assertEqual(registered, expected)
                self.assertIn(expected, self.connection._channels)

    def test_channel_on_closed_connection_with_bad_number_raises_wrong_state(
            self):
        self.connection.connection_state = self.connection.CONNECTION_CLOSED
        for number in (self.channel.channel_number, channel.MAX_CHANNELS + 1,
                       '5'):
            with self.subTest(number=number), self.assertRaises(
                    exceptions.ConnectionWrongStateError):
                self.connection.channel(number)

    def test_channel_with_bad_number_and_callback_raises_type_error(self):
        for number in (self.channel.channel_number, channel.MAX_CHANNELS + 1,
                       '5'):
            with self.subTest(number=number), self.assertRaisesRegex(
                    TypeError, 'callable'):
                self.connection.channel(number, on_open_callback='x')

    def test_channel_on_closed_connection_raises_connection_closed(self):
        self.connection.connection_state = self.connection.CONNECTION_CLOSED
        with self.assertRaises(exceptions.ConnectionWrongStateError):
            self.connection.channel(on_open_callback=lambda *args: None)

    def test_channel_on_closing_connection_raises_connection_closed(self):
        self.connection.connection_state = self.connection.CONNECTION_CLOSING
        with self.assertRaises(exceptions.ConnectionWrongStateError):
            self.connection.channel(on_open_callback=lambda *args: None)

    def test_channel_on_init_connection_raises_connection_closed(self):
        self.connection.connection_state = self.connection.CONNECTION_INIT
        with self.assertRaises(exceptions.ConnectionWrongStateError):
            self.connection.channel(on_open_callback=lambda *args: None)

    def test_channel_on_start_connection_raises_connection_closed(self):
        self.connection.connection_state = self.connection.CONNECTION_START
        with self.assertRaises(exceptions.ConnectionWrongStateError):
            self.connection.channel(on_open_callback=lambda *args: None)

    def test_channel_on_protocol_connection_raises_connection_closed(self):
        self.connection.connection_state = self.connection.CONNECTION_PROTOCOL
        with self.assertRaises(exceptions.ConnectionWrongStateError):
            self.connection.channel(on_open_callback=lambda *args: None)

    def test_channel_on_tune_connection_raises_connection_closed(self):
        self.connection.connection_state = self.connection.CONNECTION_TUNE
        with self.assertRaises(exceptions.ConnectionWrongStateError):
            self.connection.channel(on_open_callback=lambda *args: None)

    def test_connect_no_adapter_connect_from_constructor_with_external_workflow(
            self):
        """Check that adapter connection is not happening in constructor with external connection
        workflow.
        """
        with mock.patch.object(
                ConstructibleConnection,
                '_adapter_connect_stream') as adapter_connect_stack_mock:
            conn = ConstructibleConnection(internal_connection_workflow=False)

        self.assertFalse(adapter_connect_stack_mock.called)

        self.assertEqual(conn.connection_state, conn.CONNECTION_INIT)

    def test_client_properties(self):
        """Make sure client properties has some important keys."""
        client_props = self.connection._client_properties
        self.assertTrue(isinstance(client_props, dict))
        for required_key in ('product', 'platform', 'capabilities',
                             'information', 'version'):
            self.assertTrue(required_key in client_props,
                            f'{required_key} missing')

    def test_client_properties_default(self):
        expectation = {
            'product': connection.PRODUCT,
            'platform': f'Python {platform.python_version()}',
            'capabilities': {
                'authentication_failure_close': True,
                'basic.nack': True,
                'connection.blocked': True,
                'consumer_cancel_notify': True,
                'exchange_exchange_bindings': True,
                'publisher_confirms': True
            },
            'information': 'See https://pika.github.io/pika/',
            'version': pika.__version__
        }
        self.assertDictEqual(self.connection._client_properties, expectation)

    def test_client_properties_override(self):
        expectation = {
            'capabilities': {
                'authentication_failure_close': True,
                'basic.nack': True,
                'connection.blocked': True,
                'consumer_cancel_notify': True,
                'exchange_exchange_bindings': True,
                'publisher_confirms': True
            }
        }
        override = {
            'product': 'My Product',
            'platform': 'Your platform',
            'version': '0.1',
            'information': 'this is my app'
        }
        expectation.update(override)

        params = connection.ConnectionParameters(client_properties=override)

        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            conn = ConstructibleConnection(params)

        self.assertDictEqual(conn._client_properties, expectation)

    def test_close_channels(self):
        """Test closing all channels."""
        self.connection.connection_state = self.connection.CONNECTION_OPEN
        self.connection.callbacks = mock.Mock(spec=self.connection.callbacks)

        opening_channel = mock.Mock(is_open=False,
                                    is_closed=False,
                                    is_closing=False)
        open_channel = mock.Mock(is_open=True,
                                 is_closed=False,
                                 is_closing=False)
        closing_channel = mock.Mock(is_open=False,
                                    is_closed=False,
                                    is_closing=True)
        self.connection._channels = {
            1: opening_channel,
            2: open_channel,
            3: closing_channel
        }

        self.connection._close_channels(400, 'reply text')

        opening_channel.close.assert_called_once_with(400, 'reply text')
        open_channel.close.assert_called_once_with(400, 'reply text')
        self.assertFalse(closing_channel.close.called)

        self.assertTrue(1 in self.connection._channels)
        self.assertTrue(2 in self.connection._channels)
        self.assertTrue(3 in self.connection._channels)

        self.assertFalse(self.connection.callbacks.cleanup.called)

        # Test on closed connection
        self.connection.connection_state = self.connection.CONNECTION_CLOSED
        with self.assertRaises(AssertionError):
            self.connection._close_channels(200, 'reply text')

    @mock.patch('pika.frame.ProtocolHeader')
    def test_on_stream_connected(self, frame_protocol_header):
        """Make sure the _on_stream_connected() sets the state and sends a frame."""
        self.connection.connection_state = self.connection.CONNECTION_INIT
        self.connection._send_frame = mock.Mock()
        frame_protocol_header.spec = frame.ProtocolHeader
        frame_protocol_header.return_value = 'frame object'
        self.connection._on_stream_connected()
        self.assertEqual(self.connection.CONNECTION_PROTOCOL,
                         self.connection.connection_state)
        self.connection._send_frame.assert_called_once_with('frame object')

    def test_on_connection_start(self):
        """Make sure starting a connection sets the correct class vars."""
        method_frame = mock.Mock()
        method_frame.method = mock.Mock()
        method_frame.method.mechanisms = str(credentials.PlainCredentials.TYPE)
        method_frame.method.version_major = 0
        method_frame.method.version_minor = 9
        method_frame.method.server_properties = {
            'capabilities': {
                'basic.nack': True,
                'consumer_cancel_notify': False,
                'exchange_exchange_bindings': False
            }
        }
        self.connection._adapter_emit_data = mock.Mock()
        self.connection._on_connection_start(method_frame)
        self.assertEqual(True, self.connection.basic_nack)
        self.assertEqual(False, self.connection.consumer_cancel_notify)
        self.assertEqual(False, self.connection.exchange_exchange_bindings)
        self.assertEqual(False, self.connection.publisher_confirms)
        # 'capabilities' stays in server_properties as sent by the broker;
        # server_capabilities is a convenience view of the same dict.
        assert self.connection.server_properties is not None
        self.assertIn('capabilities', self.connection.server_properties)
        self.assertIs(self.connection.server_capabilities,
                      self.connection.server_properties['capabilities'])

    def test_accept_consumer_cancel_ok_true_from_capabilities(self):
        capabilities = {'accept_consumer_cancel_ok': True}
        self.connection.server_capabilities = capabilities
        self.assertIs(self.connection.accept_consumer_cancel_ok, True)

    def test_accept_consumer_cancel_ok_false_from_capabilities(self):
        capabilities = {'accept_consumer_cancel_ok': False}
        self.connection.server_capabilities = capabilities
        self.assertIs(self.connection.accept_consumer_cancel_ok, False)

    def test_accept_consumer_cancel_ok_false_when_not_advertised(self):
        self.connection.server_capabilities = {'consumer_cancel_notify': True}
        self.assertIs(self.connection.accept_consumer_cancel_ok, False)

    def test_accept_consumer_cancel_ok_false_before_connection_start(self):
        self.connection.server_capabilities = None
        self.assertIs(self.connection.accept_consumer_cancel_ok, False)

    def _open_error_from_heartbeat_callable(self, heartbeat):
        self.connection.params.heartbeat = heartbeat
        self.connection._adapter_disconnect_stream = mock.Mock()
        self.connection._opened = False
        method_frame = mock.Mock()
        method_frame.method.channel_max = 40
        method_frame.method.frame_max = 10000
        method_frame.method.heartbeat = 10

        with mock.patch.object(self.connection.callbacks,
                               'process') as process_mock:
            self.connection._on_connection_tune(method_frame)
            self.connection._on_stream_terminated(None)

        self.connection._adapter_disconnect_stream.assert_called_once_with()
        return process_mock.call_args_list[0][0][4]

    def test_heartbeat_callable_oserror_is_reported_as_itself(self):
        error = PermissionError('heartbeat.conf')

        def heartbeat(_conn, _server_value):
            raise error

        conn_exc = self._open_error_from_heartbeat_callable(heartbeat)
        self.assertIs(conn_exc, error)

    def test_heartbeat_callable_returning_none_is_reported_as_type_error(self):
        conn_exc = self._open_error_from_heartbeat_callable(
            lambda _conn, _server_value: None)
        self.assertIs(type(conn_exc), TypeError)
        self.assertIn('must not return None', str(conn_exc))

    @mock.patch('pika.heartbeat.HeartbeatChecker')
    @mock.patch('pika.frame.Method')
    @mock.patch.object(ConstructibleConnection,
                       '_adapter_emit_data',
                       spec_set=connection.Connection._adapter_emit_data)
    def test_on_connection_tune(self, _adapter_emit_data, method,
                                heartbeat_checker):
        """Make sure _on_connection_tune tunes the connection params."""
        heartbeat_checker.return_value = 'heartbeat obj'
        marshal = mock.Mock(return_value='ab')
        method.return_value = mock.Mock(marshal=marshal)
        # may be good to test this here, but i don't want to test too much
        self.connection._rpc = mock.Mock()

        method_frame = mock.Mock()
        method_frame.method = mock.Mock()
        method_frame.method.channel_max = 40
        method_frame.method.frame_max = 10000
        method_frame.method.heartbeat = 10

        self.connection.params.channel_max = 20
        self.connection.params.frame_max = 20000
        self.connection.params.heartbeat = 20

        # Test
        self.connection._on_connection_tune(method_frame)

        # verify
        self.assertEqual(self.connection.CONNECTION_TUNE,
                         self.connection.connection_state)
        self.assertEqual(20, self.connection.params.channel_max)
        self.assertEqual(10000, self.connection.params.frame_max)
        self.assertTrue(self.connection._frame_max_tuned)
        self.assertEqual((10000 - 8, 64 * 1024 * 1024),
                         self.connection._inbound_frame_limits())
        self.assertEqual(20, self.connection.params.heartbeat)
        self.assertEqual(9992, self.connection._body_max_length)
        heartbeat_checker.assert_called_once_with(self.connection, 20)
        self.assertEqual(
            ['ab'], [call[0][0] for call in _adapter_emit_data.call_args_list])
        self.assertEqual('heartbeat obj', self.connection._heartbeat_checker)

        # Pika gives precedence to client heartbeat values if set
        # See pika/pika#965.

        # Both client and server values set. Pick client value
        method_frame.method.heartbeat = 60
        self.connection.params.heartbeat = 20
        # Test
        self.connection._on_connection_tune(method_frame)
        # verify
        self.assertEqual(20, self.connection.params.heartbeat)

        # Client value is None, use the server's
        method_frame.method.heartbeat = 500
        self.connection.params.heartbeat = None
        # Test
        self.connection._on_connection_tune(method_frame)
        # verify
        self.assertEqual(500, self.connection.params.heartbeat)

        # Client value is 0, use it
        method_frame.method.heartbeat = 60
        self.connection.params.heartbeat = 0
        # Test
        self.connection._on_connection_tune(method_frame)
        # verify
        self.assertEqual(0, self.connection.params.heartbeat)

        # Server value is 0, client value is None
        method_frame.method.heartbeat = 0
        self.connection.params.heartbeat = None
        # Test
        self.connection._on_connection_tune(method_frame)
        # verify
        self.assertEqual(0, self.connection.params.heartbeat)

        # Both client and server values are 0
        method_frame.method.heartbeat = 0
        self.connection.params.heartbeat = 0
        # Test
        self.connection._on_connection_tune(method_frame)
        # verify
        self.assertEqual(0, self.connection.params.heartbeat)

        # Server value is 0, use the client's
        method_frame.method.heartbeat = 0
        self.connection.params.heartbeat = 60
        # Test
        self.connection._on_connection_tune(method_frame)
        # verify
        self.assertEqual(60, self.connection.params.heartbeat)

        # Server value is 10, client passes a heartbeat function that
        # chooses max(servervalue,60). Pick 60
        def choose_max(conn, val):
            self.assertIs(conn, self.connection)
            self.assertEqual(val, 10)
            return max(val, 60)

        method_frame.method.heartbeat = 10
        self.connection.params.heartbeat = choose_max
        # Test
        self.connection._on_connection_tune(method_frame)
        # verify
        self.assertEqual(60, self.connection.params.heartbeat)

    def test_on_connection_close_from_broker_passes_correct_exception(self):
        """Make sure connection close from broker passes correct exception."""
        method_frame = mock.Mock()
        method_frame.method = mock.Mock(spec=spec.Connection.Close)
        method_frame.method.reply_code = 1
        method_frame.method.reply_text = 'hello'
        self.connection._terminate_stream = mock.Mock()
        self.connection._on_connection_close_from_broker(method_frame)

        # Check
        self.connection._terminate_stream.assert_called_once_with(mock.ANY)

        exc = self.connection._terminate_stream.call_args[0][0]
        self.assertIsInstance(exc, exceptions.ConnectionClosedByBroker)

        self.assertEqual(exc.reply_code, 1)
        self.assertEqual(exc.reply_text, 'hello')

    def test_on_connection_close_ok(self):
        """Make sure _on_connection_close_ok terminates connection."""
        method_frame = mock.Mock()
        method_frame.method = mock.Mock(spec=spec.Connection.CloseOk)
        self.connection._terminate_stream = mock.Mock()

        self.connection._on_connection_close_ok(method_frame)

        # Check
        self.connection._terminate_stream.assert_called_once_with(None)

    @mock.patch('pika.frame.decode_frame')
    def test_on_data_available(self, decode_frame):
        """Test on data available and process frame."""
        data_in = b'd'
        self.connection._frame_buffer = bytearray(b'o')
        # `frame_type` must match the class being mocked, as it does on a real
        # frame: `_process_frame` dispatches on it.
        for frame_type, frame_type_id in ((frame.Method, spec.FRAME_METHOD),
                                          (spec.Basic.Deliver,
                                           spec.FRAME_METHOD),
                                          (frame.Heartbeat,
                                           spec.FRAME_HEARTBEAT)):
            frame_value = mock.Mock(spec=frame_type)
            frame_value.frame_type = frame_type_id
            frame_value.method = 2
            frame_value.channel_number = 1
            self.connection.bytes_received = 0
            self.connection._heartbeat_checker = mock.Mock()
            self.connection.frames_received = 0
            decode_frame.return_value = (2, frame_value)
            self.connection._on_data_available(data_in)
            # test value
            self.assertEqual(bytearray(), self.connection._frame_buffer)
            self.assertEqual(2, self.connection.bytes_received)
            self.assertEqual(1, self.connection.frames_received)
            if frame_type == frame.Heartbeat:
                self.assertTrue(
                    self.connection._heartbeat_checker.received.called)

    def test_on_data_available_reentrant_call_defers_to_outer_loop(self):
        """A frame callback that re-enters `_on_data_available` (e.g. a blocking call that pumps the
        ioloop) must only append: the outer loop owns the offset and consumes the appended data,
        since trimming mid-loop would corrupt that offset.
        """
        heartbeat = frame.Heartbeat().marshal()
        processed = []
        reentered = []

        def process_frame(frame_value):
            processed.append(frame_value)
            # Re-enter once, as if a callback pumped the ioloop and more
            # data arrived while the outer invocation is still running.
            if not reentered:
                reentered.append(True)
                self.assertTrue(self.connection._processing_frame_buffer)
                self.connection._on_data_available(heartbeat)

        self.connection._frame_buffer = bytearray()
        self.connection.bytes_received = 0
        with mock.patch.object(self.connection,
                               '_process_frame',
                               side_effect=process_frame):
            self.connection._on_data_available(heartbeat + heartbeat)

        # Two frames in the initial event plus the one appended re-entrantly,
        # all decoded by the single outer loop.
        self.assertEqual(3, len(processed))
        self.assertEqual(3 * len(heartbeat), self.connection.bytes_received)
        # Buffer fully consumed and trimmed exactly once, by the outer call.
        self.assertEqual(bytearray(), self.connection._frame_buffer)
        self.assertFalse(self.connection._processing_frame_buffer)

    def test_on_data_available_state_reset_mid_loop_drops_stale_data(self):
        """If a frame callback resets connection state, rebinding `_frame_buffer` (as
        `_init_connection_state` does on stream termination), the loop stops and the stale tail of
        the old buffer is neither processed nor trimmed onto the fresh buffer.
        """
        heartbeat = frame.Heartbeat().marshal()
        fresh_buffer = bytearray()
        processed = []

        def process_frame(frame_value):
            processed.append(frame_value)
            # Simulate _init_connection_state binding a brand-new buffer.
            self.connection._frame_buffer = fresh_buffer

        self.connection._frame_buffer = bytearray()
        with mock.patch.object(self.connection,
                               '_process_frame',
                               side_effect=process_frame):
            self.connection._on_data_available(heartbeat + heartbeat)

        # Only the first frame is processed; the second is abandoned with the
        # old buffer when state resets.
        self.assertEqual(1, len(processed))
        # The fresh buffer is left untouched: no stale bytes trimmed into it.
        self.assertIs(fresh_buffer, self.connection._frame_buffer)
        self.assertEqual(bytearray(), self.connection._frame_buffer)
        self.assertFalse(self.connection._processing_frame_buffer)

    def test_inbound_delivery_bodies_interleave_across_split_body_reads(self):
        assemblers = {
            1: channel.ContentFrameAssembler(),
            2: channel.ContentFrameAssembler()
        }
        delivered = []

        class ChannelProxy:

            def __init__(self, assembler, channel_number):
                self.assembler = assembler
                self.channel_number = channel_number

            def _handle_content_frame(self, frame_value):
                result = self.assembler.process(frame_value)
                if result is not None:
                    delivered.append((self.channel_number, result[2]))

        self.connection._channels = {
            number: ChannelProxy(assembler, number)
            for number, assembler in assemblers.items()
        }

        def content_start(channel_number, body_size):
            return b''.join((
                frame.Method(channel_number,
                             spec.Basic.Deliver('ctag', 1, False, '',
                                                'q')).marshal(),
                frame.Header(channel_number, body_size,
                             spec.BasicProperties()).marshal(),
            ))

        empty_delivery = content_start(1, 0)
        single_body = b'one!'
        single_body_frame = frame.Body(1, single_body).marshal()
        self.connection._on_data_available(empty_delivery)
        self.assertEqual([(1, b'')], delivered)
        single_body_start = content_start(1, len(single_body))
        self.connection._on_data_available(single_body_start +
                                           single_body_frame[:9])
        self.assertEqual([(1, b'')], delivered)
        self.connection._on_data_available(single_body_frame[9:])
        self.assertEqual([(1, b''), (1, single_body)], delivered)
        retained_single_body = delivered[-1][1]

        first_fragment = frame.Body(1, b'ab').marshal()
        second_fragment = frame.Body(2, b'xyz').marshal()
        first_final_fragment = frame.Body(1, b'cd').marshal()
        second_final_fragment = frame.Body(2, b'123').marshal()

        self.connection._on_data_available(
            content_start(1, 4) + first_fragment[:8])
        self.connection._on_data_available(first_fragment[8:] +
                                           content_start(2, 6) +
                                           second_fragment)
        self.assertEqual([(1, b''), (1, single_body)], delivered)

        self.connection._on_data_available(first_final_fragment)
        self.assertEqual([(1, b''), (1, single_body), (1, b'abcd')], delivered)
        retained_multiframe_body = delivered[-1][1]

        self.connection._on_data_available(second_final_fragment[:9])
        self.assertEqual([(1, b''), (1, single_body), (1, b'abcd')], delivered)
        self.connection._on_data_available(second_final_fragment[9:])

        self.assertEqual([(1, b''), (1, single_body), (1, b'abcd'),
                          (2, b'xyz123')], delivered)
        self.assertEqual(single_body, retained_single_body)
        self.assertEqual(b'abcd', retained_multiframe_body)
        self.assertTrue(all(type(body) is bytes for _, body in delivered))

    def _feed_with_real_terminate(self, data):
        """Feed *data* with the real `_terminate_stream`, stubbing only the transport teardown."""
        with mock.patch.object(self.connection, '_adapter_disconnect_stream'):
            self.connection._on_data_available(data)

    def test_oversized_message_body_ends_the_connection_with_its_error(self):
        self.connection.params.max_inbound_message_body_size = 1024
        heartbeat_checker = mock.Mock()
        self.connection._heartbeat_checker = heartbeat_checker
        deliver = frame.Method(
            1, spec.Basic.Deliver('ctag', 1, exchange='',
                                  routing_key='q')).marshal()
        header = frame.Header(1, 1025, spec.BasicProperties()).marshal()
        heartbeat = frame.Heartbeat().marshal()

        self._feed_with_real_terminate(deliver + header + heartbeat)

        error = self.connection._error
        self.assertIsInstance(error, exceptions.MessageBodyTooLargeError)
        self.assertIsInstance(error, exceptions.AMQPConnectionError)
        self.assertEqual((1025, 1024), error.args)
        delivered = [
            c[0][0] for c in self.channel._handle_content_frame.call_args_list
        ]
        self.assertEqual([frame.Method], [type(f) for f in delivered])
        # Nothing after the oversized header is decoded, now or later.
        self._feed_with_real_terminate(heartbeat)
        self.assertFalse(heartbeat_checker.received.called)

    def test_message_body_at_the_limit_is_accepted(self):
        self.connection.params.max_inbound_message_body_size = 1024
        body = b'x' * 1024
        method = frame.Method(1, spec.Basic.Deliver('ctag', 1, False, '',
                                                    'q')).marshal()
        header = frame.Header(1, len(body), spec.BasicProperties()).marshal()
        body_frame = frame.Body(1, body).marshal()
        assembler = channel.ContentFrameAssembler()
        delivered = []

        def handle_content_frame(frame_value):
            result = assembler.process(frame_value)
            if result is not None:
                delivered.append(result[2])

        self.channel._handle_content_frame.side_effect = handle_content_frame
        self._feed_with_real_terminate(method + header + body_frame)

        self.assertIsNone(self.connection._error)
        self.assertEqual([body], delivered)

    def test_oversized_frame_ends_the_connection_before_its_payload_arrives(
            self):
        # The broker tuned 16 KiB, then declares a 50 MiB frame.
        self._tune(16384)
        claimed = 50 * 1024 * 1024
        frame_header = struct.pack('>BHI', spec.FRAME_BODY, 1, claimed)

        self._feed_with_real_terminate(frame_header)

        error = self.connection._error
        self.assertIsInstance(error, exceptions.FrameTooLargeError)
        self.assertEqual((claimed, 16384 - 8), error.args)
        self.assertFalse(self.channel._handle_content_frame.called)
        # Data arriving before the transport finishes closing is not buffered.
        buffered = len(self.connection._frame_buffer)
        self._feed_with_real_terminate(b'x' * 65536)
        self.assertEqual(buffered, len(self.connection._frame_buffer))

    def test_small_body_limit_does_not_refuse_ordinary_frames(self):
        self.connection.params.max_inbound_message_body_size = 1
        deliver = frame.Method(
            1, spec.Basic.Deliver('ctag', 1, exchange='',
                                  routing_key='q')).marshal()

        self._feed_with_real_terminate(deliver)

        self.assertIsNone(self.connection._error)
        self.assertEqual(1, self.channel._handle_content_frame.call_count)

    def test_a_graceful_close_still_receives_close_ok(self):
        # close() records ConnectionClosedByClient before Connection.CloseOk arrives, so dropping
        # data whenever any error is recorded would hang every graceful close.
        self.connection._error = exceptions.ConnectionClosedByClient(200, 'bye')
        close_ok = frame.Method(0, spec.Connection.CloseOk()).marshal()
        with mock.patch.object(self.connection,
                               '_process_frame') as process_frame:
            self.connection._on_data_available(close_ok)
        self.assertEqual(1, process_frame.call_count)

    def _tune(self, frame_max):
        self.connection.params.frame_max = frame_max
        self.connection._frame_max_tuned = True

    def test_a_header_frame_larger_than_frame_max_is_accepted(self):
        self._tune(spec.FRAME_MIN_SIZE)
        self.connection.params.max_inbound_message_body_size = 1
        properties = spec.BasicProperties(headers={'big': 'x' * 100000})
        header = frame.Header(1, 1, properties).marshal()
        self.assertGreater(len(header), spec.FRAME_MIN_SIZE)

        self._feed_with_real_terminate(header)

        self.assertIsNone(self.connection._error)
        self.assertEqual(1, self.channel._handle_content_frame.call_count)

    def test_a_header_frame_above_the_body_limit_ends_the_connection(self):
        self._tune(spec.FRAME_MAX_SIZE)
        claimed = 64 * 1024 * 1024 + 1
        frame_header = struct.pack('>BHI', spec.FRAME_HEADER, 1, claimed)

        self._feed_with_real_terminate(frame_header)

        error = self.connection._error
        self.assertIsInstance(error, exceptions.FrameTooLargeError)
        self.assertEqual((claimed, 64 * 1024 * 1024), error.args)

    def test_a_frame_at_the_negotiated_frame_max_is_accepted(self):
        self._tune(16384)
        body = frame.Body(1, b'x' * (16384 - 8)).marshal()
        self.assertEqual(16384, len(body))

        self._feed_with_real_terminate(body)

        self.assertIsNone(self.connection._error)
        self.assertEqual(1, self.channel._handle_content_frame.call_count)

    def test_frames_after_tune_in_the_same_read_use_its_frame_max(self):
        heartbeat = frame.Heartbeat().marshal()
        body = frame.Body(1, b'x' * 100000).marshal()
        processed = []

        def process(value):
            processed.append(type(value))
            if len(processed) == 1:
                self._tune(spec.FRAME_MAX_SIZE)

        with mock.patch.object(self.connection, '_process_frame', process):
            self._feed_with_real_terminate(heartbeat + body)

        self.assertIsNone(self.connection._error)
        self.assertEqual([frame.Heartbeat, frame.Body], processed)

    def test_a_frame_before_tune_is_limited_to_the_minimum_frame_size(self):
        claimed = spec.FRAME_MIN_SIZE - 8 + 1
        frame_header = struct.pack('>BHI', spec.FRAME_METHOD, 0, claimed)

        self._feed_with_real_terminate(frame_header)

        error = self.connection._error
        self.assertIsInstance(error, exceptions.FrameTooLargeError)
        self.assertEqual((claimed, spec.FRAME_MIN_SIZE - 8), error.args)

    def test_size_errors_name_the_connection(self):
        self.connection.params.max_inbound_message_body_size = 1024
        header = frame.Header(1, 1025, spec.BasicProperties()).marshal()

        self._feed_with_real_terminate(header)

        error = self.connection._error
        self.assertEqual(self.connection.params.host, error.host)
        self.assertEqual(self.connection.params.port, error.port)
        self.assertIn('host=', repr(error))

        self.connection._error = None
        self.connection._frame_buffer = bytearray()
        self._feed_with_real_terminate(
            struct.pack('>BHI', spec.FRAME_BODY, 1, 64 * 1024 * 1024 + 1))
        self.assertIsInstance(self.connection._error,
                              exceptions.FrameTooLargeError)
        self.assertIn('host=', repr(self.connection._error))

    def test_add_on_connection_blocked_callback(self):
        blocked_buffer = []
        self.connection.add_on_connection_blocked_callback(
            lambda conn, frame: blocked_buffer.append((conn, frame)))

        # Simulate dispatch of blocked connection
        blocked_frame = pika.frame.Method(
            0, pika.spec.Connection.Blocked('reason'))
        self.connection._process_frame(blocked_frame)

        self.assertEqual(len(blocked_buffer), 1)
        conn, frame = blocked_buffer[0]
        self.assertIs(conn, self.connection)
        self.assertIs(frame, blocked_frame)

    def test_add_on_connection_unblocked_callback(self):
        unblocked_buffer = []
        self.connection.add_on_connection_unblocked_callback(
            lambda conn, frame: unblocked_buffer.append((conn, frame)))

        # Simulate dispatch of unblocked connection
        unblocked_frame = pika.frame.Method(0, pika.spec.Connection.Unblocked())
        self.connection._process_frame(unblocked_frame)

        self.assertEqual(len(unblocked_buffer), 1)
        conn, frame = unblocked_buffer[0]
        self.assertIs(conn, self.connection)
        self.assertIs(frame, unblocked_frame)

    def test_remove_on_close_callback(self):
        cb = mock.Mock()
        self.connection.add_on_close_callback(cb)
        self.assertTrue(self.connection.remove_on_close_callback(cb))
        self.assertFalse(self.connection.remove_on_close_callback(cb))
        self.connection.callbacks.process(0,
                                          self.connection.ON_CONNECTION_CLOSED,
                                          self.connection, self.connection,
                                          None)
        self.assertFalse(cb.called)

    def test_remove_on_close_callback_isolation(self):
        keep, remove = mock.Mock(), mock.Mock()
        self.connection.add_on_close_callback(keep)
        self.connection.add_on_close_callback(remove)
        self.assertTrue(self.connection.remove_on_close_callback(remove))
        self.connection.callbacks.process(0,
                                          self.connection.ON_CONNECTION_CLOSED,
                                          self.connection, self.connection,
                                          None)
        self.assertTrue(keep.called)
        self.assertFalse(remove.called)

    def test_remove_on_open_callback(self):
        cb = mock.Mock()
        self.connection.add_on_open_callback(cb)
        self.assertTrue(self.connection.remove_on_open_callback(cb))
        self.assertFalse(self.connection.remove_on_open_callback(cb))

    def test_remove_on_open_error_callback(self):
        cb = mock.Mock()
        self.connection.add_on_open_error_callback(cb)
        self.assertTrue(self.connection.remove_on_open_error_callback(cb))
        self.assertFalse(self.connection.remove_on_open_error_callback(cb))

    def test_remove_on_connection_blocked_callback(self):
        buffer = []

        def cb(conn, frame):
            buffer.append(frame)

        self.connection.add_on_connection_blocked_callback(cb)
        self.assertTrue(
            self.connection.remove_on_connection_blocked_callback(cb))
        self.assertFalse(
            self.connection.remove_on_connection_blocked_callback(cb))
        self.connection._process_frame(
            pika.frame.Method(0, pika.spec.Connection.Blocked('reason')))
        self.assertEqual(buffer, [])

    def test_remove_on_connection_blocked_callback_isolation(self):
        kept, removed = [], []

        def cb_keep(conn, frame):
            kept.append(frame)

        def cb_remove(conn, frame):
            removed.append(frame)

        self.connection.add_on_connection_blocked_callback(cb_keep)
        self.connection.add_on_connection_blocked_callback(cb_remove)
        self.assertTrue(
            self.connection.remove_on_connection_blocked_callback(cb_remove))
        self.connection._process_frame(
            pika.frame.Method(0, pika.spec.Connection.Blocked('reason')))
        self.assertEqual(len(kept), 1)
        self.assertEqual(removed, [])

    def test_remove_on_connection_unblocked_callback(self):
        buffer = []

        def cb(conn, frame):
            buffer.append(frame)

        self.connection.add_on_connection_unblocked_callback(cb)
        self.assertTrue(
            self.connection.remove_on_connection_unblocked_callback(cb))
        self.assertFalse(
            self.connection.remove_on_connection_unblocked_callback(cb))
        self.connection._process_frame(
            pika.frame.Method(0, pika.spec.Connection.Unblocked()))
        self.assertEqual(buffer, [])

    @mock.patch.object(connection.Connection,
                       '_adapter_connect_stream',
                       spec_set=connection.Connection._adapter_connect_stream)
    @mock.patch.object(connection.Connection,
                       'add_on_connection_blocked_callback')
    @mock.patch.object(connection.Connection,
                       'add_on_connection_unblocked_callback')
    def test_create_with_blocked_connection_timeout_config(
            self, add_on_unblocked_callback_mock, add_on_blocked_callback_mock,
            connect_mock):

        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            conn = ConstructibleConnection(
                parameters=connection.ConnectionParameters(
                    blocked_connection_timeout=60))

        # Check
        add_on_blocked_callback_mock.assert_called_once_with(
            conn._on_connection_blocked)

        add_on_unblocked_callback_mock.assert_called_once_with(
            conn._on_connection_unblocked)

    @mock.patch.object(ConstructibleConnection, '_adapter_call_later')
    @mock.patch.object(connection.Connection,
                       '_adapter_connect_stream',
                       spec_set=connection.Connection._adapter_connect_stream)
    def test_connection_blocked_sets_timer(self, connect_mock, call_later_mock):
        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            conn = ConstructibleConnection(
                parameters=connection.ConnectionParameters(
                    blocked_connection_timeout=60))

        conn._on_connection_blocked(
            conn, mock.Mock(name='frame.Method(Connection.Blocked)'))

        # Check
        call_later_mock.assert_called_once_with(
            60, conn._on_blocked_connection_timeout)

        self.assertIsNotNone(conn._blocked_conn_timer)

    @mock.patch.object(ConstructibleConnection, '_adapter_call_later')
    @mock.patch.object(connection.Connection,
                       '_adapter_connect_stream',
                       spec_set=connection.Connection._adapter_connect_stream)
    def test_blocked_connection_multiple_blocked_in_a_row_sets_timer_once(
            self, connect_mock, call_later_mock):

        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            conn = ConstructibleConnection(
                parameters=connection.ConnectionParameters(
                    blocked_connection_timeout=60))

        # Simulate Connection.Blocked trigger
        conn._on_connection_blocked(
            conn, mock.Mock(name='frame.Method(Connection.Blocked)'))

        # Check
        call_later_mock.assert_called_once_with(
            60, conn._on_blocked_connection_timeout)

        self.assertIsNotNone(conn._blocked_conn_timer)

        timer = conn._blocked_conn_timer

        # Simulate Connection.Blocked trigger again
        conn._on_connection_blocked(
            conn, mock.Mock(name='frame.Method(Connection.Blocked)'))

        self.assertEqual(call_later_mock.call_count, 1)
        self.assertIs(conn._blocked_conn_timer, timer)

    @mock.patch.object(connection.Connection, '_on_stream_terminated')
    @mock.patch.object(ConstructibleConnection,
                       '_adapter_call_later',
                       spec_set=connection.Connection._adapter_call_later)
    @mock.patch.object(connection.Connection,
                       '_adapter_connect_stream',
                       spec_set=connection.Connection._adapter_connect_stream)
    def test_blocked_connection_timeout_terminates_connection(
            self, connect_mock, call_later_mock, on_terminate_mock):

        terminate_stream_mock = mock.Mock()
        with mock.patch.multiple(ConstructibleConnection,
                                 _adapter_connect_stream=mock.Mock(),
                                 _terminate_stream=terminate_stream_mock):
            conn = ConstructibleConnection(
                parameters=connection.ConnectionParameters(
                    blocked_connection_timeout=60))

            conn._on_connection_blocked(
                conn, mock.Mock(name='frame.Method(Connection.Blocked)'))

            conn._on_blocked_connection_timeout()

            # Check
            terminate_stream_mock.assert_called_once_with(mock.ANY)

            exc = terminate_stream_mock.call_args[0][0]
            self.assertIsInstance(exc, exceptions.ConnectionBlockedTimeout)
            self.assertSequenceEqual(exc.args,
                                     ['Blocked connection timeout expired.'])

            self.assertIsNone(conn._blocked_conn_timer)

    @mock.patch.object(ConstructibleConnection, '_adapter_remove_timeout')
    @mock.patch.object(ConstructibleConnection,
                       '_adapter_call_later',
                       spec_set=connection.Connection._adapter_call_later)
    @mock.patch.object(connection.Connection,
                       '_adapter_connect_stream',
                       spec_set=connection.Connection._adapter_connect_stream)
    def test_blocked_connection_unblocked_removes_timer(self, connect_mock,
                                                        call_later_mock,
                                                        remove_timeout_mock):

        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            conn = ConstructibleConnection(
                parameters=connection.ConnectionParameters(
                    blocked_connection_timeout=60))

        conn._on_connection_blocked(
            conn, mock.Mock(name='frame.Method(Connection.Blocked)'))

        self.assertIsNotNone(conn._blocked_conn_timer)

        timer = conn._blocked_conn_timer

        conn._on_connection_unblocked(
            conn, mock.Mock(name='frame.Method(Connection.Unblocked)'))

        # Check
        remove_timeout_mock.assert_called_once_with(timer)
        self.assertIsNone(conn._blocked_conn_timer)

    @mock.patch.object(ConstructibleConnection, '_adapter_remove_timeout')
    @mock.patch.object(ConstructibleConnection,
                       '_adapter_call_later',
                       spec_set=connection.Connection._adapter_call_later)
    @mock.patch.object(connection.Connection,
                       '_adapter_connect_stream',
                       spec_set=connection.Connection._adapter_connect_stream)
    def test_blocked_connection_multiple_unblocked_in_a_row_removes_timer_once(
            self, connect_mock, call_later_mock, remove_timeout_mock):

        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            conn = ConstructibleConnection(
                parameters=connection.ConnectionParameters(
                    blocked_connection_timeout=60))

        # Simulate Connection.Blocked
        conn._on_connection_blocked(
            conn, mock.Mock(name='frame.Method(Connection.Blocked)'))

        self.assertIsNotNone(conn._blocked_conn_timer)

        timer = conn._blocked_conn_timer

        # Simulate Connection.Unblocked
        conn._on_connection_unblocked(
            conn, mock.Mock(name='frame.Method(Connection.Unblocked)'))

        # Check
        remove_timeout_mock.assert_called_once_with(timer)
        self.assertIsNone(conn._blocked_conn_timer)

        # Simulate Connection.Unblocked again
        conn._on_connection_unblocked(
            conn, mock.Mock(name='frame.Method(Connection.Unblocked)'))

        self.assertEqual(remove_timeout_mock.call_count, 1)
        self.assertIsNone(conn._blocked_conn_timer)

    @mock.patch.object(ConstructibleConnection, '_adapter_remove_timeout')
    @mock.patch.object(ConstructibleConnection,
                       '_adapter_call_later',
                       spec_set=connection.Connection._adapter_call_later)
    @mock.patch.object(connection.Connection,
                       '_adapter_connect_stream',
                       spec_set=connection.Connection._adapter_connect_stream)
    @mock.patch.object(
        ConstructibleConnection,
        '_adapter_disconnect_stream',
        spec_set=connection.Connection._adapter_disconnect_stream)
    def test_blocked_connection_on_stream_terminated_removes_timer(
            self, adapter_disconnect_mock, connect_mock, call_later_mock,
            remove_timeout_mock):

        with mock.patch.object(ConstructibleConnection,
                               '_adapter_connect_stream'):
            conn = ConstructibleConnection(
                parameters=connection.ConnectionParameters(
                    blocked_connection_timeout=60),
                on_open_error_callback=lambda *args: None)

        conn._on_connection_blocked(
            conn, mock.Mock(name='frame.Method(Connection.Blocked)'))

        self.assertIsNotNone(conn._blocked_conn_timer)

        timer = conn._blocked_conn_timer

        conn._on_stream_terminated(exceptions.StreamLostError())

        # Check
        remove_timeout_mock.assert_called_once_with(timer)
        self.assertIsNone(conn._blocked_conn_timer)

    @mock.patch.object(ConstructibleConnection,
                       '_adapter_emit_data',
                       spec_set=connection.Connection._adapter_emit_data)
    def test_send_message_updates_frames_sent_and_bytes_sent(
            self, _adapter_emit_data):
        self.connection._body_max_length = 10000
        method = spec.Basic.Publish(exchange='my-exchange',
                                    routing_key='my-route')

        props = spec.BasicProperties()
        body = b'b' * 1000000

        self.connection._send_method(channel_number=1,
                                     method=method,
                                     content=(props, body))

        frames_sent = _adapter_emit_data.call_count
        bytes_sent = sum(
            len(call[0][0]) for call in _adapter_emit_data.call_args_list)

        self.assertEqual(self.connection.frames_sent, frames_sent)
        self.assertEqual(self.connection.bytes_sent, bytes_sent)

    @mock.patch.object(ConstructibleConnection,
                       '_adapter_emit_data',
                       spec_set=connection.Connection._adapter_emit_data)
    def _published_frames(self,
                          body,
                          _adapter_emit_data,
                          exchange='my-exchange',
                          routing_key='my-route'):
        """Return the wire frames `_send_method` writes for a Basic.Publish."""
        method = spec.Basic.Publish(exchange=exchange, routing_key=routing_key)
        self.connection._send_method(channel_number=1,
                                     method=method,
                                     content=(spec.BasicProperties(), body))
        return [call[0][0] for call in _adapter_emit_data.call_args_list]

    def test_publish_sends_the_body_in_frames_of_at_most_body_max_length(self):
        frame_max = 8192
        self.connection.params.frame_max = frame_max
        self.connection._body_max_length = (
            self.connection._get_body_frame_max_length())
        max_body = frame_max - spec.FRAME_HEADER_SIZE - spec.FRAME_END_SIZE
        self.assertEqual(frame_max - 8, max_body)

        method = spec.Basic.Publish(exchange='my-exchange',
                                    routing_key='my-route')
        sizes = (0, 1, max_body - 1, max_body, max_body + 1, 2 * max_body,
                 2 * max_body + 1, 5 * max_body + 7)
        for size in sizes:
            # 251 does not divide max_body, so each fragment starts at a
            # different point in the pattern and a reordering shows.
            body = bytes(i % 251 for i in range(size))
            expected = [
                frame.Method(1, method).marshal(),
                frame.Header(1, size, spec.BasicProperties()).marshal()
            ]
            for start in range(0, size, max_body):
                fragment = body[start:start + max_body]
                expected.append(
                    struct.pack('>BHI', spec.FRAME_BODY, 1, len(fragment)) +
                    fragment + b'\xce')

            with self.subTest(size=size):
                frames = self._published_frames(body)
                self.assertEqual(expected, frames)
                self.assertTrue(all(isinstance(f, bytes) for f in frames))

    @mock.patch.object(ConstructibleConnection,
                       '_adapter_emit_data',
                       spec_set=connection.Connection._adapter_emit_data)
    def test_basic_publish_accepts_a_transparent_bytes_proxy(
            self, _adapter_emit_data):

        class BytesProxy:

            __class__ = bytes

            def __init__(self, value):
                self.value = value

            def __len__(self):
                return len(self.value)

            def __getitem__(self, key):
                if isinstance(key, slice) and key.stop > len(self.value):
                    raise IndexError(key)
                return self.value[key]

        self.connection.params.frame_max = 8192
        self.connection._body_max_length = (
            self.connection._get_body_frame_max_length())
        max_body = self.connection._body_max_length
        body = bytes(i % 251 for i in range(max_body + 3))
        channel_obj = channel.Channel(self.connection, 1, None)
        channel_obj._set_state(channel_obj.OPEN)

        channel_obj.basic_publish('', 'routing-key', BytesProxy(body))

        frames = [call[0][0] for call in _adapter_emit_data.call_args_list]
        self.assertEqual(
            self._published_frames(body, exchange='',
                                   routing_key='routing-key'), frames)

    @mock.patch.object(ConstructibleConnection,
                       '_adapter_emit_data',
                       spec_set=connection.Connection._adapter_emit_data)
    def test_basic_publish_preserves_bytes_subclass_slicing(
            self, _adapter_emit_data):

        class MisreportedLength(bytes):

            def __len__(self):
                return 5

            def __getitem__(self, key):
                return b'abcde'[key]

        channel_obj = channel.Channel(self.connection, 1, None)
        channel_obj._set_state(channel_obj.OPEN)

        channel_obj.basic_publish('', 'rk', MisreportedLength(b'abc'))

        frames = [call[0][0] for call in _adapter_emit_data.call_args_list]
        self.assertEqual(
            self._published_frames(b'abcde', exchange='', routing_key='rk'),
            frames)

    @mock.patch.object(ConstructibleConnection,
                       '_adapter_emit_data',
                       spec_set=connection.Connection._adapter_emit_data)
    def test_marshal_error_outputs_no_frames_or_counters(
            self, _adapter_emit_data):
        method = spec.Basic.Publish()
        properties = spec.BasicProperties()
        body = [1, 2, 3, 4]

        with self.assertRaises(TypeError):
            self.connection._send_method(channel_number=1,
                                         method=method,
                                         content=(properties, body))

        _adapter_emit_data.assert_not_called()
        self.assertEqual(0, self.connection.frames_sent)
        self.assertEqual(0, self.connection.bytes_sent)

    @mock.patch.object(ConstructibleConnection,
                       '_adapter_emit_data',
                       spec_set=connection.Connection._adapter_emit_data)
    def test_basic_publish_rejects_deep_headers_without_sending(
            self, _adapter_emit_data):
        headers = {}
        for _ in range(33):
            headers = {'k': headers}
        channel_obj = channel.Channel(self.connection, 1, None)
        channel_obj._set_state(channel_obj.OPEN)

        with self.assertRaisesRegex(ValueError, 'more than 32 deep'):
            channel_obj.basic_publish(
                '',
                'rk',
                b'body',
                properties=spec.BasicProperties(headers=headers))

        _adapter_emit_data.assert_not_called()
        self.assertEqual(0, self.connection.frames_sent)
        self.assertEqual(0, self.connection.bytes_sent)
