"""Tests for pika.exceptions."""

import datetime
import decimal
import unittest
from unittest.mock import MagicMock

import pika.spec
from pika import exceptions
from pika.adapters.blocking_connection import ReturnedMessage
from pika.adapters.utils import connection_workflow

try:
    from pika.adapters.twisted_connection import ReceivedMessage
    HAS_TWISTED = True
except ImportError:
    HAS_TWISTED = False


def _returned_message(body=b'body'):
    """Build a `ReturnedMessage` as `BlockingChannel` does."""
    return ReturnedMessage(
        pika.spec.Basic.Return(exchange='x', routing_key='k'),
        pika.spec.BasicProperties(), body)


class ReturnedMessageLikeTests(unittest.TestCase):
    """
    The message types accepted by `UnroutableError` and `NackError`.

    Both exceptions are annotated `Sequence[ReturnedMessageLike]` so the blocking and Twisted
    adapters can each pass their own unrelated message class. These tests pin the members that
    structural type promises, since a reader of `.messages` relies on them being present on
    whichever class the adapter passed.
    """

    MEMBERS = ('method', 'properties', 'body')

    def test_returned_message_carries_the_protocol_members(self):
        msg = _returned_message()
        for name in self.MEMBERS:
            self.assertTrue(hasattr(msg, name), f'{name} is missing')
        self.assertIsInstance(msg.method, pika.spec.Basic.Return)
        self.assertIsInstance(msg.properties, pika.spec.BasicProperties)
        self.assertEqual(msg.body, b'body')

    @unittest.skipUnless(HAS_TWISTED, 'twisted not installed')
    def test_received_message_carries_the_protocol_members(self):
        msg = ReceivedMessage(channel=MagicMock(),
                              method=pika.spec.Basic.Return(exchange='x',
                                                            routing_key='k'),
                              properties=pika.spec.BasicProperties(),
                              body=b'body')
        for name in self.MEMBERS:
            self.assertTrue(hasattr(msg, name), f'{name} is missing')
        self.assertIsInstance(msg.method, pika.spec.Basic.Return)
        self.assertIsInstance(msg.properties, pika.spec.BasicProperties)
        self.assertEqual(msg.body, b'body')

    def test_both_exceptions_accept_a_returned_message(self):
        msgs = [_returned_message()]
        for factory in (exceptions.UnroutableError, exceptions.NackError):
            exc = factory(msgs)
            self.assertEqual(exc.messages[0].body, b'body')

    @unittest.skipUnless(HAS_TWISTED, 'twisted not installed')
    def test_both_exceptions_accept_a_received_message(self):
        msgs = [
            ReceivedMessage(channel=MagicMock(),
                            method=pika.spec.Basic.Return(exchange='x',
                                                          routing_key='k'),
                            properties=pika.spec.BasicProperties(),
                            body=b'body')
        ]
        for factory in (exceptions.UnroutableError, exceptions.NackError):
            exc = factory(msgs)
            self.assertEqual(exc.messages[0].body, b'body')

    def test_protocol_is_not_importable_at_runtime(self):
        # Declared under `TYPE_CHECKING`, so annotations can name it but an
        # unguarded runtime import raises. Asserted so the docstring saying so
        # stays true.
        self.assertFalse(hasattr(exceptions, 'ReturnedMessageLike'))


class ExceptionTests(unittest.TestCase):

    def test_repr_of_an_instance_built_with_too_few_args(self):
        for cls, count in ((exceptions.AuthenticationError,
                            1), (exceptions.DuplicateConsumerTag,
                                 1), (exceptions.InvalidChannelNumber,
                                      1), (exceptions.UnexpectedFrameError, 1),
                           (exceptions.ProtocolVersionMismatch,
                            2), (exceptions.FrameTooLargeError,
                                 2), (exceptions.MessageBodyTooLargeError,
                                      2), (exceptions.BodyTooLongError, 2),
                           (exceptions.InvalidFrameError,
                            1), (exceptions.InvalidFieldTypeException, 1)):
            for args in (('x',) * n for n in range(count)):
                with self.subTest(cls=cls.__name__, args=args):
                    self.assertIn(cls.__name__, repr(cls(*args)))

    def test_amqp_connection_error_one_param_repr(self):
        self.assertEqual(repr(exceptions.AMQPConnectionError(10)),
                         'AMQPConnectionError: (10,)')

    def test_amqp_connection_error_two_params_repr(self):
        self.assertEqual(repr(exceptions.AMQPConnectionError(1, 'Test')),
                         'AMQPConnectionError: (1) Test')

    def test_amqp_connection_error_host_port(self):
        exc = exceptions.AMQPConnectionError('fail',
                                             host='rabbit.local',
                                             port=5672)
        self.assertEqual(exc.host, 'rabbit.local')
        self.assertEqual(exc.port, 5672)
        self.assertIn("host='rabbit.local'", repr(exc))
        self.assertIn('port=5672', repr(exc))

    def test_amqp_connection_error_no_host_port_by_default(self):
        exc = exceptions.AMQPConnectionError('fail')
        self.assertIsNone(exc.host)
        self.assertIsNone(exc.port)
        self.assertNotIn('host=', repr(exc))

    def test_connection_open_aborted_host_port(self):
        exc = exceptions.ConnectionOpenAborted('aborted',
                                               host='broker1',
                                               port=5671)
        self.assertEqual(exc.host, 'broker1')
        self.assertEqual(exc.port, 5671)

    def test_stream_lost_error_host_port(self):
        exc = exceptions.StreamLostError('eof', host='10.0.0.1', port=5672)
        self.assertEqual(exc.host, '10.0.0.1')
        self.assertEqual(exc.port, 5672)
        self.assertIn("(host='10.0.0.1', port=5672)", repr(exc))

    def test_custom_repr_subclass_omits_host_port_when_unset(self):
        # Subclasses that override __repr__ must not emit a host/port suffix
        # when neither is set.
        for exc in (exceptions.NoFreeChannels(),
                    exceptions.AuthenticationError('PLAIN'),
                    exceptions.IncompatibleProtocolError('bad'),
                    exceptions.ConnectionClosedByBroker(320, 'forced')):
            self.assertNotIn('host=', repr(exc))
            self.assertNotIn('port=', repr(exc))

    def test_incompatible_protocol_error_host_port(self):
        exc = exceptions.IncompatibleProtocolError('bad',
                                                   host='host1',
                                                   port=5672)
        self.assertEqual(exc.host, 'host1')
        self.assertEqual(exc.port, 5672)
        self.assertIn("(host='host1', port=5672)", repr(exc))

    def test_probable_authentication_error_host_port(self):
        exc = exceptions.ProbableAuthenticationError('x', host='h', port=5672)
        self.assertEqual(exc.host, 'h')
        self.assertEqual(exc.port, 5672)
        self.assertIn("(host='h', port=5672)", repr(exc))

    def test_probable_access_denied_error_host_port(self):
        exc = exceptions.ProbableAccessDeniedError('x', host='h', port=5672)
        self.assertEqual(exc.host, 'h')
        self.assertEqual(exc.port, 5672)
        self.assertIn("(host='h', port=5672)", repr(exc))

    def test_connection_blocked_timeout_host_port(self):
        exc = exceptions.ConnectionBlockedTimeout('timeout',
                                                  host='h',
                                                  port=5672)
        self.assertEqual(exc.host, 'h')
        self.assertEqual(exc.port, 5672)

    def test_amqp_heartbeat_timeout_host_port(self):
        exc = exceptions.AMQPHeartbeatTimeout('timeout', host='h', port=5672)
        self.assertEqual(exc.host, 'h')
        self.assertEqual(exc.port, 5672)

    def test_connection_closed_host_port(self):
        exc = exceptions.ConnectionClosed(200,
                                          'Normal shutdown',
                                          host='rabbit',
                                          port=5672)
        self.assertEqual(exc.host, 'rabbit')
        self.assertEqual(exc.port, 5672)
        self.assertEqual(exc.reply_code, 200)
        self.assertEqual(exc.reply_text, 'Normal shutdown')

    def test_connection_closed_decodes_bytes_reply_text(self):
        exc = exceptions.ConnectionClosed(320, b'CONNECTION_FORCED')
        self.assertEqual(exc.reply_text, 'CONNECTION_FORCED')

    def test_connection_closed_replaces_undecodable_reply_text(self):
        # A broker may send reply-text that is not valid UTF-8. It must not
        # reach the user as a bytes repr.
        exc = exceptions.ConnectionClosed(320, b'forced \xff')
        self.assertEqual(exc.reply_text, 'forced �')
        self.assertNotIn('\\xff', repr(exc))

    def test_connection_closed_by_broker_host_port(self):
        exc = exceptions.ConnectionClosedByBroker(320,
                                                  'forced',
                                                  host='r',
                                                  port=5672)
        self.assertEqual(exc.host, 'r')
        self.assertEqual(exc.port, 5672)
        self.assertIn("(host='r', port=5672)", repr(exc))

    def test_connection_closed_no_host_port_by_default(self):
        exc = exceptions.ConnectionClosed(200, 'OK')
        self.assertIsNone(exc.host)
        self.assertIsNone(exc.port)

    def test_authentication_error_host_port(self):
        exc = exceptions.AuthenticationError('PLAIN', host='broker', port=5672)
        self.assertEqual(exc.host, 'broker')
        self.assertEqual(exc.port, 5672)
        self.assertIn("(host='broker', port=5672)", repr(exc))

    def test_no_free_channels_host_port(self):
        exc = exceptions.NoFreeChannels(host='broker', port=5672)
        self.assertEqual(exc.host, 'broker')
        self.assertEqual(exc.port, 5672)
        self.assertIn("(host='broker', port=5672)", repr(exc))

    def test_authentication_error_repr(self):
        self.assertEqual(
            repr(exceptions.AuthenticationError('PLAIN')),
            'AuthenticationError: Server and client could not negotiate use of '
            'the PLAIN authentication mechanism')

    def test_body_too_long_error_repr(self):
        self.assertEqual(
            repr(exceptions.BodyTooLongError(100, 50)),
            'BodyTooLongError: Received too many bytes for a message delivery: '
            'Received 100, expected 50')

    def test_channel_closed_properties_positional_args(self):
        exc = exceptions.ChannelClosed(9, 'args abcd')
        self.assertEqual(exc.reply_code, 9)
        self.assertEqual(exc.reply_text, 'args abcd')

    def test_channel_closed_properties_kwargs(self):
        exc = exceptions.ChannelClosed(reply_code=9, reply_text='kwargs abcd')
        self.assertEqual(exc.reply_code, 9)
        self.assertEqual(exc.reply_text, 'kwargs abcd')

    def test_channel_closed_repr(self):
        exc = exceptions.ChannelClosed(200, 'all is swell')

        self.assertEqual(repr(exc), "ChannelClosed: (200) 'all is swell'")

    def test_amqp_error_repr(self):
        self.assertEqual(
            repr(exceptions.AMQPError('something went wrong')),
            "AMQPError: An unspecified AMQP error has occurred; ('something went wrong',)"
        )

    def test_incompatible_protocol_error_repr(self):
        self.assertEqual(
            repr(exceptions.IncompatibleProtocolError('bad')),
            "IncompatibleProtocolError: The protocol returned by the server is not supported: ('bad',)"
        )

    def test_probable_authentication_error_repr(self):
        self.assertEqual(
            repr(exceptions.ProbableAuthenticationError('x')),
            "ProbableAuthenticationError: Client was disconnected at a connection stage indicating a "
            "probable authentication error: ('x',)")

    def test_probable_access_denied_error_repr(self):
        self.assertEqual(
            repr(exceptions.ProbableAccessDeniedError('x')),
            "ProbableAccessDeniedError: Client was disconnected at a connection stage indicating a "
            "probable denial of access to the specified virtual host: ('x',)")

    def test_no_free_channels_repr(self):
        self.assertEqual(
            repr(exceptions.NoFreeChannels()),
            'NoFreeChannels: The connection has run out of free channels')
        self.assertEqual(repr(exceptions.NoFreeChannels('2 of 2 in use')),
                         'NoFreeChannels: 2 of 2 in use')
        self.assertEqual(repr(exceptions.NoFreeChannels('a', 'b')),
                         "NoFreeChannels: ('a', 'b')")

    def test_no_free_channels_str_is_not_empty(self):
        self.assertEqual(str(exceptions.NoFreeChannels()),
                         'The connection has run out of free channels')
        self.assertEqual(str(exceptions.NoFreeChannels('2 of 2')), '2 of 2')

    def test_connection_wrong_state_error_repr_no_args(self):
        self.assertEqual(
            repr(exceptions.ConnectionWrongStateError()),
            'ConnectionWrongStateError: The connection is in wrong state for the requested operation.'
        )

    def test_connection_wrong_state_error_repr_with_args(self):
        exc = exceptions.ConnectionWrongStateError('details')
        self.assertEqual(repr(exc), "ConnectionWrongStateError: ('details',)")

    def test_amqp_channel_error_repr(self):
        self.assertEqual(repr(exceptions.AMQPChannelError('oops')),
                         "AMQPChannelError: ('oops',)")

    def test_duplicate_consumer_tag_repr(self):
        self.assertEqual(
            repr(exceptions.DuplicateConsumerTag('my-tag')),
            'DuplicateConsumerTag: The consumer tag specified already exists for this channel: my-tag'
        )

    def test_consumer_cancelled_repr(self):
        self.assertEqual(repr(exceptions.ConsumerCancelled()),
                         'ConsumerCancelled: Server cancelled consumer')

    def test_unroutable_error_repr(self):
        msgs = [MagicMock(), MagicMock()]
        exc = exceptions.UnroutableError(msgs)
        self.assertEqual(
            repr(exc),
            'UnroutableError: 2 unroutable messages returned by broker')

    def test_unroutable_error_messages(self):
        msgs = [MagicMock(), MagicMock()]
        exc = exceptions.UnroutableError(msgs)
        self.assertEqual(exc.messages, msgs)

    def test_nack_error_repr(self):
        msgs = [MagicMock(), MagicMock(), MagicMock()]
        exc = exceptions.NackError(msgs)
        self.assertEqual(repr(exc),
                         'NackError: 3 unroutable messages returned by broker')

    def test_nack_error_messages(self):
        msgs = [MagicMock(), MagicMock()]
        exc = exceptions.NackError(msgs)
        self.assertEqual(exc.messages, msgs)

    def test_invalid_channel_number_repr(self):
        self.assertEqual(
            repr(exceptions.InvalidChannelNumber(99)),
            'InvalidChannelNumber: An invalid channel number has been specified: 99'
        )

    def test_protocol_syntax_error_repr(self):
        self.assertEqual(
            repr(exceptions.ProtocolSyntaxError()),
            'ProtocolSyntaxError: An unspecified protocol syntax error occurred'
        )

    def test_unexpected_frame_error_repr(self):
        self.assertEqual(
            repr(exceptions.UnexpectedFrameError('bad-frame')),
            "UnexpectedFrameError: Received a frame out of sequence: 'bad-frame'"
        )

    def test_protocol_version_mismatch_repr(self):
        self.assertEqual(
            repr(exceptions.ProtocolVersionMismatch('0-9-1', '0-10')),
            "ProtocolVersionMismatch: Protocol versions did not match: '0-9-1' vs '0-10'"
        )

    def test_invalid_frame_error_repr(self):
        self.assertEqual(repr(exceptions.InvalidFrameError('frame')),
                         "InvalidFrameError: Invalid frame received: 'frame'")

    def test_invalid_field_type_exception_repr(self):
        self.assertEqual(repr(exceptions.InvalidFieldTypeException('z')),
                         'InvalidFieldTypeException: Unsupported field kind z')

    def test_unsupported_amqp_field_exception_repr(self):
        self.assertEqual(
            repr(exceptions.UnsupportedAMQPFieldException('kind', 42)),
            "UnsupportedAMQPFieldException: Unsupported field kind <class 'int'>"
        )

    def test_unsupported_field_text_leaves_out_earlier_headers(self):
        properties = pika.spec.BasicProperties(headers={
            'authorization': 'Bearer s3cr3t-token',
            'bad': {1, 2}
        })
        with self.assertRaises(
                exceptions.UnsupportedAMQPFieldException) as raised:
            properties.encode()
        for text in (str(raised.exception), repr(raised.exception)):
            self.assertNotIn('s3cr3t', text)
            self.assertIn("<class 'set'>", text)

    def test_channel_error_repr(self):
        self.assertEqual(
            repr(exceptions.ChannelError()),
            'ChannelError: An unspecified error occurred with the Channel')

    def test_short_string_too_long_repr(self):
        self.assertEqual(
            repr(exceptions.ShortStringTooLong('toolong')),
            'ShortStringTooLong: AMQP Short String can contain up to 255 bytes: toolong'
        )

    def test_unencodable_decimal_error_repr(self):
        self.assertEqual(
            repr(exceptions.UnencodableDecimalError(decimal.Decimal('NaN'))),
            'UnencodableDecimalError: decimal.Decimal value has no AMQP decimal '
            'representation: NaN')

    def test_unencodable_float_error_repr(self):
        self.assertEqual(
            repr(exceptions.UnencodableFloatError(float('nan'))),
            'UnencodableFloatError: float value is not finite, which RabbitMQ '
            'cannot decode, or is a pika.data.Float beyond single precision: nan'
        )

    def test_unencodable_integer_error_names_an_int_subclass_by_its_stored_value(
            self):

        class Lying(int):

            def __int__(self):
                raise AssertionError('__int__ must not be called')

        self.assertEqual(
            str(exceptions.UnencodableIntegerError(Lying(300))),
            'integer value is outside the range of its AMQP field-table type: '
            'Lying(300)')

    def test_unencodable_integer_error_repr(self):
        self.assertEqual(
            repr(exceptions.UnencodableIntegerError(128)),
            'UnencodableIntegerError: integer value is outside the range of '
            'its AMQP field-table type: 128')

    def test_unencodable_long_error_repr(self):
        self.assertEqual(
            repr(exceptions.UnencodableLongError(2**63)),
            'UnencodableLongError: integer value has no AMQP field-table '
            'representation (outside signed 64-bit): 9223372036854775808')

    def test_unencodable_long_error_text_summarizes_a_huge_int(self):
        # Past 4300 digits, str(int) raises ValueError on every patched Python (CVE-2020-10735).
        error = exceptions.UnencodableLongError(10**5000)
        self.assertEqual(
            str(error), 'integer value has no AMQP field-table representation '
            '(outside signed 64-bit): an int of 16610 bits')
        self.assertEqual(repr(error), f'UnencodableLongError: {error}')

    def test_encode_error_text_survives_missing_args(self):
        for error, text in (
            (exceptions.ShortStringTooLong(),
             'AMQP Short String can contain up to 255 bytes'),
            (exceptions.UnsupportedAMQPFieldException(),
             'Unsupported field kind'),
            (exceptions.UnsupportedAMQPFieldException([b'\x05Bearer s3cr3t']),
             'Unsupported field kind'),
        ):
            with self.subTest(args=error.args):
                self.assertEqual(str(error), text)
                self.assertEqual(repr(error), f'{type(error).__name__}: {text}')

    def test_encode_error_text_shows_an_int_whole_or_summarizes_it(self):
        for value in (10**300 - 1, -(10**300 - 1)):
            with self.subTest(sign=value > 0):
                self.assertTrue(
                    str(exceptions.UnencodableLongError(value)).endswith(
                        str(value)))
        self.assertTrue(
            str(exceptions.UnencodableLongError(
                10**300)).endswith('an int of 997 bits'))
        self.assertTrue(
            str(exceptions.ShortStringTooLong('x' * 301)).endswith('x' * 300 +
                                                                   '...'))

    def test_encode_error_text_survives_a_value_too_large_to_print(self):

        class Unprintable:

            def __str__(self):
                raise ValueError('Exceeds the limit (4300 digits)')

        error = exceptions.UnencodableDecimalError(Unprintable())
        self.assertTrue(str(error).endswith('a Unprintable too large to print'))
        self.assertEqual(repr(error), f'UnencodableDecimalError: {error}')

    def test_unencodable_value_text_is_bounded(self):
        for error in (
                exceptions.UnencodableDecimalError(
                    decimal.Decimal((0, (1,) * 100000, 0))),
                exceptions.ShortStringTooLong(b'x' * 100000),
        ):
            with self.subTest(type(error).__name__):
                self.assertLess(len(str(error)), 400)
                self.assertEqual(repr(error),
                                 f'{type(error).__name__}: {error}')

    def test_unencodable_timestamp_error_repr(self):
        value = datetime.datetime(1969, 12, 31, tzinfo=datetime.timezone.utc)
        self.assertEqual(
            repr(exceptions.UnencodableTimestampError(value)),
            'UnencodableTimestampError: datetime value has no AMQP timestamp '
            'representation (before the Unix epoch): '
            '1969-12-31 00:00:00+00:00')

    def test_duplicate_get_ok_callback_repr(self):
        self.assertEqual(
            repr(exceptions.DuplicateGetOkCallback()),
            'DuplicateGetOkCallback: basic_get can only be called again after the callback for '
            'the previous basic_get is executed')


class ConnectorPhaseErrorTests(unittest.TestCase):

    def test_socket_connect_error_host_port(self):
        inner = OSError('Connection refused')
        exc = connection_workflow.AMQPConnectorSocketConnectError(
            inner, host='rabbit.local', port=5672)
        self.assertEqual(exc.host, 'rabbit.local')
        self.assertEqual(exc.port, 5672)
        self.assertEqual(exc.exception, inner)
        self.assertIn("host='rabbit.local'", repr(exc))
        self.assertIn('port=5672', repr(exc))

    def test_socket_connect_error_no_host_port(self):
        inner = OSError('Connection refused')
        exc = connection_workflow.AMQPConnectorSocketConnectError(inner)
        self.assertIsNone(exc.host)
        self.assertIsNone(exc.port)
        self.assertNotIn('host=', repr(exc))

    def test_transport_setup_error_host_port(self):
        inner = Exception('SSL failed')
        exc = connection_workflow.AMQPConnectorTransportSetupError(
            inner, host='10.0.0.1', port=5671)
        self.assertEqual(exc.host, '10.0.0.1')
        self.assertEqual(exc.port, 5671)

    def test_amqp_handshake_error_host_port(self):
        inner = Exception('auth failed')
        exc = connection_workflow.AMQPConnectorAMQPHandshakeError(inner,
                                                                  host='broker',
                                                                  port=5672)
        self.assertEqual(exc.host, 'broker')
        self.assertEqual(exc.port, 5672)
