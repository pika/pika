"""Pika specific exceptions."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Sequence

from pika._utils import override

if TYPE_CHECKING:
    from typing import Protocol

    from pika import spec

    class ReturnedMessageLike(Protocol):
        """
        Structural type for a message returned by the broker via Basic.Return.

        Describes what a reader of `UnroutableError.messages` or `NackError.messages` can rely on.
        Two unrelated classes carry these messages: `blocking_connection.ReturnedMessage` and
        `twisted_connection.ReceivedMessage`, which adds a `channel` field. Neither can be named
        here without an import cycle, so the exceptions accept either shape.

        The exceptions themselves read only `len(messages)`; the members below are what their
        callers go on to use.

        The members are read-only because `ReceivedMessage` is a `namedtuple`.

        Declared under `TYPE_CHECKING`, so it is available to annotations but not importable at
        runtime. Import it inside a `TYPE_CHECKING` block, which `from __future__ import
        annotations` or a quoted annotation makes usable.
        """

        @property
        def method(self) -> spec.Basic.Return:
            ...

        @property
        def properties(self) -> spec.BasicProperties:
            ...

        @property
        def body(self) -> bytes:
            ...


class AMQPError(Exception):

    @override
    def __repr__(self) -> str:
        return f'{self.__class__.__name__}: An unspecified AMQP error has occurred; {self.args}'


class AMQPConnectionError(AMQPError):

    @override
    def __init__(self,
                 *args,
                 host: str | None = None,
                 port: int | None = None) -> None:
        super().__init__(*args)
        self.host = host
        self.port = port

    def _host_port_suffix(self) -> str:
        """Return a ` (host=..., port=...)` repr suffix, or '' when unset."""
        if self.host is not None:
            return f' (host={self.host!r}, port={self.port})'
        return ''

    @override
    def __repr__(self) -> str:
        if len(self.args) == 2:
            base = f'{self.__class__.__name__}: ({self.args[0]}) {self.args[1]}'
        else:
            base = f'{self.__class__.__name__}: {self.args}'
        return f'{base}{self._host_port_suffix()}'


class ConnectionOpenAborted(AMQPConnectionError):
    """Client closed connection while opening."""


class StreamLostError(AMQPConnectionError):
    """Stream (TCP) connection lost."""


class IncompatibleProtocolError(AMQPConnectionError):

    @override
    def __repr__(self) -> str:
        return (
            f'{self.__class__.__name__}: The protocol returned by the server is not supported: {self.args}'
            f'{self._host_port_suffix()}')


class AuthenticationError(AMQPConnectionError):

    @override
    def __repr__(self) -> str:
        if len(self.args) < 1:
            return super().__repr__()
        return (
            f'{self.__class__.__name__}: Server and client could not negotiate use of the {self.args[0]} '
            f'authentication mechanism{self._host_port_suffix()}')


class ProbableAuthenticationError(AMQPConnectionError):

    @override
    def __repr__(self) -> str:
        return (
            f'{self.__class__.__name__}: Client was disconnected at a connection stage indicating a '
            f'probable authentication error: {self.args}{self._host_port_suffix()}'
        )


class ProbableAccessDeniedError(AMQPConnectionError):

    @override
    def __repr__(self) -> str:
        return (
            f'{self.__class__.__name__}: Client was disconnected at a connection stage indicating a '
            f'probable denial of access to the specified virtual host: {self.args}'
            f'{self._host_port_suffix()}')


class NoFreeChannels(AMQPConnectionError):
    """No channel number is free within the negotiated `channel_max`; the connection stays open."""

    @override
    def __init__(self,
                 *args,
                 host: str | None = None,
                 port: int | None = None) -> None:
        super().__init__(*(args or
                           ('The connection has run out of free channels',)),
                         host=host,
                         port=port)

    @override
    def __repr__(self) -> str:
        detail = self.args[0] if len(self.args) == 1 else self.args
        return f'{self.__class__.__name__}: {detail}{self._host_port_suffix()}'


class ConnectionWrongStateError(AMQPConnectionError):
    """Connection is in wrong state for the requested operation."""

    @override
    def __repr__(self) -> str:
        if self.args:
            return super().__repr__()
        return (
            f'{self.__class__.__name__}: The connection is in wrong state for the requested '
            f'operation.{self._host_port_suffix()}')


class ConnectionClosed(AMQPConnectionError):

    def __init__(self,
                 reply_code: int,
                 reply_text: str | bytes,
                 host: str | None = None,
                 port: int | None = None) -> None:
        """

        :param reply_code: reply-code that was used in user's or broker's
            `Connection.Close` method. NEW in v1.0.0
        :param reply_text: reply-text that was used in user's or broker's
            `Connection.Close` method. Human-readable string corresponding to
            `reply_code`. A broker may send text that is not valid UTF-8, in
            which case it arrives as bytes and undecodable characters are
            replaced. NEW in v1.0.0
        :param host: hostname or IP of the broker
        :param port: port of the broker
        """
        if isinstance(reply_text, bytes):
            # `str(bytes)` would yield the repr, b-prefix and escapes
            # included, mangling the very text needed to diagnose the close.
            reply_text = reply_text.decode('utf-8', errors='replace')

        super().__init__(int(reply_code), str(reply_text), host=host, port=port)

    @override
    def __repr__(self) -> str:
        return (
            f'{self.__class__.__name__}: ({self.reply_code}) {self.reply_text!r}'
            f'{self._host_port_suffix()}')

    @property
    def reply_code(self) -> int:
        """NEW in v1.0.0."""
        return int(self.args[0])

    @property
    def reply_text(self) -> str:
        """NEW in v1.0.0."""
        return str(self.args[1])


class ConnectionClosedByBroker(ConnectionClosed):
    """Connection.Close from broker."""


class ConnectionClosedByClient(ConnectionClosed):
    """Connection was closed at request of Pika client."""


class ConnectionBlockedTimeout(AMQPConnectionError):
    """RabbitMQ-specific: timed out waiting for connection.unblocked."""


class AMQPHeartbeatTimeout(AMQPConnectionError):
    """Connection was dropped as result of heartbeat timeout."""


class AMQPChannelError(AMQPError):

    @override
    def __repr__(self) -> str:
        return f'{self.__class__.__name__}: {self.args!r}'


class ChannelWrongStateError(AMQPChannelError):
    """Channel is in wrong state for the requested operation."""


class ChannelClosed(AMQPChannelError):
    """The channel closed by client or by broker."""

    def __init__(self, reply_code: int, reply_text: str) -> None:
        """

        :param reply_code: reply-code that was used in user's or broker's
            `Channel.Close` method. One of the AMQP-defined Channel Errors.
            NEW in v1.0.0
        :param reply_text: reply-text that was used in user's or broker's
            `Channel.Close` method. Human-readable string corresponding to
            `reply_code`;
            NEW in v1.0.0

        """
        super().__init__(int(reply_code), str(reply_text))

    @override
    def __repr__(self) -> str:
        return f'{self.__class__.__name__}: ({self.reply_code}) {self.reply_text!r}'

    @property
    def reply_code(self) -> int:
        """NEW in v1.0.0."""
        return int(self.args[0])

    @property
    def reply_text(self) -> str:
        """NEW in v1.0.0."""
        return str(self.args[1])


class ChannelClosedByBroker(ChannelClosed):
    """
    `Channel.Close` from broker; may be passed as reason to channel's on-closed callback of non-
    blocking connection adapters or raised by `BlockingConnection`.

    NEW in v1.0.0
    """


class ChannelClosedByClient(ChannelClosed):
    """
    Channel closed by client upon receipt of `Channel.CloseOk`; may be passed as reason to channel's
    on-closed callback of non-blocking connection adapters, but not raised by `BlockingConnection`.

    NEW in v1.0.0
    """


class DuplicateConsumerTag(AMQPChannelError):

    @override
    def __repr__(self) -> str:
        if len(self.args) < 1:
            return super().__repr__()
        return (
            f'{self.__class__.__name__}: The consumer tag specified already exists for this '
            f'channel: {self.args[0]}')


class ConsumerCancelled(AMQPChannelError):

    @override
    def __repr__(self) -> str:
        return f'{self.__class__.__name__}: Server cancelled consumer'


class UnroutableError(AMQPChannelError):
    """
    Exception containing one or more unroutable messages returned by broker via Basic.Return.

    Used by BlockingChannel.

    In publisher-acknowledgements mode, this is raised upon receipt of Basic.Ack from broker; in the
    event of Basic.Nack from broker, `NackError` is raised instead
    """

    def __init__(self, messages: Sequence[ReturnedMessageLike]) -> None:
        """
        :param messages: Sequence of returned unroutable messages
        """
        super().__init__(f'{len(messages)} unroutable message(s) returned')

        # `Sequence[Any]` rather than the protocol so that existing code
        # annotating these against the concrete `ReturnedMessage` keeps checking.
        # A protocol is not assignable to the nominal class it describes.
        self.messages: Sequence[Any] = messages

    @override
    def __repr__(self) -> str:
        return f'{self.__class__.__name__}: {len(self.messages)} unroutable messages returned by broker'


class NackError(AMQPChannelError):
    """
    This exception is raised when a message published in publisher-acknowledgements mode is Nack'ed
    by the broker.

    Used by BlockingChannel.
    """

    def __init__(self, messages: Sequence[ReturnedMessageLike]) -> None:
        """
        :param messages: Sequence of returned unroutable messages
        """
        super().__init__(f'{len(messages)} message(s) NACKed')

        # See the note in `UnroutableError.__init__`.
        self.messages: Sequence[Any] = messages

    @override
    def __repr__(self) -> str:
        return f'{self.__class__.__name__}: {len(self.messages)} unroutable messages returned by broker'


class InvalidChannelNumber(AMQPError):

    @override
    def __repr__(self) -> str:
        if len(self.args) < 1:
            return super().__repr__()
        return f'{self.__class__.__name__}: An invalid channel number has been specified: {self.args[0]}'


class ProtocolSyntaxError(AMQPError):

    @override
    def __repr__(self) -> str:
        return f'{self.__class__.__name__}: An unspecified protocol syntax error occurred'


class UnexpectedFrameError(ProtocolSyntaxError):

    @override
    def __repr__(self) -> str:
        if len(self.args) < 1:
            return super().__repr__()
        return f'{self.__class__.__name__}: Received a frame out of sequence: {self.args[0]!r}'


class ProtocolVersionMismatch(ProtocolSyntaxError):

    @override
    def __repr__(self) -> str:
        if len(self.args) < 2:
            return super().__repr__()
        return f'{self.__class__.__name__}: Protocol versions did not match: {self.args[0]!r} vs {self.args[1]!r}'


class FrameTooLargeError(AMQPConnectionError):
    """An inbound frame declared a payload above the connection's frame limit."""

    @override
    def __repr__(self) -> str:
        if len(self.args) < 2:
            return super().__repr__()
        return (
            f'{self.__class__.__name__}: Received a frame with a {self.args[0]}-byte payload, above '
            f'the limit of {self.args[1]} bytes{self._host_port_suffix()}')


class MessageBodyTooLargeError(AMQPConnectionError):
    """An inbound message declared a body above ``max_inbound_message_body_size``."""

    @override
    def __repr__(self) -> str:
        if len(self.args) < 2:
            return super().__repr__()
        return (
            f'{self.__class__.__name__}: Received a message with a {self.args[0]}-byte body, '
            f'above the max_inbound_message_body_size of {self.args[1]} bytes'
            f'{self._host_port_suffix()}')


class BodyTooLongError(ProtocolSyntaxError):

    @override
    def __repr__(self) -> str:
        if len(self.args) < 2:
            return super().__repr__()
        return (
            f'{self.__class__.__name__}: Received too many bytes for a message delivery: '
            f'Received {self.args[0]}, expected {self.args[1]}')


class InvalidFrameError(ProtocolSyntaxError):

    @override
    def __repr__(self) -> str:
        if len(self.args) < 1:
            return super().__repr__()
        return f'{self.__class__.__name__}: Invalid frame received: {self.args[0]!r}'


class InvalidFieldTypeException(ProtocolSyntaxError):

    @override
    def __repr__(self) -> str:
        if len(self.args) < 1:
            return super().__repr__()
        return f'{self.__class__.__name__}: Unsupported field kind {self.args[0]}'


class UnsupportedAMQPFieldException(ProtocolSyntaxError):

    # args[0] holds the frame pieces encoded so far, which may carry other headers' values (#1909).
    @override
    def __str__(self) -> str:
        if len(self.args) < 2:
            return 'Unsupported field kind'
        return f'Unsupported field kind {type(self.args[1])}'

    @override
    def __repr__(self) -> str:
        return f'{self.__class__.__name__}: {self}'


class MethodNotImplemented(AMQPError):
    pass


class ChannelError(Exception):

    @override
    def __repr__(self) -> str:
        return f'{self.__class__.__name__}: An unspecified error occurred with the Channel'


class ReentrancyError(Exception):
    """
    The requested operation would result in unsupported recursion or reentrancy.

    Used by BlockingConnection/BlockingChannel
    """


class WorkQueueFullError(AMQPConnectionError):
    """
    The work queue stayed full for longer than the configured ``work_queue_put_timeout``.

    Used by Connection/Channel.  Subclasses [`AMQPConnectionError`][pika.exceptions.AMQPConnectionError] because an overflow tears
    the connection down, so applications catching connection loss by base class see it too.
    """


_BOUNDED_INT = 10**300


def _bounded_value(value: Any) -> str:
    """
    Return `str(value)`, cut after 300 characters with an ellipsis.

    An int is never cut: one of more than 300 digits is given as its size in bits, and a value
    too large to print at all by its type. An int subclass, such as a `pika.data` marker, is given
    with its type name, as `ShortInt(40000)`.
    """
    if isinstance(value, int):
        # str() of an int past 4300 digits raises (#1910).
        name = 'int' if type(value) is int else type(value).__name__
        if abs(value) >= _BOUNDED_INT:
            return f'an {name} of {value.bit_length()} bits'
        if type(value) is int:
            return str(value)
        # `int.__index__` reads the stored value, which a subclass's `__int__` cannot change.
        return f'{name}({int.__index__(value)})'
    try:
        text = str(value)
    except ValueError:
        # Under _pydecimal, str() of a Decimal with a huge exponent hits the same limit.
        return f'a {type(value).__name__} too large to print'
    if len(text) > 300:
        text = f'{text[:300]}...'
    # A lone surrogate in the value would make the error text itself
    # unencodable; escape it so the error can always be logged.
    return text.encode('utf-8', 'backslashreplace').decode('utf-8')


class _UnencodableValueError(AMQPError):
    """An error about one value that cannot be encoded; its text bounds the value."""

    _DESCRIPTION = ''

    @override
    def __str__(self) -> str:
        if not self.args:
            return self._DESCRIPTION
        return f'{self._DESCRIPTION}: {_bounded_value(self.args[0])}'

    @override
    def __repr__(self) -> str:
        return f'{self.__class__.__name__}: {self}'


class ShortStringTooLong(_UnencodableValueError):
    _DESCRIPTION = 'AMQP Short String can contain up to 255 bytes'


class UnencodableDecimalError(_UnencodableValueError):
    _DESCRIPTION = 'decimal.Decimal value has no AMQP decimal representation'


class UnencodableFloatError(_UnencodableValueError):
    _DESCRIPTION = (
        'float value is not finite, which RabbitMQ cannot decode, or is a pika.data.Float '
        'beyond single precision')


class UnencodableIntegerError(_UnencodableValueError):
    _DESCRIPTION = 'integer value is outside the range of its AMQP field-table type'


class UnencodableLongError(UnencodableIntegerError):
    _DESCRIPTION = (
        'integer value has no AMQP field-table representation (outside signed 64-bit)'
    )


class UnencodableStringError(_UnencodableValueError):
    _DESCRIPTION = 'string value has no UTF-8 encoding (it contains a lone surrogate)'


class UnencodableTimestampError(_UnencodableValueError):
    _DESCRIPTION = (
        'datetime value has no AMQP timestamp representation (before the Unix epoch)'
    )


class DuplicateGetOkCallback(ChannelError):

    @override
    def __repr__(self) -> str:
        return (
            f'{self.__class__.__name__}: basic_get can only be called again after the callback for '
            'the previous basic_get is executed')
