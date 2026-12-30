"""Core connection objects."""

from __future__ import annotations

import abc
import ast
import collections
import copy
import functools
import logging
import numbers
import platform
import ssl
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    ClassVar,
    Dict,
    Optional,
    Sequence,
    Type,
    TypeVar,
    Union,
    cast,
)
from urllib.parse import parse_qs as url_parse_qs
from urllib.parse import unquote as url_unquote
from urllib.parse import urlparse

import pika._utils
import pika.callback
import pika.channel
import pika.credentials
import pika.heartbeat
from pika import data, exceptions, frame, spec, validators
from pika._utils import override

if TYPE_CHECKING:
    from pika import amqp_object
    from pika.channel import Channel

PRODUCT = 'Pika Python Client Library'

LOGGER = logging.getLogger(__name__)

_FRAME_OVERHEAD = spec.FRAME_HEADER_SIZE + spec.FRAME_END_SIZE


def _str_key(key: Any) -> Any:
    """Return an ASCII bytes field name as str, the form pika's own field names take."""
    if isinstance(key, bytes) and key.isascii():
        return key.decode('ascii')
    return key


class Parameters:
    """Base connection parameters class definition."""

    # Declare slots to protect against accidental assignment of an invalid
    # attribute
    __slots__ = (
        '_blocked_connection_timeout',
        '_channel_max',
        '_client_properties',
        '_connection_attempts',
        '_credentials',
        '_frame_max',
        '_heartbeat',
        '_host',
        '_locale',
        '_max_inbound_message_body_size',
        '_port',
        '_retry_delay',
        '_socket_timeout',
        '_ssl_options',
        '_stack_timeout',
        '_tcp_options',
        '_virtual_host',
    )

    DEFAULT_USERNAME = 'guest'
    DEFAULT_PASSWORD = 'guest'

    DEFAULT_BLOCKED_CONNECTION_TIMEOUT = None
    DEFAULT_CHANNEL_MAX = pika.channel.MAX_CHANNELS
    DEFAULT_CLIENT_PROPERTIES = None
    DEFAULT_CREDENTIALS = pika.credentials.PlainCredentials(
        DEFAULT_USERNAME, DEFAULT_PASSWORD)
    DEFAULT_CONNECTION_ATTEMPTS = 1
    DEFAULT_FRAME_MAX = spec.FRAME_MAX_SIZE
    DEFAULT_HEARTBEAT_TIMEOUT = None  # None accepts server's proposal
    DEFAULT_HOST = 'localhost'
    DEFAULT_LOCALE = 'en_US'
    DEFAULT_MAX_INBOUND_MESSAGE_BODY_SIZE = 64 * 1024 * 1024
    # RabbitMQ refuses messages above this, whatever its max_message_size says.
    MAX_INBOUND_MESSAGE_BODY_SIZE_LIMIT = 512 * 1024 * 1024
    DEFAULT_PORT = 5672
    DEFAULT_RETRY_DELAY = 2.0
    DEFAULT_SOCKET_TIMEOUT = 10.0  # socket.connect() timeout
    DEFAULT_STACK_TIMEOUT = 15.0  # full-stack TCP/[SSl]/AMQP bring-up timeout
    DEFAULT_SSL = False
    DEFAULT_SSL_OPTIONS = None
    DEFAULT_SSL_PORT = 5671
    DEFAULT_VIRTUAL_HOST = '/'
    DEFAULT_TCP_OPTIONS = None

    def __init__(self) -> None:
        # If not None, blocked_connection_timeout is the timeout, in seconds,
        # for the connection to remain blocked; if the timeout expires, the
        # connection will be torn down, triggering the connection's
        # on_close_callback
        self._blocked_connection_timeout: float | None = None
        self._channel_max: int = 0
        self._client_properties: dict[str, Any] | None = None
        self._connection_attempts: int = 0
        self._credentials: (
            pika.credentials.PlainCredentials |
            pika.credentials.ExternalCredentials) = self.DEFAULT_CREDENTIALS
        self._frame_max: int = 0
        self._heartbeat: int | Callable[[Connection, float], int] | None = None
        self._host: str = ''
        self._locale: str = ''
        self._max_inbound_message_body_size: int = 0
        self._port: int = 0
        self._retry_delay: float = 0.0
        self._socket_timeout: float | None = None
        self._stack_timeout: float | None = None
        self._ssl_options: SSLOptions | None = None
        self._virtual_host: str = ''
        self._tcp_options: dict[str, int] | None = None

        self.blocked_connection_timeout = (
            self.DEFAULT_BLOCKED_CONNECTION_TIMEOUT)
        self.channel_max = self.DEFAULT_CHANNEL_MAX
        self.client_properties = self.DEFAULT_CLIENT_PROPERTIES
        self.connection_attempts = self.DEFAULT_CONNECTION_ATTEMPTS
        self.credentials = self.DEFAULT_CREDENTIALS
        self.frame_max = self.DEFAULT_FRAME_MAX
        self.heartbeat = self.DEFAULT_HEARTBEAT_TIMEOUT
        self.host = self.DEFAULT_HOST
        self.locale = self.DEFAULT_LOCALE
        self.max_inbound_message_body_size = (
            self.DEFAULT_MAX_INBOUND_MESSAGE_BODY_SIZE)
        self.port = self.DEFAULT_PORT
        self.retry_delay = self.DEFAULT_RETRY_DELAY
        self.socket_timeout = self.DEFAULT_SOCKET_TIMEOUT
        self.stack_timeout = self.DEFAULT_STACK_TIMEOUT
        self.ssl_options = self.DEFAULT_SSL_OPTIONS
        self.virtual_host = self.DEFAULT_VIRTUAL_HOST
        self.tcp_options = self.DEFAULT_TCP_OPTIONS

    @override
    def __repr__(self) -> str:
        """Represent the info about the instance."""
        return (
            f'<{self.__class__.__name__} host={self.host} port={self.port} virtual_host={self.virtual_host} ssl={bool(self.ssl_options)}>'
        )

    @override
    def __eq__(self, other) -> bool:
        if isinstance(other, Parameters):
            return self._host == other._host and self._port == other._port
        return NotImplemented

    @override
    def __ne__(self, other) -> bool:
        result = self.__eq__(other)
        if result is not NotImplemented:
            return not result
        return NotImplemented

    @property
    def blocked_connection_timeout(self) -> float | None:
        """
        :returns: blocked connection timeout. Defaults to
            `DEFAULT_BLOCKED_CONNECTION_TIMEOUT`.

        """
        return self._blocked_connection_timeout

    @blocked_connection_timeout.setter
    def blocked_connection_timeout(self, value: float | None) -> None:
        """
        :param value: If not None, blocked_connection_timeout is the timeout, in
            seconds, for the connection to remain blocked; if the timeout
            expires, the connection will be torn down, triggering the
            connection's on_close_callback

        """
        if value is not None:
            if not isinstance(value, numbers.Real):
                raise TypeError('blocked_connection_timeout must be a Real '
                                f'number, but got {value!r}')
            if value < 0 or pika._utils.is_nan(value):
                raise ValueError('blocked_connection_timeout must be >= 0, but '
                                 f'got {value!r}')
        self._blocked_connection_timeout = value

    @property
    def channel_max(self) -> int:
        """
        :returns: max preferred number of channels. Defaults to
            `DEFAULT_CHANNEL_MAX`.

        """
        return self._channel_max

    @channel_max.setter
    def channel_max(self, value: int) -> None:
        """
        :param value: max preferred number of channels, between 1 and
           `channel.MAX_CHANNELS`, inclusive

        """
        if not isinstance(value, numbers.Integral):
            raise TypeError(f'channel_max must be an int, but got {value!r}')
        if value < 1 or value > pika.channel.MAX_CHANNELS:
            raise ValueError(
                f'channel_max must be <= {pika.channel.MAX_CHANNELS} and > 0, but got {value!r}'
            )
        self._channel_max = value

    @property
    def client_properties(self) -> dict[str, Any] | None:
        """
        :returns: client properties used to override the fields in the default
            client properties reported  to RabbitMQ via `Connection.StartOk`
            method. Defaults to `DEFAULT_CLIENT_PROPERTIES`.

        """
        return self._client_properties

    @client_properties.setter
    def client_properties(self, value: dict[str, Any] | None) -> None:
        """
        :param value: None or dict of client properties used to override the
            fields in the default client properties reported to RabbitMQ via
            `Connection.StartOk` method.
        :raises TypeError: if *value* is neither a dict nor None, has a key that is not a str, or
            has a `capabilities` value that is not a dict.
        :raises ValueError: if its tables and arrays nest more than 32 deep.
        :raises AMQPError: if a key or value cannot be encoded, for example
            `UnsupportedAMQPFieldException` for a value with no AMQP field type.
        """
        if not isinstance(value, (
                dict,
                type(None),
        )):
            raise TypeError('client_properties must be dict or None, '
                            f'but got {value!r}')
        if value is not None:
            for key, capabilities in value.items():
                if _str_key(key) == 'capabilities' and not isinstance(
                        capabilities, dict):
                    raise TypeError(
                        'client_properties capabilities must be a dict, '
                        f'but got {capabilities!r}')
        # Fail on assignment rather than on the IOLoop when Connection.StartOk is encoded.
        data.encode_table([], value)
        # Copy the mutable object to avoid accidental side-effects
        self._client_properties = copy.deepcopy(value)

    @property
    def connection_attempts(self) -> int:
        """
        :returns: number of socket connection attempts. Defaults to
            `DEFAULT_CONNECTION_ATTEMPTS`. See also `retry_delay`.

        """
        return self._connection_attempts

    @connection_attempts.setter
    def connection_attempts(self, value: int) -> None:
        """
        :param value: number of socket connection attempts of at least 1.
            See also `retry_delay`.

        """
        if not isinstance(value, numbers.Integral):
            raise TypeError('connection_attempts must be an int')
        if value < 1:
            raise ValueError(
                f'connection_attempts must be > 0, but got {value!r}')
        self._connection_attempts = value

    @property
    def credentials(
        self
    ) -> (pika.credentials.PlainCredentials |
          pika.credentials.ExternalCredentials):
        """
        One of the classes from `pika.credentials.VALID_TYPES`.

        Defaults to `DEFAULT_CREDENTIALS`.
        """
        return self._credentials

    @credentials.setter
    def credentials(
        self, value: (pika.credentials.PlainCredentials |
                      pika.credentials.ExternalCredentials)
    ) -> None:
        """
        :param value: authentication credential object of one of the classes
            from  `pika.credentials.VALID_TYPES`

        """
        if not isinstance(value, tuple(pika.credentials.VALID_TYPES)):
            raise TypeError(
                f'credentials must be an object of type: {pika.credentials.VALID_TYPES!r}, but '
                f'got {value!r}')
        # Copy the mutable object to avoid accidental side-effects
        self._credentials = copy.deepcopy(value)

    @property
    def frame_max(self) -> int:
        """
        :returns: desired maximum AMQP frame size to use. Defaults to
            `DEFAULT_FRAME_MAX`. An inbound frame larger than the negotiated value closes the
            connection; see
            [`max_inbound_message_body_size`][pika.connection.Parameters.max_inbound_message_body_size].

        """
        return self._frame_max

    @frame_max.setter
    def frame_max(self, value: int) -> None:
        """
        :param value: desired maximum AMQP frame size to use between
            `spec.FRAME_MIN_SIZE` and `spec.FRAME_MAX_SIZE`, inclusive

        """
        if not isinstance(value, numbers.Integral):
            raise TypeError(f'frame_max must be an int, but got {value!r}')
        if value < spec.FRAME_MIN_SIZE:
            raise ValueError(
                f'Min AMQP 0.9.1 Frame Size is {spec.FRAME_MIN_SIZE}, but got {value!r}'
            )
        if value > spec.FRAME_MAX_SIZE:
            raise ValueError(
                f'Max AMQP 0.9.1 Frame Size is {spec.FRAME_MAX_SIZE}, but got {value!r}'
            )
        self._frame_max = value

    @property
    def max_inbound_message_body_size(self) -> int:
        """
        The largest message body, in bytes, accepted from the broker: from 1 to
        `MAX_INBOUND_MESSAGE_BODY_SIZE_LIMIT` (512 MiB), defaulting to
        `DEFAULT_MAX_INBOUND_MESSAGE_BODY_SIZE` (64 MiB).

        A message with a larger body closes the connection with
        `pika.exceptions.MessageBodyTooLargeError`. Every message pika receives is checked,
        including returned messages and `basic_get` replies.

        A content header frame, which carries a message's properties, whose payload is larger than
        this or `spec.FRAME_MAX_SIZE` (128 KiB), whichever is greater, closes the connection with
        `pika.exceptions.FrameTooLargeError`. Any other frame is held to the negotiated
        [`frame_max`][pika.connection.Parameters.frame_max] instead, and to
        `spec.FRAME_MIN_SIZE` before `Connection.Tune` arrives; the limit is on the payload, 8
        bytes less than the frame.

        :returns: the limit in bytes
        """
        return self._max_inbound_message_body_size

    @max_inbound_message_body_size.setter
    def max_inbound_message_body_size(self, value: int) -> None:
        """
        :param value: the largest message body, in bytes, to accept from the broker, from 1 to
            `MAX_INBOUND_MESSAGE_BODY_SIZE_LIMIT` (512 MiB), inclusive

        """
        if (not isinstance(value, numbers.Integral) or isinstance(value, bool)):
            raise TypeError(
                f'max_inbound_message_body_size must be an int, but got {value!r}'
            )
        if value < 1 or value > self.MAX_INBOUND_MESSAGE_BODY_SIZE_LIMIT:
            raise ValueError(
                'max_inbound_message_body_size must be from 1 to '
                f'{self.MAX_INBOUND_MESSAGE_BODY_SIZE_LIMIT}, but got {value!r}'
            )
        self._max_inbound_message_body_size = value

    @property
    def heartbeat(self) -> int | Callable[[Connection, float], int] | None:
        """
        :returns: AMQP connection heartbeat timeout value for negotiation during
            connection tuning or callable which is invoked during connection tuning.
            None to accept broker's value. 0 turns heartbeat off. Defaults to
            `DEFAULT_HEARTBEAT_TIMEOUT`.

        """
        return self._heartbeat

    @heartbeat.setter
    def heartbeat(
            self,
            value: int | Callable[[Connection, float], int] | None) -> None:
        """
        :param value: Controls AMQP heartbeat timeout negotiation
            during connection tuning. An integer value always overrides the value
            proposed by broker. Use 0 to deactivate heartbeats and None to always
            accept the broker's proposal. If a callable is given, it will be called
            with the connection instance and the heartbeat timeout proposed by broker
            as its arguments. The callback should return a non-negative integer that
            will be used to override the broker's proposal.
        """
        if value is not None:
            if not isinstance(value, numbers.Integral) and not callable(value):
                raise TypeError(
                    f'heartbeat must be an int or a callable function, but got {value!r}'
                )
            if not callable(value) and value < 0:
                raise ValueError(f'heartbeat must >= 0, but got {value!r}')
        self._heartbeat = value  # pyright: ignore[reportAttributeAccessIssue]

    @property
    def host(self) -> str:
        """
        :returns: hostname or ip address of broker. Defaults to `DEFAULT_HOST`.

        """
        return self._host

    @host.setter
    def host(self, value: str) -> None:
        """
        :param value: hostname or ip address of broker

        """
        validators.require_string(value, 'host')
        self._host = value

    @property
    def locale(self) -> str:
        """
        :returns: locale value to pass to broker; e.g., 'en_US'. Defaults to
            `DEFAULT_LOCALE`.

        """
        return self._locale

    @locale.setter
    def locale(self, value: str) -> None:
        """
        :param value: locale value to pass to broker; e.g., "en_US"

        """
        validators.require_string(value, 'locale')
        self._locale = value

    @property
    def port(self) -> int:
        """
        :returns: port number of broker's listening socket. Defaults to
            `DEFAULT_PORT`.

        """
        return self._port

    @port.setter
    def port(self, value: int) -> None:
        """
        :param value: port number of broker's listening socket

        """
        # bool subclasses int; port=True would silently become 1
        if isinstance(value, bool):
            raise TypeError(f'port must be an int, not bool, but got {value!r}')
        try:
            self._port = int(value)
        except (TypeError, ValueError):
            raise TypeError(f'port must be an int, but got {value!r}')

    @property
    def retry_delay(self) -> float:
        """
        :returns: interval between socket connection attempts; see also
            `connection_attempts`. Defaults to `DEFAULT_RETRY_DELAY`.

        """
        return self._retry_delay

    @retry_delay.setter
    def retry_delay(self, value: float) -> None:
        """
        :param value: interval between socket connection attempts;
            see also `connection_attempts`.
        :raises ValueError: if *value* is NaN.

        """
        if not isinstance(value, numbers.Real):
            raise TypeError(
                f'retry_delay must be a float or int, but got {value!r}')
        if pika._utils.is_nan(value):
            raise ValueError(f'retry_delay must not be NaN, but got {value!r}')
        self._retry_delay = value

    @property
    def socket_timeout(self) -> float | None:
        """
        :returns: socket connect timeout in seconds. Defaults to
            `DEFAULT_SOCKET_TIMEOUT`. The value None disables this timeout.

        """
        return self._socket_timeout

    @socket_timeout.setter
    def socket_timeout(self, value: float | None) -> None:
        """
        :param value: positive socket connect timeout in
            seconds. None to disable this timeout.

        """
        if value is not None:
            # bool subclasses numbers.Real; True would silently become 1.0s
            if isinstance(value, bool) or not isinstance(value, numbers.Real):
                raise TypeError('socket_timeout must be a float or int, '
                                f'but got {value!r}')
            if value <= 0 or pika._utils.is_nan(value):
                raise ValueError(
                    f'socket_timeout must be > 0, but got {value!r}')
            value = float(value)

        self._socket_timeout = value

    @property
    def stack_timeout(self) -> float | None:
        """
        :returns: full protocol stack TCP/[SSL]/AMQP bring-up timeout in
            seconds. Defaults to `DEFAULT_STACK_TIMEOUT`. The value None
            disables this timeout.

        """
        return self._stack_timeout

    @stack_timeout.setter
    def stack_timeout(self, value: float | None) -> None:
        """
        :param value: positive full protocol stack
            TCP/[SSL]/AMQP bring-up timeout in seconds. It's recommended to set
            this value higher than `socket_timeout`. None to disable this
            timeout.

        """
        if value is not None:
            # bool subclasses numbers.Real; True would silently become 1.0s
            if isinstance(value, bool) or not isinstance(value, numbers.Real):
                raise TypeError('stack_timeout must be a float or int, '
                                f'but got {value!r}')
            if value <= 0 or pika._utils.is_nan(value):
                raise ValueError(
                    f'stack_timeout must be > 0, but got {value!r}')
            value = float(value)

        self._stack_timeout = value

    @property
    def ssl_options(self) -> SSLOptions | None:
        """
        :returns: None for plaintext or `pika.SSLOptions` instance for SSL/TLS.
        """
        return self._ssl_options

    @ssl_options.setter
    def ssl_options(self, value: SSLOptions | None) -> None:
        """
        :param value: None for plaintext or
            `pika.SSLOptions` instance for SSL/TLS. Defaults to None.

        """
        if not isinstance(value, (SSLOptions, type(None))):
            raise TypeError(
                f'ssl_options must be None or SSLOptions but got {value!r}')
        self._ssl_options = value

    @property
    def virtual_host(self) -> str:
        """
        :returns: rabbitmq virtual host name. Defaults to
            `DEFAULT_VIRTUAL_HOST`.

        """
        return self._virtual_host

    @virtual_host.setter
    def virtual_host(self, value: str) -> None:
        """
        :param value: rabbitmq virtual host name

        """
        validators.require_string(value, 'virtual_host')
        self._virtual_host = value

    @property
    def tcp_options(self) -> dict[str, int] | None:
        """
        :returns: None or a dict of options to pass to the underlying socket
        """
        return self._tcp_options

    @tcp_options.setter
    def tcp_options(self, value: dict[str, int] | None) -> None:
        """
        :param value: None or a dict of options to pass to the underlying
            socket. Currently supported are TCP_KEEPIDLE, TCP_KEEPINTVL, TCP_KEEPCNT
            and TCP_USER_TIMEOUT. Availability of these may depend on your platform.
        """
        if not isinstance(value, (dict, type(None))):
            raise TypeError(
                f'tcp_options must be a dict or None, but got {value!r}')
        self._tcp_options = value


class ConnectionParameters(Parameters):
    """Connection parameters object that is passed into the connection adapter upon construction."""

    # Protect against accidental assignment of an invalid attribute
    __slots__ = ()

    class _DEFAULT:
        """Designates default parameter value; internal use."""

        ...  # noqa: PIE790, PYI013

    T = TypeVar('T')
    DefaultT = Union[T, Type[_DEFAULT]]

    def __init__(self,
                 host: DefaultT[str] = _DEFAULT,
                 port: DefaultT[int] = _DEFAULT,
                 virtual_host: DefaultT[str] = _DEFAULT,
                 credentials: DefaultT[(
                     pika.credentials.PlainCredentials |
                     pika.credentials.ExternalCredentials)] = _DEFAULT,
                 channel_max: DefaultT[int] = _DEFAULT,
                 frame_max: DefaultT[int] = _DEFAULT,
                 heartbeat: DefaultT[int | Callable[[Connection, float], int] |
                                     None] = _DEFAULT,
                 ssl_options: DefaultT[SSLOptions | None] = _DEFAULT,
                 connection_attempts: DefaultT[int] = _DEFAULT,
                 retry_delay: DefaultT[float] = _DEFAULT,
                 socket_timeout: DefaultT[float | None] = _DEFAULT,
                 stack_timeout: DefaultT[float | None] = _DEFAULT,
                 locale: DefaultT[str] = _DEFAULT,
                 blocked_connection_timeout: DefaultT[float | None] = _DEFAULT,
                 client_properties: DefaultT[dict[str, Any] | None] = _DEFAULT,
                 tcp_options: DefaultT[dict[str, Any] | None] = _DEFAULT,
                 max_inbound_message_body_size: DefaultT[int] = _DEFAULT,
                 **kwargs: Any) -> None:
        """
        Create a new ConnectionParameters instance.

        See `Parameters` for default values.

        :param host: Hostname or IP Address to connect to
        :param port: TCP port to connect to
        :param virtual_host: RabbitMQ virtual host to use
        :param credentials: auth credentials
        :param channel_max: Maximum number of channels to allow
        :param frame_max: The maximum byte size for an AMQP frame
        :param heartbeat: Controls AMQP heartbeat timeout negotiation
            during connection tuning. An integer value always overrides the value
            proposed by broker. Use 0 to deactivate heartbeats and None to always
            accept the broker's proposal. If a callable is given, it will be called
            with the connection instance and the heartbeat timeout proposed by broker
            as its arguments. The callback should return a non-negative integer that
            will be used to override the broker's proposal.
        :param ssl_options: None for plaintext or
            `pika.SSLOptions` instance for SSL/TLS. Defaults to None.
        :param connection_attempts: Maximum number of retry attempts
        :param retry_delay: Time to wait in seconds, before the next
        :param socket_timeout: Positive socket connect timeout in
            seconds.
        :param stack_timeout: Positive full protocol stack
            (TCP/[SSL]/AMQP) bring-up timeout in seconds. It's recommended to
            set this value higher than `socket_timeout`.
        :param locale: Set the locale value
        :param blocked_connection_timeout: If not None,
            the value is a non-negative timeout, in seconds, for the
            connection to remain blocked (triggered by Connection.Blocked from
            broker); if the timeout expires before connection becomes unblocked,
            the connection will be torn down, triggering the adapter-specific
            mechanism for informing client app about the closed connection:
            passing `ConnectionBlockedTimeout` exception to on_close_callback
            in asynchronous adapters or raising it in `BlockingConnection`.
        :param client_properties: None or dict of client properties used to
            override the fields in the default client properties reported to
            RabbitMQ via `Connection.StartOk` method. A `capabilities` dict adds
            flags to pika's own, which keep their values.
        :param tcp_options: None or a dict of TCP options to set for socket
        :param max_inbound_message_body_size: The largest message body, in bytes, to accept
            from the broker, from 1 to 512 MiB; see
            [`Parameters.max_inbound_message_body_size`][pika.connection.Parameters.max_inbound_message_body_size]
        """
        super().__init__()

        if blocked_connection_timeout is not self._DEFAULT:
            self.blocked_connection_timeout = cast(Optional[float],
                                                   blocked_connection_timeout)

        if channel_max is not self._DEFAULT:
            self.channel_max = cast(int, channel_max)

        if client_properties is not self._DEFAULT:
            self.client_properties = cast(Optional[Dict[str, Any]],
                                          client_properties)

        if connection_attempts is not self._DEFAULT:
            self.connection_attempts = cast(int, connection_attempts)

        if credentials is not self._DEFAULT:
            self.credentials = cast(
                Union[pika.credentials.PlainCredentials,
                      pika.credentials.ExternalCredentials], credentials)

        if frame_max is not self._DEFAULT:
            self.frame_max = cast(int, frame_max)

        if heartbeat is not self._DEFAULT:
            self.heartbeat = cast(
                Optional[Union[int, Callable[[Connection, float], int]]],
                heartbeat)

        if host is not self._DEFAULT:
            self.host = cast(str, host)

        if locale is not self._DEFAULT:
            self.locale = cast(str, locale)

        if retry_delay is not self._DEFAULT:
            self.retry_delay = cast(float, retry_delay)

        if socket_timeout is not self._DEFAULT:
            self.socket_timeout = cast(Optional[float], socket_timeout)

        if stack_timeout is not self._DEFAULT:
            self.stack_timeout = cast(Optional[float], stack_timeout)

        if ssl_options is not self._DEFAULT:
            self.ssl_options = cast(Optional[SSLOptions], ssl_options)

        # Set port after SSL status is known
        if port is not self._DEFAULT:
            self.port = cast(int, port)
        else:
            self.port = self.DEFAULT_SSL_PORT if self.ssl_options else self.DEFAULT_PORT

        if virtual_host is not self._DEFAULT:
            self.virtual_host = cast(str, virtual_host)

        if tcp_options is not self._DEFAULT:
            self.tcp_options = cast(Optional[Dict[str, Any]], tcp_options)

        if max_inbound_message_body_size is not self._DEFAULT:
            self.max_inbound_message_body_size = cast(
                int, max_inbound_message_body_size)

        if kwargs:
            raise TypeError(f'unexpected kwargs: {kwargs!r}')


class URLParameters(Parameters):
    """Connect to RabbitMQ via an AMQP URL in the format::

         amqp://username:password@host:port/<virtual_host>[?query-string]

    The password may be omitted, as `amqp://username@host`, and the default is
    used for it.

    Ensure that the virtual host is URI encoded when specified. For example if
    you are using the default "/" virtual host, the value should be `%2f`.

    See `Parameters` for default values.

    Valid query string values are:

        - channel_max:
            Override the default maximum channel count value
        - client_properties:
            dict of client properties used to override the fields in the default
            client properties reported to RabbitMQ via `Connection.StartOk`
            method. A `capabilities` dict adds flags to pika's own, which keep
            their values.
        - connection_attempts:
            Specify how many times pika should try and reconnect before it gives up
        - frame_max:
            Override the default maximum frame size for communication
        - heartbeat:
            Desired connection heartbeat timeout for negotiation. If not present
            the broker's value is accepted. 0 turns heartbeat off.
        - locale:
            Override the default `en_US` locale value
        - max_inbound_message_body_size:
            The largest message body, in bytes, to accept from the broker
        - ssl_options:
            None for plaintext; for SSL: dict of public ssl context-related
            arguments that may be passed to `ssl.SSLSocket` as kwargs,
            except `sock`, `server_side`,`do_handshake_on_connect`, `family`,
            `type`, `proto`, `fileno`.
        - retry_delay:
            The number of seconds to sleep before attempting to connect on
            connection failure.
        - socket_timeout:
            Socket connect timeout value in seconds (float or int)
        - stack_timeout:
            Positive full protocol stack (TCP/[SSL]/AMQP) bring-up timeout in
            seconds. It's recommended to set this value higher than
            `socket_timeout`.
        - blocked_connection_timeout:
            Set the timeout, in seconds, that the connection may remain blocked
            (triggered by Connection.Blocked from broker); if the timeout
            expires before connection becomes unblocked, the connection will be
            torn down, triggering the connection's on_close_callback
        - tcp_options:
            Set the tcp options for the underlying socket.

    :param url: The AMQP URL to connect to

    """

    # Protect against accidental assignment of an invalid attribute
    __slots__ = ('_all_url_query_values',)

    # The name of the private function for parsing and setting a given URL query
    # arg is constructed by catenating the query arg's name to this prefix
    _SETTER_PREFIX = '_set_url_'

    def __init__(self, url: str) -> None:
        """
        Create a new URLParameters instance.

        :param url: The URL value
        """
        super().__init__()

        self._all_url_query_values = None

        # Handle the Protocol scheme
        if url[0:4].lower() == 'amqp':
            url = 'http' + url[4:]

        parts = urlparse(url)

        if parts.scheme == 'https':
            # Create default context which will get overridden by the
            # ssl_options URL arg, if any
            self.ssl_options = pika.SSLOptions(
                context=ssl.create_default_context())
        elif parts.scheme == 'http':
            self.ssl_options = None
        elif parts.scheme:
            raise ValueError(
                f'Unexpected URL scheme {parts.scheme!r}; supported scheme '
                'values: amqp, amqps')

        if parts.hostname is not None:
            self.host = parts.hostname

        # Take care of port after SSL status is known
        if parts.port is not None:
            self.port = parts.port
        else:
            self.port = (self.DEFAULT_SSL_PORT
                         if self.ssl_options else self.DEFAULT_PORT)

        if parts.username is not None:
            # The password is optional in an AMQP URI (`amqp://user@host` is
            # valid), and `urlparse` reports an absent one as None, not ''.
            if parts.password is None:
                password = self.DEFAULT_PASSWORD
            else:
                password = url_unquote(parts.password)
            self.credentials = pika.credentials.PlainCredentials(
                url_unquote(parts.username), password)

        # Get the Virtual Host
        if len(parts.path) > 1:
            self.virtual_host = url_unquote(parts.path.split('/')[1])

        # Handle query string values, validating and assigning them
        self._all_url_query_values = url_parse_qs(parts.query)

        for name, value in self._all_url_query_values.items():
            try:
                set_value = getattr(self, self._SETTER_PREFIX + name)
            except AttributeError:
                raise ValueError(f'Unknown URL parameter: {name!r}')

            try:
                (single_value,) = value
            except ValueError:
                raise ValueError(
                    f'Expected exactly one value for URL parameter '
                    f'{name}, but got {len(value)} values: {value}')

            set_value(single_value)

    def _set_url_blocked_connection_timeout(self, value: float) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        try:
            blocked_connection_timeout = float(value)
        except ValueError as exc:
            raise ValueError(
                f'Invalid blocked_connection_timeout value {value!r}: {exc!r}')
        self.blocked_connection_timeout = blocked_connection_timeout

    def _set_url_channel_max(self, value: int) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        try:
            channel_max = int(value)
        except ValueError as exc:
            raise ValueError(f'Invalid channel_max value {value!r}: {exc!r}')
        self.channel_max = channel_max

    def _set_url_client_properties(self, value: str) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        self.client_properties = ast.literal_eval(value)

    def _set_url_connection_attempts(self, value: int) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        try:
            connection_attempts = int(value)
        except ValueError as exc:
            raise ValueError(
                f'Invalid connection_attempts value {value!r}: {exc!r}')
        self.connection_attempts = connection_attempts

    def _set_url_frame_max(self, value: int) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        try:
            frame_max = int(value)
        except ValueError as exc:
            raise ValueError(f'Invalid frame_max value {value!r}: {exc!r}')
        self.frame_max = frame_max

    def _set_url_heartbeat(self, value: int) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        try:
            heartbeat_timeout = int(value)
        except ValueError as exc:
            raise ValueError(f'Invalid heartbeat value {value!r}: {exc!r}')
        self.heartbeat = heartbeat_timeout

    def _set_url_locale(self, value: str) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        self.locale = value

    def _set_url_max_inbound_message_body_size(self, value: str) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        try:
            size = int(value)
        except ValueError as exc:
            raise ValueError(
                f'Invalid max_inbound_message_body_size value {value!r}: {exc!r}'
            )
        self.max_inbound_message_body_size = size

    def _set_url_retry_delay(self, value: float) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        try:
            retry_delay = float(value)
        except ValueError as exc:
            raise ValueError(f'Invalid retry_delay value {value!r}: {exc!r}')
        self.retry_delay = retry_delay

    def _set_url_socket_timeout(self, value: float) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        try:
            socket_timeout = float(value)
        except ValueError as exc:
            raise ValueError(f'Invalid socket_timeout value {value!r}: {exc!r}')
        self.socket_timeout = socket_timeout

    def _set_url_stack_timeout(self, value: float) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        try:
            stack_timeout = float(value)
        except ValueError as exc:
            raise ValueError(f'Invalid stack_timeout value {value!r}: {exc!r}')
        self.stack_timeout = stack_timeout

    def _set_url_ssl_options(self, value: str) -> None:
        """
        Deserialize and apply the corresponding query string arg.

        :param value: Raw query-string value to deserialize
        """
        opts = ast.literal_eval(value)
        if opts is None:
            if self.ssl_options is not None:
                raise ValueError(
                    'Specified ssl_options=None URI arg is inconsistent with '
                    'the specified amqps URI scheme.')
        else:
            # Older versions of Pika would take the opts dict and pass it
            # directly as kwargs to the deprecated ssl.wrap_socket method.
            # Here, we take the valid options and translate them into args
            # for various SSLContext methods.
            #
            # https://docs.python.org/3/library/ssl.html#ssl.wrap_socket
            #
            # SSLContext.load_verify_locations(cafile=None, capath=None, cadata=None)
            opt_protocol = opts.get('protocol', ssl.PROTOCOL_TLS_CLIENT)

            cxt = ssl.SSLContext(protocol=opt_protocol)
            # Every protocol but PROTOCOL_TLS_CLIENT starts at CERT_NONE, so
            # verify explicitly, as create_default_context does (#1828).
            cxt.verify_mode = ssl.CERT_REQUIRED
            cxt.check_hostname = True

            opt_cafile = opts.get('ca_certs') or opts.get('cafile')
            opt_capath = opts.get('ca_path') or opts.get('capath')
            opt_cadata = opts.get('ca_data') or opts.get('cadata')
            if opt_cafile or opt_capath or opt_cadata:
                cxt.load_verify_locations(opt_cafile, opt_capath, opt_cadata)
            else:
                # The system CAs, as for an amqps URL without ssl_options.
                cxt.load_default_certs()

            # SSLContext.load_cert_chain(certfile, keyfile=None, password=None)
            if 'certfile' in opts:
                opt_certfile = opts['certfile']
                opt_keyfile = opts.get('keyfile')
                opt_password = opts.get('password')
                cxt.load_cert_chain(opt_certfile, opt_keyfile, opt_password)

            if 'ciphers' in opts:
                opt_ciphers = opts['ciphers']
                cxt.set_ciphers(opt_ciphers)

            server_hostname = opts.get('server_hostname')
            self.ssl_options = pika.SSLOptions(context=cxt,
                                               server_hostname=server_hostname)

    def _set_url_tcp_options(self, value: str) -> None:
        """Deserialize and apply the corresponding query string arg
        :param value: Raw query-string value to deserialize
        """
        self.tcp_options = ast.literal_eval(value)


class SSLOptions:
    """Class used to provide parameters for optional fine grained control of SSL socket wrapping."""

    # Protect against accidental assignment of an invalid attribute
    __slots__ = ('context', 'server_hostname')

    def __init__(self,
                 context: ssl.SSLContext,
                 server_hostname: str | None = None) -> None:
        """
        :param context: SSLContext instance
        :param server_hostname: SSLContext.wrap_socket, used to enable
            SNI
        """
        if not isinstance(context, ssl.SSLContext):
            raise TypeError(
                f'context must be of ssl.SSLContext type, but got {context!r}')

        self.context = context
        self.server_hostname = server_hostname

    def __deepcopy__(self, memo: dict) -> SSLOptions:
        """
        Return this instance, so a deep copy of parameters shares it (#1845).

        `ssl.SSLContext` cannot be copied, and pika does not modify the context or
        `server_hostname`.
        """
        return self


class Connection(abc.ABC):
    """
    This is the core class that implements communication with RabbitMQ.

    This class should not be invoked directly but rather through the use of an adapter such as
    SelectConnection or BlockingConnection.
    """

    ON_CONNECTION_CLOSED = '_on_connection_closed'
    ON_CONNECTION_ERROR = '_on_connection_error'
    ON_CONNECTION_OPEN_OK = '_on_connection_open_ok'
    CONNECTION_CLOSED = 0
    CONNECTION_INIT = 1
    CONNECTION_PROTOCOL = 2
    CONNECTION_START = 3
    CONNECTION_TUNE = 4
    CONNECTION_OPEN = 5
    CONNECTION_CLOSING = 6  # client-initiated close in progress

    _STATE_NAMES: ClassVar[dict[int, str]] = {
        CONNECTION_CLOSED: 'CLOSED',
        CONNECTION_INIT: 'INIT',
        CONNECTION_PROTOCOL: 'PROTOCOL',
        CONNECTION_START: 'START',
        CONNECTION_TUNE: 'TUNE',
        CONNECTION_OPEN: 'OPEN',
        CONNECTION_CLOSING: 'CLOSING'
    }

    def __init__(self,
                 parameters: Parameters | None = None,
                 on_open_callback: Callable[[Connection], Any] | None = None,
                 on_open_error_callback: Callable[[Connection, Exception],
                                                  Any] | None = None,
                 on_close_callback: Callable[[Connection, Exception], Any] |
                 None = None,
                 internal_connection_workflow: bool = True) -> None:
        """
        Connection initialization expects an object that has implemented the Parameters class and a
        callback function to notify when we have successfully connected to the AMQP Broker.

        Available Parameters classes are the ConnectionParameters class and
        URLParameters class.

        :param parameters: Read-only connection parameters.
        :param on_open_callback: Called when the connection is opened:
            on_open_callback(connection)
        :param on_open_error_callback: Callback (or None) with signature
            ``(Connection, Exception) -> Any``; called if the connection
            can't be established or connection establishment is interrupted by
            `Connection.close()`: on_open_error_callback(Connection, exception).
        :param on_close_callback: Callback (or None) with signature
            ``(Connection, Exception) -> Any``; called when a previously fully
            open connection is closed:
            `on_close_callback(Connection, exception)`, where `exception` is
            either an instance of `exceptions.ConnectionClosed` if closed by
            user or broker or exception of another type that describes the cause
            of connection failure.
        :param internal_connection_workflow: True for autonomous connection
            establishment which is default; False for externally-managed
            connection workflow via the `create_connection()` factory.
        """
        self.connection_state: int = self.CONNECTION_CLOSED

        # Determines whether we invoke the on_open_error_callback or
        # on_close_callback. So that we don't lose track when state transitions
        # to CONNECTION_CLOSING as the result of Connection.close() call during
        # opening.
        self._opened: bool = False

        # Value to pass to on_open_error_callback or on_close_callback when
        # connection fails to be established or becomes closed
        self._error: Exception | None = None

        # Used to hold timer if configured for Connection.Blocked timeout
        self._blocked_conn_timer: object = None

        self._heartbeat_checker: pika.heartbeat.HeartbeatChecker | None = None

        # Set our configuration options
        if parameters is not None:
            # SSLContext cannot be deep-copied, so the copy shares the caller's SSLOptions (gh-1842).
            ssl_options = parameters.ssl_options
            self.params = copy.deepcopy(parameters,
                                        {id(ssl_options): ssl_options})
            self.params.ssl_options = ssl_options
        else:
            self.params = ConnectionParameters()

        self._internal_connection_workflow = internal_connection_workflow

        # Define our callback dictionary
        self.callbacks = pika.callback.CallbackManager()

        # Attributes that will be properly initialized by _init_connection_state
        # and/or during connection handshake.
        self.server_capabilities: dict[str, bool] | None = None
        self.server_properties: dict[str, Any] | None = None
        self._body_max_length: int = (spec.FRAME_MAX_SIZE -
                                      spec.FRAME_HEADER_SIZE -
                                      spec.FRAME_END_SIZE)
        self.known_hosts: str | bytes | None = None
        self._frame_buffer: bytearray = bytearray()
        self._processing_frame_buffer: bool = False
        self._channels: dict[int, Channel] = {}

        self._init_connection_state()

        # Add the on connection error callback
        self.callbacks.add(
            0, self.ON_CONNECTION_ERROR, on_open_error_callback or
            self._default_on_connection_error, False)

        # On connection callback
        if on_open_callback:
            self.add_on_open_callback(on_open_callback)

        # On connection callback
        if on_close_callback:
            self.add_on_close_callback(on_close_callback)

        self._set_connection_state(self.CONNECTION_INIT)

        if self._internal_connection_workflow:
            # Kick off full-stack connection establishment. It will complete
            # asynchronously.
            self._adapter_connect_stream()
        else:
            # Externally-managed connection workflow will proceed asynchronously
            # using adapter-specific mechanism
            LOGGER.debug('Using external connection workflow.')

    def _init_connection_state(self) -> None:
        """
        Initialize or reset all of the internal state variables for a given connection.

        On disconnect or reconnect all of the state needs to be wiped.
        """
        # TODO: probably don't need the state recovery logic since we don't
        #       test re-connection sufficiently (if at all), and users should
        #       just create a new instance of Connection when needed.
        # So, just merge the pertinent logic into the constructor.

        # Connection state
        self._set_connection_state(self.CONNECTION_CLOSED)

        # Negotiated server properties
        self.server_properties = None

        # Until Connection.Tune, inbound frames are held to `spec.FRAME_MIN_SIZE`.
        self._frame_max_tuned = False

        # Inbound buffer for decoding frames
        self._frame_buffer = bytearray()
        self._processing_frame_buffer = False

        # Dict of open channels
        self._channels = {}

        # Data used for Heartbeat checking
        self.bytes_sent = 0
        self.bytes_received = 0
        self.frames_sent = 0
        self.frames_received = 0
        self._heartbeat_checker = None

        # One entry per Connection.UpdateSecret awaiting its reply, oldest first
        self._update_secret_callbacks: collections.deque[Callable[
            [frame.Method[spec.Connection.UpdateSecretOk]],
            Any] | None] = collections.deque()

        # When closing, holds reason why
        self._error = None

        # Our starting point once connected, first frame received
        self._add_connection_start_callback()

        # Add a callback handler for the Broker telling us to disconnect.
        # NOTE: As of RabbitMQ 3.6.0, RabbitMQ broker may send Connection.Close
        # to signal error during connection setup (and wait a longish time
        # before closing the TCP/IP stream). Earlier RabbitMQ versions
        # simply closed the TCP/IP stream.
        self.callbacks.add(0, spec.Connection.Close,
                           self._on_connection_close_from_broker)

        if self.params.blocked_connection_timeout is not None:
            if self._blocked_conn_timer is not None:
                # Blocked connection timer was active when teardown was
                # initiated
                self._adapter_remove_timeout(self._blocked_conn_timer)
                self._blocked_conn_timer = None

            self.add_on_connection_blocked_callback(self._on_connection_blocked)
            self.add_on_connection_unblocked_callback(
                self._on_connection_unblocked)

    def add_on_close_callback(
            self, callback: Callable[[Connection, Exception], Any]) -> None:
        """
        Add a callback notification when the connection has closed.

        The callback will be passed the connection and an exception instance. The exception will
        either be an instance of `exceptions.ConnectionClosed` if a fully-open connection was closed
        by user or broker or exception of another type that describes the cause of connection
        closure/failure. If the stream died because some other exception was raised - for example
        from one of your own callbacks - most adapters chain that exception onto the reason as its
        `__cause__`, so inspecting `reason.__cause__` reveals where it came from.

        :param callback: Callback to call on close, having the signature:
            callback(pika.connection.Connection, exception)
        """
        validators.require_callback(callback)
        self.callbacks.add(0, self.ON_CONNECTION_CLOSED, callback, False)

    def add_on_connection_blocked_callback(
        self,
        callback: Callable[[Connection, frame.Method[spec.Connection.Blocked]],
                           Any]
    ) -> None:
        """RabbitMQ AMQP extension - Add a callback to be notified when the
        connection gets blocked (`Connection.Blocked` received from RabbitMQ)
        due to the broker running low on resources (memory or disk). In this
        state RabbitMQ suspends processing incoming data until the connection
        is unblocked, so it's a good idea for publishers receiving this
        notification to suspend publishing until the connection becomes
        unblocked.

        See also `Connection.add_on_connection_unblocked_callback()`

        See also `ConnectionParameters.blocked_connection_timeout`.

        :param callback: Callback to call on `Connection.Blocked`,
            having the signature `callback(connection, pika.frame.Method)`,
            where the method frame's `method` member is of type
            `pika.spec.Connection.Blocked`

        """
        validators.require_callback(callback)
        self.callbacks.add(0,
                           spec.Connection.Blocked,
                           functools.partial(callback, self),
                           one_shot=False)

    def add_on_connection_unblocked_callback(
        self, callback: Callable[
            [Connection, frame.Method[spec.Connection.Unblocked]], Any]
    ) -> None:
        """RabbitMQ AMQP extension - Add a callback to be notified when the
        connection gets unblocked (`Connection.Unblocked` frame is received from
        RabbitMQ) letting publishers know it's ok to start publishing again.

        :param callback: Callback to call on
            `Connection.Unblocked`, having the signature
            `callback(connection, pika.frame.Method)`, where the method frame's
            `method` member is of type `pika.spec.Connection.Unblocked`

        """
        validators.require_callback(callback)
        self.callbacks.add(0,
                           spec.Connection.Unblocked,
                           functools.partial(callback, self),
                           one_shot=False)

    def add_on_open_callback(self, callback: Callable[[Connection],
                                                      Any]) -> None:
        """
        Add a callback notification when the connection has opened.

        The callback will be passed the connection instance as its only arg.

        :param callback: Callback to call when open
        """
        validators.require_callback(callback)
        self.callbacks.add(0, self.ON_CONNECTION_OPEN_OK, callback, False)

    def add_on_open_error_callback(self,
                                   callback: Callable[
                                       [Connection, BaseException | None], Any],
                                   remove_default: bool = True) -> None:
        """
        Add a callback notification when the connection can not be opened.

        The callback method should accept the connection instance that could not connect, and either
        a string or an exception as its second arg.

        :param callback: Callback to call when can't connect, having the signature _(Connection,
            Exception)
        :param remove_default: Remove default exception raising callback
        """
        validators.require_callback(callback)
        if remove_default:
            self.callbacks.remove(0, self.ON_CONNECTION_ERROR,
                                  self._default_on_connection_error)
        self.callbacks.add(0, self.ON_CONNECTION_ERROR, callback, False)

    def remove_on_close_callback(
            self, callback: Callable[[Connection, Exception], Any]) -> bool:
        """
        Remove a callback registered via
        [`add_on_close_callback`][pika.connection.Connection.add_on_close_callback].

        :param callback: The callback to remove
        :returns: True if a callback was removed, otherwise False
        """
        return self.callbacks.remove_matching(0, self.ON_CONNECTION_CLOSED,
                                              lambda cb: cb == callback)

    def remove_on_connection_blocked_callback(
        self,
        callback: Callable[[Connection, frame.Method[spec.Connection.Blocked]],
                           Any]
    ) -> bool:
        """
        Remove a previously registered Connection.Blocked callback.

        Pairs with [`add_on_connection_blocked_callback`][pika.connection.Connection.add_on_connection_blocked_callback].
        The callback was wrapped in a ``functools.partial`` at registration time, so it is matched
        here by the original callable rather than by equality.

        :param callback: The callback to remove
        :returns: True if a callback was removed, otherwise False
        """

        def matches(stored: Callable[..., Any]) -> bool:
            return (isinstance(stored, functools.partial) and
                    stored.func == callback and stored.args == (self,))

        return self.callbacks.remove_matching(0, spec.Connection.Blocked,
                                              matches)

    def remove_on_connection_unblocked_callback(
        self, callback: Callable[
            [Connection, frame.Method[spec.Connection.Unblocked]], Any]
    ) -> bool:
        """
        Remove a previously registered Connection.Unblocked callback.

        Pairs with [`add_on_connection_unblocked_callback`][pika.connection.Connection.add_on_connection_unblocked_callback].
        The callback was wrapped in a ``functools.partial`` at registration time, so it is matched
        here by the original callable rather than by equality.

        :param callback: The callback to remove
        :returns: True if a callback was removed, otherwise False
        """

        def matches(stored: Callable[..., Any]) -> bool:
            return (isinstance(stored, functools.partial) and
                    stored.func == callback and stored.args == (self,))

        return self.callbacks.remove_matching(0, spec.Connection.Unblocked,
                                              matches)

    def remove_on_open_callback(self, callback: Callable[[Connection],
                                                         Any]) -> bool:
        """
        Remove a callback registered via
        [`add_on_open_callback`][pika.connection.Connection.add_on_open_callback].

        :param callback: The callback to remove
        :returns: True if a callback was removed, otherwise False
        """
        return self.callbacks.remove_matching(0, self.ON_CONNECTION_OPEN_OK,
                                              lambda cb: cb == callback)

    def remove_on_open_error_callback(
            self, callback: Callable[[Connection, BaseException | None],
                                     Any]) -> bool:
        """
        Remove a callback registered via
        [`add_on_open_error_callback`][pika.connection.Connection.add_on_open_error_callback].

        :param callback: The callback to remove
        :returns: True if a callback was removed, otherwise False
        """
        return self.callbacks.remove_matching(0, self.ON_CONNECTION_ERROR,
                                              lambda cb: cb == callback)

    def channel(
            self,
            channel_number: int | None = None,
            on_open_callback: Callable[[Channel], Any] | None = None
    ) -> Channel:
        """
        Create a new channel with the next available channel number or pass in a channel number to
        use. Must be non-zero if you would like to specify but it is recommended that you let Pika
        manage the channel numbers.

        A closed channel's number may be reused from its on-close callback while the connection
        remains open; the old channel's remaining on-close callbacks still run.

        :param channel_number: The channel number to use, defaults to the next available.
        :param on_open_callback: The callback when the channel is opened. The callback will be
            invoked with the `Channel` instance as its only argument.
        :raises InvalidChannelNumber: if *channel_number* is neither `None` nor an `int`, or is a
            `bool`.
        :raises ValueError: if a non-zero *channel_number* is outside 1 to
            `pika.channel.MAX_CHANNELS` or belongs to a channel that is not closed.
        :raises NoFreeChannels: if opening it would exceed the negotiated `channel_max`, or if,
            without *channel_number*, the only free number within it belongs to a closed channel
            whose close callbacks are running; reuse that one with `channel(ch.channel_number)`.
        """
        if not self.is_open:
            raise exceptions.ConnectionWrongStateError(
                f'Channel allocation requires an open connection: {self}')

        validators.rpc_completion_callback(on_open_callback)

        if channel_number is not None:
            if (isinstance(channel_number, bool) or
                    not isinstance(channel_number, int)):
                raise exceptions.InvalidChannelNumber(channel_number)
            # str() keys the channel's callbacks; an int subclass's str() and int() can lie.
            channel_number = int.__index__(channel_number)

        if not channel_number:
            channel_number = self._next_channel_number()
        elif not 1 <= channel_number <= pika.channel.MAX_CHANNELS:
            raise ValueError(
                f'channel_number must be between 1 and {pika.channel.MAX_CHANNELS}, '
                f'but got {channel_number!r}')
        elif (channel_number in self._channels and
              not self._channels[channel_number].is_closed):
            raise ValueError(
                f'channel_number {channel_number} is already in use')
        else:
            self._check_free_channel()

        existing = self._channels.get(channel_number)
        if existing is not None:
            existing._cleanup()

        self._channels[channel_number] = self._create_channel(
            channel_number, on_open_callback)
        self._add_channel_callbacks(channel_number)
        self._channels[channel_number].open()
        return self._channels[channel_number]

    def update_secret(
        self,
        new_secret: str,
        reason: str,
        callback: Callable[[frame.Method[spec.Connection.UpdateSecretOk]],
                           Any] | None = None
    ) -> None:
        """RabbitMQ AMQP extension - This method updates the secret used to authenticate this connection.
        It is used when secrets have an expiration date and need to be renewed, like OAuth 2 tokens.
        Pass a callback to be notified of the response from the server. Calls may overlap: each
        callback receives the response to its own call.

        :param new_secret: The new secret
        :param reason: The reason for the secret update
        :param callback: Callback to call on
            `Connection.UpdateSecretOk`, having the signature
            `callback(pika.frame.Method)`, where the method frame's
            `method` member is of type `pika.spec.Connection.UpdateSecretOk`

        :raises pika.exceptions.ConnectionWrongStateError: if connection is
            not open.
        """
        if not self.is_open:
            raise exceptions.ConnectionWrongStateError(
                f'Secret update requires an open connection: {self}')

        validators.rpc_completion_callback(callback)
        self._send_method(0, spec.Connection.UpdateSecret(new_secret, reason))
        self._update_secret_callbacks.append(callback)
        self.callbacks.add(0, spec.Connection.UpdateSecretOk,
                           self._on_update_secret_ok)

    def close(self,
              reply_code: int = 200,
              reply_text: str = 'Normal shutdown') -> None:
        """
        Disconnect from RabbitMQ.

        If there are any open channels, it will attempt to close them prior to fully disconnecting.
        Channels which have active consumers will attempt to send a Basic.Cancel to RabbitMQ to
        cleanly stop the delivery of messages prior to closing the channel.

        :param reply_code: The code number for the close
        :param reply_text: The text reason for the close
        :raises pika.exceptions.ConnectionWrongStateError: if connection is closed or closing.
        """
        if self.is_closing or self.is_closed:
            msg = (
                f'Illegal close({reply_code}, {reply_text!r}) request on {self} because it '
                f'was called while connection state={self._STATE_NAMES[self.connection_state]}.'
            )
            LOGGER.error(msg)
            raise exceptions.ConnectionWrongStateError(msg)

        # NOTE The connection is either in opening or open state

        # Initiate graceful closing of channels that are OPEN or OPENING
        if self._channels:
            self._close_channels(reply_code, reply_text)

        prev_state = self.connection_state

        # Transition to closing
        self._set_connection_state(self.CONNECTION_CLOSING)
        LOGGER.info('Closing connection (%s): %r', reply_code, reply_text)

        if not self._opened:
            # It was opening, but not fully open yet, so we won't attempt
            # graceful AMQP Connection.Close.
            LOGGER.info('Connection.close() is terminating stream and '
                        'bypassing graceful AMQP close, since AMQP is still '
                        'opening.')

            error = exceptions.ConnectionOpenAborted(
                'Connection.close() called before connection '
                f'finished opening: prev_state={self._STATE_NAMES[prev_state]} ({reply_code}): {reply_text!r}',
                host=self.params.host,
                port=self.params.port)
            self._terminate_stream(error)

        else:
            self._error = exceptions.ConnectionClosedByClient(
                reply_code,
                reply_text,
                host=self.params.host,
                port=self.params.port)

            # If there are channels that haven't finished closing yet, then
            # _on_close_ready will finally be called from _on_channel_cleanup once
            # all channels have been closed
            if not self._channels:
                # We can initiate graceful closing of the connection right away,
                # since no more channels remain
                self._on_close_ready()
            else:
                LOGGER.info(
                    'Connection.close is waiting for %d channels to close: %s',
                    len(self._channels), self)

    #
    # Connection state properties
    #

    @property
    def is_closed(self) -> bool:
        """Returns a boolean reporting the current connection state."""
        return self.connection_state == self.CONNECTION_CLOSED

    @property
    def is_closing(self) -> bool:
        """Returns True if connection is in the process of closing due to client-initiated `close`
        request, but closing is not yet complete.
        """
        return self.connection_state == self.CONNECTION_CLOSING

    @property
    def is_open(self) -> bool:
        """Returns a boolean reporting the current connection state."""
        return self.connection_state == self.CONNECTION_OPEN

    #
    # Properties that reflect server capabilities for the current connection
    #

    @property
    def accept_consumer_cancel_ok(self) -> bool:
        """Specifies if the server accepts a client-sent basic.cancel-ok in reply to a broker-sent
        basic.cancel on the active connection.
        """
        if self.server_capabilities is None:
            return False
        return self.server_capabilities.get('accept_consumer_cancel_ok', False)

    @property
    def basic_nack(self) -> bool:
        """Specifies if the server supports basic.nack on the active connection."""
        if self.server_capabilities is None:
            return False
        return self.server_capabilities.get('basic.nack', False)

    @property
    def consumer_cancel_notify(self) -> bool:
        """Specifies if the server supports consumer cancel notification on the active
        connection.
        """
        if self.server_capabilities is None:
            return False
        return self.server_capabilities.get('consumer_cancel_notify', False)

    @property
    def exchange_exchange_bindings(self) -> bool:
        """Specifies if the active connection supports exchange to exchange bindings."""
        if self.server_capabilities is None:
            return False
        return self.server_capabilities.get('exchange_exchange_bindings', False)

    @property
    def publisher_confirms(self) -> bool:
        """Specifies if the active connection can use publisher confirmations."""
        if self.server_capabilities is None:
            return False
        return self.server_capabilities.get('publisher_confirms', False)

    @abc.abstractmethod
    def _adapter_call_later(self, delay: float,
                            callback: Callable[[], Any]) -> object:
        """
        Adapters should override to call the callback after the specified number of seconds have
        elapsed, using a timer, or a thread, or similar.

        :param delay: The number of seconds to wait to call callback
        :param callback: The callback will be called without args.
        :returns: Handle that can be passed to `_adapter_remove_timeout()` to cancel the callback.
        """

    @abc.abstractmethod
    def _adapter_remove_timeout(self, timeout_id: object) -> None:
        """
        Adapters should override: Remove a timeout.

        :param timeout_id: The timeout handle to remove
        """

    @abc.abstractmethod
    def _adapter_add_callback_threadsafe(self, callback: Callable[...,
                                                                  Any]) -> None:
        """
        Requests a call to the given function as soon as possible in the context of this
        connection's IOLoop thread.

        NOTE: This is the only thread-safe method offered by the connection. All
         other manipulations of the connection must be performed from the
         connection's thread.

        :param callback: The callback method; must be callable.
        """

    #
    # Internal methods for managing the communication process
    #
    @abc.abstractmethod
    def _adapter_connect_stream(self) -> None:
        """
        Subclasses should override to initiate stream connection workflow asynchronously.

        Upon failed or aborted completion, they must invoke `Connection._on_stream_terminated()`.

        NOTE: On success, the stack will be up already, so there is no
              corresponding callback.
        """

    @abc.abstractmethod
    def _adapter_disconnect_stream(self) -> None:
        """Asynchronously bring down the streaming transport layer and invoke
        `Connection._on_stream_terminated()` asynchronously when complete.
        """

    @abc.abstractmethod
    def _adapter_emit_data(self, data: bytes) -> None:
        """
        Take ownership of data and send it to AMQP server as soon as possible.

        Subclasses must override this

        :param data:
        """

    def _add_channel_callbacks(self, channel_number: int) -> None:
        """
        Add the appropriate callbacks for the specified channel number.

        :param channel_number: The channel number for the callbacks
        """
        # This permits us to garbage-collect our reference to the channel
        # regardless of whether it was closed by client or broker.
        self._channels[channel_number]._add_on_cleanup_callback(
            self._on_channel_cleanup)

    def _add_connection_start_callback(self) -> None:
        """Add a callback for when a Connection.Start frame is received from the broker."""
        self.callbacks.add(0, spec.Connection.Start, self._on_connection_start)

    def _add_connection_tune_callback(self) -> None:
        """Add a callback for when a Connection.Tune frame is received."""
        self.callbacks.add(0, spec.Connection.Tune, self._on_connection_tune)

    def _check_for_protocol_mismatch(
            self, value: frame.Method[spec.Connection.Start]) -> None:
        """
        Invoked when starting a connection to make sure it's a supported protocol.

        :param value: The frame to check
        :raises ProtocolVersionMismatch:
        """
        if ((value.method.version_major, value.method.version_minor)
                != spec.PROTOCOL_VERSION[0:2]):
            raise exceptions.ProtocolVersionMismatch(frame.ProtocolHeader(),
                                                     value)

    @property
    def _client_properties(self) -> dict[str, Any]:
        """Return the client properties dictionary."""
        properties: dict[str, Any] = {
            'product': PRODUCT,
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

        # bytes keys encode like str ones, so normalise them or a duplicate would reach the broker.
        user_capabilities: dict[Any, Any] = {}
        for key, value in (self.params.client_properties or {}).items():
            key = _str_key(key)
            if key != 'capabilities':
                properties[key] = value
            elif isinstance(value, dict):
                user_capabilities.update(
                    (_str_key(name), flag) for name, flag in value.items())
        # pika's flags win: switching one off would break the features that rely on it (#1791).
        properties['capabilities'] = {
            **user_capabilities,
            **properties['capabilities']
        }

        return properties

    def _close_channels(self, reply_code: int, reply_text: str) -> None:
        """
        Initiate graceful closing of channels that are in OPEN or OPENING states, passing reply_code
        and reply_text.

        :param reply_code: The code for why the channels are being closed
        :param reply_text: The text reason for why the channels are closing
        """
        assert self.is_open, str(self)

        for channel_number in list(self._channels.keys()):
            chan = self._channels[channel_number]
            if not (chan.is_closing or chan.is_closed):
                chan.close(reply_code, reply_text)

    def _create_channel(
            self, channel_number: int,
            on_open_callback: Callable[[Channel], Any] | None) -> Channel:
        """
        Create a new channel using the specified channel number and calling back the method
        specified by on_open_callback.

        :param channel_number: The channel number to use
        :param on_open_callback: The callback when the channel is opened. The callback will be
            invoked with the `Channel` instance as its only argument.
        """
        LOGGER.debug('Creating channel %s', channel_number)
        return pika.channel.Channel(self, channel_number, on_open_callback)

    def _create_heartbeat_checker(
            self) -> pika.heartbeat.HeartbeatChecker | None:
        """Create a heartbeat checker instance if there is a heartbeat interval set."""
        if isinstance(self.params.heartbeat, int) and self.params.heartbeat > 0:
            LOGGER.debug('Creating a HeartbeatChecker: %r',
                         self.params.heartbeat)
            return pika.heartbeat.HeartbeatChecker(self, self.params.heartbeat)

        return None

    def _remove_heartbeat(self) -> None:
        """Stop the heartbeat checker if it exists."""
        if self._heartbeat_checker:
            self._heartbeat_checker.stop()
            self._heartbeat_checker = None

    def _deliver_frame_to_channel(self, value: frame.Frame) -> None:
        """
        Deliver the frame to the channel specified in the frame.

        :param value: The frame to deliver
        """
        if value.channel_number not in self._channels:
            # This should never happen and would constitute breach of the
            # protocol
            LOGGER.critical(
                'Received %s frame for unregistered channel %i on %s',
                value.NAME, value.channel_number, self)
            return

        if (isinstance(value, frame.Header) and
                value.body_size > self.params.max_inbound_message_body_size):
            raise exceptions.MessageBodyTooLargeError(
                value.body_size, self.params.max_inbound_message_body_size)

        self._channels[value.channel_number]._handle_content_frame(value)

    def _get_body_frame_max_length(self) -> int:
        """Calculate the maximum amount of bytes that can be in a body frame."""
        return (self.params.frame_max - spec.FRAME_HEADER_SIZE -
                spec.FRAME_END_SIZE)

    def _get_credentials(
        self, method_frame: frame.Method[spec.Connection.Start]
    ) -> tuple[str, bytes | None]:
        """
        Get credentials for authentication.

        :param method_frame: The Connection.Start frame
        """
        (auth_type,
         response) = self.params.credentials.response_for(method_frame.method)
        if not auth_type:
            raise exceptions.AuthenticationError(self.params.credentials.TYPE,
                                                 host=self.params.host,
                                                 port=self.params.port)
        self.params.credentials.erase_credentials()
        return auth_type, response

    def _has_pending_callbacks(
            self, value: frame.Method[amqp_object.Method]) -> int | None:
        """
        Return true if there are any callbacks pending for the specified frame.

        :param value: The frame to check
        """
        return self.callbacks.pending(value.channel_number, value.method)

    def _is_method_frame(self, value: frame.Frame) -> bool:
        """
        Returns true if the frame is a method frame.

        :param value: The frame to evaluate
        """
        return value.frame_type == spec.FRAME_METHOD

    def _is_protocol_header_frame(self, value: frame.Frame) -> bool:
        """
        Returns True if it's a protocol header frame.

        :param value: Frame to inspect
        """
        return isinstance(value, frame.ProtocolHeader)

    def _check_free_channel(self) -> None:
        """Raise `NoFreeChannels` if another channel would exceed the negotiated `channel_max`."""
        limit = self.params.channel_max or pika.channel.MAX_CHANNELS
        if len(self._channels) < limit:
            return
        # A closed channel no longer counts: the broker frees it before sending CloseOk, or on
        # reading ours, which precedes any Channel.Open a close callback sends. Closing ones count.
        in_use = sum(1 for ch in self._channels.values() if not ch.is_closed)
        if in_use >= limit:
            raise exceptions.NoFreeChannels(host=self.params.host,
                                            port=self.params.port)

    def _next_channel_number(self) -> int:
        """
        Return the lowest number within `channel_max` that no channel holds.

        :raises NoFreeChannels: if another channel would exceed the negotiated `channel_max`, or a
            closed channel whose close callbacks are still running holds the only free number.
        """
        self._check_free_channel()
        limit = self.params.channel_max or pika.channel.MAX_CHANNELS
        for num in range(1, min(limit, len(self._channels) + 1) + 1):
            if num not in self._channels:
                return num
        # Leave a closed holder's number to an explicit reuse from its own close callbacks.
        raise exceptions.NoFreeChannels(host=self.params.host,
                                        port=self.params.port)

    def _on_channel_cleanup(self, channel: Channel) -> None:
        """
        Remove the channel from the dict of channels when Channel.CloseOk is sent.

        If connection is closing and no more channels remain, proceed to `_on_close_ready`.

        :param channel: channel instance
        """
        try:
            del self._channels[channel.channel_number]
            LOGGER.debug('Removed channel %s', channel.channel_number)
        except KeyError:
            LOGGER.error('Channel %r not in channels', channel.channel_number)
        if self.is_closing:
            if not self._channels:
                # Initiate graceful closing of the connection
                self._on_close_ready()
            else:
                # Once Connection enters CLOSING state, all remaining channels
                # should also be in CLOSING state. Deviation from this would
                # prevent Connection from completing its closing procedure.
                channels_not_in_closing_state = [
                    chan for chan in self._channels.values()
                    if not chan.is_closing
                ]
                if channels_not_in_closing_state:
                    LOGGER.critical(
                        'Connection in CLOSING state has non-CLOSING '
                        'channels: %r', channels_not_in_closing_state)

    def _on_close_ready(self) -> None:
        """
        Called when the Connection is in a state that it can close after a close has been requested
        by client.

        This happens after all of the channels are closed that were open when the close request was
        made.
        """
        if self.is_closed:
            LOGGER.warning('_on_close_ready invoked when already closed')
            return

        assert isinstance(self._error, exceptions.ConnectionClosed)
        self._send_connection_close(self._error.reply_code,
                                    self._error.reply_text)

    def _on_stream_connected(self) -> None:
        """Invoked when the socket is connected and it's time to start speaking AMQP with the
        broker.
        """
        self._set_connection_state(self.CONNECTION_PROTOCOL)

        # Start the communication with the RabbitMQ Broker
        self._send_frame(frame.ProtocolHeader())

    def _on_blocked_connection_timeout(self) -> None:
        """
        Called when the "connection blocked timeout" expires.

        When this happens, we tear down the connection
        """
        self._blocked_conn_timer = None
        self._terminate_stream(
            exceptions.ConnectionBlockedTimeout(
                'Blocked connection timeout expired.',
                host=self.params.host,
                port=self.params.port))

    def _on_connection_blocked(
            self, _connection: Connection,
            method_frame: frame.Method[spec.Connection.Blocked]) -> None:
        """
        Handle Connection.Blocked notification from RabbitMQ broker.

        :param _connection: The connection instance (unused)
        :param method_frame: method frame having `method` member of type
            `pika.spec.Connection.Blocked`
        """
        LOGGER.warning('Received %s from broker', method_frame)

        if self._blocked_conn_timer is not None:
            # RabbitMQ is not supposed to repeat Connection.Blocked, but it
            # doesn't hurt to be careful
            LOGGER.warning(
                '_blocked_conn_timer %s already set when '
                '_on_connection_blocked is called', self._blocked_conn_timer)
        else:
            assert self.params.blocked_connection_timeout is not None
            self._blocked_conn_timer = self._adapter_call_later(
                self.params.blocked_connection_timeout,
                self._on_blocked_connection_timeout)

    def _on_connection_unblocked(
            self, _connection: Connection,
            method_frame: frame.Method[spec.Connection.Unblocked]) -> None:
        """
        Handle Connection.Unblocked notification from RabbitMQ broker.

        :param _connection: The connection instance (unused)
        :param method_frame: method frame having `method` member of type
            `pika.spec.Connection.Blocked`
        """
        LOGGER.info('Received %s from broker', method_frame)

        if self._blocked_conn_timer is None:
            # RabbitMQ is supposed to pair Connection.Blocked/Unblocked, but it
            # doesn't hurt to be careful
            LOGGER.warning('_blocked_conn_timer was not active when '
                           '_on_connection_unblocked called')
        else:
            self._adapter_remove_timeout(self._blocked_conn_timer)
            self._blocked_conn_timer = None

    def _on_connection_close_from_broker(
            self, method_frame: frame.Method[spec.Connection.Close]) -> None:
        """
        Called when the connection is closed remotely via Connection.Close frame from broker.

        :param method_frame: The Connection.Close frame
        """
        LOGGER.debug('_on_connection_close_from_broker: frame=%s', method_frame)

        # The generated spec types reply_code as optional, but a frame
        # decoded off the wire always carries it.
        reply_code = method_frame.method.reply_code
        assert reply_code is not None

        self._terminate_stream(
            exceptions.ConnectionClosedByBroker(reply_code,
                                                method_frame.method.reply_text,
                                                host=self.params.host,
                                                port=self.params.port))

    def _on_connection_close_ok(
            self, method_frame: frame.Method[spec.Connection.CloseOk]) -> None:
        """
        Called when Connection.CloseOk is received from remote.

        :param method_frame: The Connection.CloseOk frame
        """
        LOGGER.debug('_on_connection_close_ok: frame=%s', method_frame)

        self._terminate_stream(None)

    def _on_update_secret_ok(
            self,
            method_frame: frame.Method[spec.Connection.UpdateSecretOk]) -> None:
        """
        Pass Connection.UpdateSecretOk to the callback of the oldest unanswered `update_secret`.

        :param method_frame: The Connection.UpdateSecretOk frame
        """
        callback = self._update_secret_callbacks.popleft()
        if callback is not None:
            callback(method_frame)

    def _default_on_connection_error(self, _connection_unused: Connection,
                                     error: Exception) -> None:
        """
        Default behavior when the connecting connection cannot connect and user didn't supply own
        `on_connection_error` callback.

        :param _connection_unused: The connection instance (unused)
        :param error: The exception that caused the failure
        :raises Exception: the given error
        """
        raise error

    def _on_connection_open_ok(
            self, method_frame: frame.Method[spec.Connection.OpenOk]) -> None:
        """
        This is called once we have tuned the connection with the server and called the
        Connection.Open on the server and it has replied with Connection.Ok.

        :param method_frame: Server response frame
        """
        self._opened = True

        self.known_hosts = method_frame.method.known_hosts

        # We're now connected at the AMQP level
        self._set_connection_state(self.CONNECTION_OPEN)

        # Call our initial callback that we're open
        self.callbacks.process(0, self.ON_CONNECTION_OPEN_OK, self, self)

    def _on_connection_start(
            self, method_frame: frame.Method[spec.Connection.Start]) -> None:
        """
        This is called as a callback once we have received a Connection.Start from the server.

        :param method_frame: The frame received
        :raises UnexpectedFrameError:
        """
        self._set_connection_state(self.CONNECTION_START)

        try:
            if self._is_protocol_header_frame(method_frame):
                raise exceptions.UnexpectedFrameError(method_frame)
            self._check_for_protocol_mismatch(method_frame)
            self._set_server_information(method_frame)
            self._add_connection_tune_callback()
            self._send_connection_start_ok(*self._get_credentials(method_frame))
        except Exception as error:
            LOGGER.exception('Error processing Connection.Start.')
            self._terminate_stream(error)

    @staticmethod
    def _negotiate_integer_value(client_value: int | None,
                                 server_value: int | None) -> int:
        """
        Negotiates two values.

        If either of them is 0 or None, returns the other one. If both are positive integers,
        returns the smallest one.

        :param client_value: The client value
        :param server_value: The server value
        """
        if client_value is None:
            client_value = 0
        if server_value is None:
            server_value = 0

        # this is consistent with how Java client and Bunny
        # perform negotiation, see pika/pika#874
        if client_value == 0 or server_value == 0:
            val = max(client_value, server_value)
        else:
            val = min(client_value, server_value)

        return val

    @staticmethod
    def _tune_heartbeat_timeout(client_value: int | None,
                                server_value: int) -> int:
        """
        Determine heartbeat timeout per AMQP 0-9-1 rules.

        Per https://www.rabbitmq.com/resources/specs/amqp0-9-1.pdf,

        > Both peers negotiate the limits to the lowest agreed value as follows:
        > - The server MUST tell the client what limits it proposes.
        > - The client responds and **MAY reduce those limits** for its
            connection

        If the client specifies a value, it always takes precedence.

        :param client_value: None to accept server_value; otherwise, an integral
            number in seconds; 0 (zero) to disable heartbeat.
        :param server_value: integral value of the heartbeat timeout proposed by
            broker; 0 (zero) to disable heartbeat.

        :returns: the value of the heartbeat timeout to use and return to broker
        """
        if client_value is None:
            # Accept server's limit
            timeout = server_value
        else:
            timeout = client_value

        return timeout

    def _on_connection_tune(
            self, method_frame: frame.Method[spec.Connection.Tune]) -> None:
        """
        Once the Broker sends back a Connection.Tune, we will set our tuning variables that have
        been returned to us and kick off the Heartbeat monitor if required, send our TuneOk and then
        the Connection. Open rpc call on channel 0.

        :param method_frame: The frame received
        """
        self._set_connection_state(self.CONNECTION_TUNE)

        # Get our max channels, frames and heartbeat interval
        self.params.channel_max = Connection._negotiate_integer_value(
            self.params.channel_max, method_frame.method.channel_max)
        self.params.frame_max = Connection._negotiate_integer_value(
            self.params.frame_max, method_frame.method.frame_max)
        self._frame_max_tuned = True

        if callable(self.params.heartbeat):
            try:
                ret_heartbeat = self.params.heartbeat(
                    self, method_frame.method.heartbeat)
                if ret_heartbeat is None or callable(ret_heartbeat):
                    # Enforce callback-specific restrictions on callback's return value
                    raise TypeError('heartbeat callback must not return None '
                                    f'or callable, but got {ret_heartbeat!r}')

                # Leave it to heartbeat setter deal with the rest of the validation
                self.params.heartbeat = ret_heartbeat
            except Exception as error:
                LOGGER.exception('Error processing the heartbeat callback.')
                self._terminate_stream(error)
                return

        # Negotiate heartbeat timeout
        self.params.heartbeat = self._tune_heartbeat_timeout(
            client_value=self.params.heartbeat,
            server_value=method_frame.method.heartbeat)

        # Calculate the maximum pieces for body frames
        self._body_max_length = self._get_body_frame_max_length()

        # Create a new heartbeat checker if needed
        self._heartbeat_checker = self._create_heartbeat_checker()

        # Send the TuneOk response with what we've agreed upon
        self._send_connection_tune_ok()

        # Send the Connection.Open RPC call for the vhost
        self._send_connection_open()

    def _inbound_frame_limits(self) -> tuple[int, int]:
        """Return the largest frame payload and content header payload, in bytes, to accept now."""
        if self._frame_max_tuned:
            frame_limit = self.params.frame_max - _FRAME_OVERHEAD
        else:
            frame_limit = spec.FRAME_MIN_SIZE - _FRAME_OVERHEAD
        # RabbitMQ sends a header frame as large as the message's properties, whatever its
        # frame_max; the floor keeps a small body limit from refusing ordinary properties.
        header_limit = max(self.params.max_inbound_message_body_size,
                           spec.FRAME_MAX_SIZE)
        return frame_limit, header_limit

    def _on_data_available(self, data_in: bytes) -> None:
        """
        This is called by our Adapter, passing in the data from the socket.

        As long as we have buffer try and map out frame data.

        :param data_in: The data that is available to read
        """
        if isinstance(self._error, (exceptions.FrameTooLargeError,
                                    exceptions.MessageBodyTooLargeError)):
            # Transport teardown is asynchronous, so reads can still arrive; drop them.
            return

        buffer = self._frame_buffer
        buffer += data_in

        if self._processing_frame_buffer:
            # Re-entrant call: a frame callback caused more data to be read.
            # The data was appended above; the outer invocation's loop will
            # decode it, since trimming mid-loop would corrupt its offset.
            return

        # Decode frames by walking an offset and trim the buffer once per data
        # event; trimming (copying) the buffer after every frame is quadratic
        # when one read contains many frames.
        self._processing_frame_buffer = True
        offset = 0
        tuned = self._frame_max_tuned
        frame_limit, header_limit = self._inbound_frame_limits()
        try:
            while offset < len(buffer):
                if tuned is not self._frame_max_tuned:
                    # Connection.Tune arrived in this read; later frames use its frame_max.
                    tuned = self._frame_max_tuned
                    frame_limit, header_limit = self._inbound_frame_limits()
                try:
                    consumed_count, frame_value = frame.decode_frame(
                        buffer, offset, frame_limit, header_limit)
                    if not frame_value:
                        break
                    offset += consumed_count
                    self.bytes_received += consumed_count
                    self._process_frame(frame_value)
                except (exceptions.FrameTooLargeError,
                        exceptions.MessageBodyTooLargeError) as error:
                    # Ends the connection with this error as its reason, rather than letting the
                    # adapter wrap it as a lost stream, and decodes nothing more.
                    error.host = self.params.host
                    error.port = self.params.port
                    LOGGER.error('%r', error)
                    self._terminate_stream(error)
                    return
                if self._frame_buffer is not buffer:
                    # A frame callback reset the connection state (e.g. stream
                    # terminated); leftover data is no longer relevant.
                    return
        finally:
            self._processing_frame_buffer = False
            if offset and self._frame_buffer is buffer:
                del buffer[:offset]

    def _terminate_stream(self, error: Exception | None) -> None:
        """
        Deactivate heartbeat instance if activated already, and initiate termination of the stream
        (TCP) connection asynchronously.

        When connection terminates, the appropriate user callback will be
        invoked with the given error: "on open error" or "on connection closed".

        :param error: Exception (or None) describing the reason
            for termination; None for normal closing, such as upon receipt of
            Connection.CloseOk.
        """
        assert isinstance(error, (type(None), Exception)), (
            f'error arg is neither None nor instance of Exception: {error!r}.')

        if error is not None:
            # Save the exception for user callback once the stream closes
            self._error = error
        else:
            assert self._error is not None, (
                '_terminate_stream() expected self._error to be set when '
                'passed None error arg.')

        # So it won't mess with the stack
        self._remove_heartbeat()

        # Begin disconnection of stream or termination of connection workflow
        self._adapter_disconnect_stream()

    def _on_stream_terminated(self, error: Exception | None) -> None:
        """
        Handle termination of stack (including TCP layer) or failure to establish the stack.

        Notify registered ON_CONNECTION_ERROR or ON_CONNECTION_CLOSED callbacks, depending on
        whether the connection was opening or open.

        :param error: Exception (or None). None means that the transport was aborted internally and
            exception in `self._error` represents the cause. Otherwise it's an exception object that
            describes the unexpected loss of connection.
        """
        LOGGER.info(
            'AMQP stack terminated, failed to connect, or aborted: '
            'opened=%r, error-arg=%r; pending-error=%r', self._opened, error,
            self._error)

        if error is not None:
            if self._error is not None:
                LOGGER.debug(
                    '_on_stream_terminated(): overriding '
                    'pending-error=%r with %r', self._error, error)
            self._error = error
        else:
            assert self._error is not None, (
                '_on_stream_terminated() expected self._error to be populated '
                'with reason for terminating stack.')

        # Stop the heartbeat checker if it exists
        self._remove_heartbeat()

        # Remove connection management callbacks
        self._remove_callbacks(0, [
            spec.Connection.Close, spec.Connection.Start,
            spec.Connection.UpdateSecretOk
        ])

        if self.params.blocked_connection_timeout is not None:
            self._remove_callbacks(
                0, [spec.Connection.Blocked, spec.Connection.Unblocked])

        cause = self._error.__cause__
        # Guess from the state only when the peer ended the stream (no cause, an OSError, or a
        # broker Close); a failure raised while handling a frame stays a StreamLostError (#1886).
        peer_ended = cause is None or isinstance(cause, OSError)
        if (not self._opened and peer_ended and isinstance(
                self._error,
            (exceptions.StreamLostError, exceptions.ConnectionClosedByBroker))):
            # Heuristically deduce error based on connection state
            original_error = self._error
            deduced_error: Exception | None = None
            if self.connection_state == self.CONNECTION_PROTOCOL:
                LOGGER.error('Probably incompatible Protocol Versions')
                deduced_error = exceptions.IncompatibleProtocolError(
                    repr(self._error),
                    host=self.params.host,
                    port=self.params.port)
            elif self.connection_state == self.CONNECTION_START:
                LOGGER.error(
                    'Connection closed while authenticating indicating a '
                    'probable authentication error')
                deduced_error = exceptions.ProbableAuthenticationError(
                    repr(self._error),
                    host=self.params.host,
                    port=self.params.port)
            elif self.connection_state == self.CONNECTION_TUNE:
                LOGGER.error('Connection closed while tuning the connection '
                             'indicating a probable permission error when '
                             'accessing a virtual host')
                deduced_error = exceptions.ProbableAccessDeniedError(
                    repr(self._error),
                    host=self.params.host,
                    port=self.params.port)
            elif self.connection_state not in [
                    self.CONNECTION_OPEN, self.CONNECTION_CLOSED,
                    self.CONNECTION_CLOSING
            ]:
                LOGGER.warning('Unexpected connection state on disconnect: %i',
                               self.connection_state)
            if deduced_error is not None:
                # pika/pika#1390: keep the original error (and the __cause__
                # traceback it carries) reachable behind the heuristic one.
                deduced_error.__cause__ = original_error
                self._error = deduced_error

        # Transition to closed state
        self._set_connection_state(self.CONNECTION_CLOSED)

        # Inform our channel proxies, if any are still around
        for channel in list(self._channels.keys()):
            if channel not in self._channels:
                continue

            self._channels[channel]._on_close_meta(self._error)

        # Inform interested parties
        if not self._opened:
            LOGGER.info('Connection setup terminated due to %r', self._error)
            self.callbacks.process(0, self.ON_CONNECTION_ERROR, self, self,
                                   self._error)
        else:
            LOGGER.info('Stack terminated due to %r', self._error)
            self.callbacks.process(0, self.ON_CONNECTION_CLOSED, self, self,
                                   self._error)

        # Reset connection properties
        self._init_connection_state()

    def _process_callbacks(self, frame_value: frame.Frame) -> bool:
        """
        Process the callbacks for the frame if the frame is a method frame and if it has any
        callbacks pending.

        :param frame_value: The frame to process
        """
        if (self._is_method_frame(frame_value) and
                self._has_pending_callbacks(cast(frame.Method, frame_value))):
            self.callbacks.process(
                cast(frame.Method, frame_value).channel_number,  # Prefix
                cast(frame.Method, frame_value).method,  # Key
                self,  # Caller
                cast(frame.Method, frame_value))  # Args
            return True
        return False

    def _process_frame(
        self, frame_value: (frame.Frame | frame.ProtocolHeader)) -> None:
        """
        Process an inbound frame from the socket.

        :param frame_value: The frame to process
        """
        # Will receive a frame type of -1 if protocol version mismatch
        frame_type = frame_value.frame_type
        if frame_type < 0:
            return

        # ProtocolHeader (frame_type == -1) is handled above; narrow
        # the type for mypy.
        assert not isinstance(frame_value, frame.ProtocolHeader)

        # Keep track of how many frames have been read
        self.frames_received += 1

        # Process any callbacks, if True, exit method
        if self._process_callbacks(frame_value):
            return

        # If a heartbeat is received, update the checker
        if frame_type == spec.FRAME_HEARTBEAT:
            if self._heartbeat_checker:
                self._heartbeat_checker.received()
            else:
                LOGGER.warning('Received heartbeat frame without a heartbeat '
                               'checker')

        # If the frame has a channel number beyond the base channel, deliver it
        elif frame_value.channel_number > 0:
            self._deliver_frame_to_channel(frame_value)

    def _remove_callbacks(
            self, channel_number: int,
            method_classes: Sequence[type[amqp_object.Method]]) -> None:
        """
        Remove the callbacks for the specified channel number and list of method frames.

        :param channel_number: The channel number to remove the callback on
        :param method_classes: The method classes (derived from `pika.amqp_object.Method`) for the
            callbacks
        """
        for method_cls in method_classes:
            self.callbacks.remove(str(channel_number), method_cls)

    def _rpc(
        self,
        channel_number: int,
        method: amqp_object.Method,
        callback: Callable[..., Any] | None = None,
        acceptable_replies: Sequence[type[amqp_object.Method]] | None = None
    ) -> None:
        """
        Make an RPC call for the given callback, channel number and method.

        acceptable_replies lists out what responses we'll process from the server with the specified
        callback.

        :param channel_number: The channel number for the RPC call
        :param method: The method frame to call
        :param callback: The callback for the RPC response
        :param acceptable_replies: The replies this RPC call expects
        """
        # Validate that acceptable_replies is a list or None
        if acceptable_replies and not isinstance(acceptable_replies, list):
            raise TypeError('acceptable_replies should be list or None')

        # Validate the callback is callable
        if callback is not None:
            validators.require_callback(callback)
            assert acceptable_replies is not None
            for reply in acceptable_replies:
                self.callbacks.add(channel_number, reply, callback)

        # Send the rpc call to RabbitMQ
        self._send_method(channel_number, method)

    def _send_connection_close(self, reply_code: int, reply_text: str) -> None:
        """
        Send a Connection.Close method frame.

        :param reply_code: The reason for the close
        :param reply_text: The text reason for the close
        """
        self._rpc(0, spec.Connection.Close(reply_code, reply_text, 0, 0),
                  self._on_connection_close_ok, [spec.Connection.CloseOk])

    def _send_connection_open(self) -> None:
        """Send a Connection.Open frame."""
        self._rpc(0, spec.Connection.Open(self.params.virtual_host,
                                          insist=True),
                  self._on_connection_open_ok, [spec.Connection.OpenOk])

    def _send_connection_start_ok(self, authentication_type: str,
                                  response: bytes | None) -> None:
        """
        Send a Connection.StartOk frame.

        :param authentication_type: The auth type value
        :param response: The encoded value to send
        """
        self._send_method(
            0,
            spec.Connection.StartOk(self._client_properties,
                                    authentication_type, response,
                                    self.params.locale))

    def _send_connection_tune_ok(self) -> None:
        """Send a Connection.TuneOk frame."""
        # Tuning resolves any heartbeat callable and negotiates an integral
        # timeout before this is sent.
        heartbeat = self.params.heartbeat
        assert heartbeat is not None and not callable(heartbeat)

        self._send_method(
            0,
            spec.Connection.TuneOk(self.params.channel_max,
                                   self.params.frame_max, heartbeat))

    def _send_frame(
        self, frame_value: (frame.Frame | frame.ProtocolHeader)) -> None:
        """
        This appends the fully generated frame to send to the broker to the output buffer which will
        be then sent via the connection adapter.

        :param frame_value: The frame to write
        :raises exceptions.ConnectionClosed:
        """
        if self.is_closed:
            LOGGER.error('Attempted to send frame when closed')
            raise exceptions.ConnectionWrongStateError(
                'Attempted to send a frame on closed connection.')

        marshaled_frame = frame_value.marshal()
        self._output_marshaled_frames([marshaled_frame])

    def _send_method(
            self,
            channel_number: int,
            method: amqp_object.Method,
            content: tuple[spec.BasicProperties, bytes] | None = None) -> None:
        """
        Constructs a RPC method frame and then sends it to the broker.

        :param channel_number: The channel number for the frame
        :param method: The method to send
        :param content: If set, is a content frame, is tuple of properties and body.
        """
        if content:
            self._send_message(channel_number, method, content)
        else:
            self._send_frame(frame.Method(channel_number, method))

    def _send_message(self, channel_number: int,
                      method_frame: amqp_object.Method,
                      content: tuple[spec.BasicProperties, bytes]) -> None:
        """
        Publish a message.

        :param channel_number: The channel number for the frame
        :param method_frame: The method frame to send
        :param content: A content frame, which is tuple of properties and body.
        """
        self._output_marshaled_frames(
            self._marshal_message(channel_number, method_frame, content))

    def _marshal_message(
            self, channel_number: int, method_frame: amqp_object.Method,
            content: tuple[spec.BasicProperties, bytes]) -> list[bytes]:
        """
        Marshal a message's method, header and body frames without sending them.

        Reads only the negotiated frame size, so it may run on any thread once the connection is
        open.

        :param channel_number: The channel number for the frames
        :param method_frame: The method frame to send
        :param content: A content frame, which is tuple of properties and body.
        :returns: The marshaled frames, in sending order
        """
        body: bytes | memoryview
        if type(content[1]) is bytes:
            body = memoryview(content[1])
            length = body.nbytes
        else:
            body = content[1]
            length = len(body)
        marshaled_body_frames = []

        # Marshal everything before any of it is output, so a marshaling error
        # sends nothing.
        frame_method = frame.Method(channel_number, method_frame)
        frame_header = frame.Header(channel_number, length, content[0])
        marshaled_body_frames.append(frame_method.marshal())
        marshaled_body_frames.append(frame_header.marshal())

        if content[1]:
            for start in range(0, length, self._body_max_length):
                end = min(start + self._body_max_length, length)
                fragment = body[start:end]
                marshaled_body_frames.append(
                    frame._marshal_body_frame(channel_number, fragment))

        return marshaled_body_frames

    def _set_connection_state(self, connection_state: int) -> None:
        """
        Set the connection state.

        :param connection_state: The connection state to set
        """
        LOGGER.debug('New Connection state: %s (prev=%s)',
                     self._STATE_NAMES[connection_state],
                     self._STATE_NAMES[self.connection_state])

        self.connection_state = connection_state

    def _set_server_information(
            self, method_frame: frame.Method[spec.Connection.Start]) -> None:
        """
        Set the server properties and capabilities.

        :param method_frame: The Connection.Start frame
        """
        self.server_properties = method_frame.method.server_properties  # pyright: ignore[reportAttributeAccessIssue]
        assert self.server_properties is not None
        # Note: 'capabilities' is deliberately kept in server_properties.
        # Code that removed it never worked (it used hasattr on a dict, dead
        # since 2011), so callers have always seen the key there; removing it
        # now would break them.
        self.server_capabilities = self.server_properties.get(
            'capabilities', {})

    def _output_marshaled_frames(self,
                                 marshaled_frames: Sequence[bytes]) -> None:
        """
        Output list of marshaled frames to buffer and update stats.

        :param marshaled_frames: A list of frames marshaled to bytes
        """
        for marshaled_frame in marshaled_frames:
            self.bytes_sent += len(marshaled_frame)
            self.frames_sent += 1
            self._adapter_emit_data(marshaled_frame)
