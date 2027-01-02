"""Implements `AMQPConnectionWorkflow` - the default workflow of performing
multiple TCP/[SSL]/AMQP connection attempts with timeouts and retries until one
succeeds or all attempts fail.

Defines the interface `AbstractAMQPConnectionWorkflow` that facilitates
implementing custom connection workflows.

"""

from __future__ import annotations

import abc
import functools
import logging
import socket
from typing import TYPE_CHECKING, Any, Callable, Iterator, Sequence, Tuple, Union, cast

import pika._utils
import pika.connection
import pika.exceptions
import pika.tcp_socket_opts
from pika import __version__
from pika._utils import override

if TYPE_CHECKING:
    from pika.adapters.utils import nbio_interface

    ADDRESS_INFO = Tuple[socket.AddressFamily, socket.SocketKind, int, str,
                         Union[Tuple[str, int], Tuple[str, int, int, int],
                               Tuple[int, bytes]]]

_LOG = logging.getLogger(__name__)


class AMQPConnectorException(Exception):
    """Base exception for this module."""


class AMQPConnectorStackTimeout(AMQPConnectorException):
    """Overall TCP/[SSL]/AMQP stack connection attempt timed out."""


class AMQPConnectorAborted(AMQPConnectorException):
    """Asynchronous request was aborted."""


class AMQPConnectorWrongState(AMQPConnectorException):
    """AMQPConnector operation requested in wrong state, such as aborting after completion was
    reported.
    """


class AMQPConnectorPhaseErrorBase(AMQPConnectorException):
    """Wrapper for exception that occurred during a particular bring-up phase."""

    def __init__(self,
                 exception: BaseException,
                 *args: Any,
                 host: str | None = None,
                 port: int | None = None) -> None:
        """

        :param exception: error that occurred while waiting for a
            subclass-specific protocol bring-up phase to complete.
        :param args: args for parent class
        :param host: hostname or IP of the broker that failed
        :param port: port of the broker that failed
        """
        super().__init__(*args)
        self.exception = exception
        self.host = host
        self.port = port

    @override
    def __repr__(self) -> str:
        if self.host is not None:
            return (f'{self.__class__.__name__}: {self.exception!r}'
                    f' (host={self.host!r}, port={self.port})')
        return f'{self.__class__.__name__}: {self.exception!r}'


class AMQPConnectorSocketConnectError(AMQPConnectorPhaseErrorBase):
    """Error connecting TCP socket to remote peer."""


class AMQPConnectorTransportSetupError(AMQPConnectorPhaseErrorBase):
    """Error setting up transport after TCP connected but before AMQP handshake."""


class AMQPConnectorAMQPHandshakeError(AMQPConnectorPhaseErrorBase):
    """Error during AMQP handshake."""


class AMQPConnectionWorkflowAborted(AMQPConnectorException):
    """AMQP Connection workflow was aborted."""


class AMQPConnectionWorkflowWrongState(AMQPConnectorException):
    """AMQP Connection Workflow operation requested in wrong state, such as aborting after
    completion was reported.
    """


class AMQPConnectionWorkflowFailed(AMQPConnectorException):
    """Indicates that AMQP connection workflow failed."""

    def __init__(self, exceptions: Sequence[BaseException], *args: Any) -> None:
        """
        :param exceptions: Exceptions that occurred during the
            workflow.
        :param args: args to pass to base class

        """
        super().__init__(*args)
        self.exceptions = tuple(exceptions)

    @override
    def __repr__(self) -> str:
        return (
            f'{self.__class__.__name__}: {len(self.exceptions)} exceptions in all; last exception - {self.exceptions[-1]!r}; first '
            f'exception - {self.exceptions[0] if len(self.exceptions) > 1 else None!r}'
        )


class AMQPConnector:
    """Performs a single TCP/[SSL]/AMQP connection workflow."""

    _STATE_INIT = 0  # start() hasn't been called yet
    _STATE_TCP = 1  # TCP/IP connection establishment
    _STATE_TRANSPORT = 2  # [SSL] and transport linkup
    _STATE_AMQP = 3  # AMQP connection handshake
    _STATE_TIMEOUT = 4  # overall TCP/[SSL]/AMQP timeout
    _STATE_ABORTING = 5  # abort() called - aborting workflow
    _STATE_DONE = 6  # result reported to client

    def __init__(self,
                 conn_factory: Callable[[pika.connection.Parameters],
                                        nbio_interface.AbstractStreamProtocol],
                 nbio: nbio_interface.AbstractIOServices) -> None:
        """

        :param conn_factory: A function that takes
            `pika.connection.Parameters` as its only arg and returns a brand new
            `pika.connection.Connection`-based adapter instance each time it is
            called. The factory must instantiate the connection with
            `internal_connection_workflow=False`.
        :param nbio:

        """
        self._conn_factory: Callable[
            [pika.connection.Parameters],
            nbio_interface.AbstractStreamProtocol] | None = conn_factory
        self._nbio: nbio_interface.AbstractIOServices | None = nbio
        self._addr_record: tuple | None = None
        self._conn_params: pika.connection.Parameters | None = None
        self._on_done: Callable[[pika.connection.Connection | BaseException],
                                None] | None = None
        # TCP connection timeout
        self._tcp_timeout_ref: nbio_interface.AbstractTimerReference | None = None
        # Overall TCP/[SSL]/AMQP timeout
        self._stack_timeout_ref: nbio_interface.AbstractTimerReference | None = None
        # Current task
        self._task_ref: (nbio_interface.AbstractTimerReference |
                         nbio_interface.AbstractIOReference | None) = None
        self._sock: socket.socket | None = None
        self._amqp_conn: pika.connection.Connection | None = None

        self._state = self._STATE_INIT

    def start(
        self, addr_record: tuple, conn_params: pika.connection.Parameters,
        on_done: Callable[[pika.connection.Connection | BaseException], None]
    ) -> None:
        """
        Asynchronously perform a single TCP/[SSL]/AMQP connection attempt.

        :param addr_record: a single resolved address record compatible
            with `socket.getaddrinfo()` format.
        :param conn_params: Connection parameters to use for this connection.
        :param on_done: Function to call upon completion of the
            workflow: `on_done(pika.connection.Connection | BaseException)`. If
            exception, it's going to be one of the following:
                `AMQPConnectorSocketConnectError`
                `AMQPConnectorTransportSetupError`
                `AMQPConnectorAMQPHandshakeError`
                `AMQPConnectorAborted`
        """
        if self._state != self._STATE_INIT:
            raise AMQPConnectorWrongState(
                f'Already in progress or finished; state={self._state}')

        self._addr_record = addr_record
        self._conn_params = conn_params
        self._on_done = on_done

        assert self._nbio is not None
        assert self._conn_factory is not None

        # Create socket and initiate TCP/IP connection
        self._state = self._STATE_TCP
        try:
            self._sock = socket.socket(*self._addr_record[:3])
        except OSError as error:
            # Report from the I/O loop, and as a task so that `abort()` can cancel it.
            self._task_ref = self._nbio.call_later(
                0, functools.partial(self._on_tcp_connection_done, error))
            return
        self._sock.setsockopt(pika._utils.SOL_TCP, socket.TCP_NODELAY, 1)
        pika.tcp_socket_opts.set_sock_opts(self._conn_params.tcp_options,
                                           self._sock)
        self._sock.setblocking(False)

        addr = self._addr_record[4]
        _LOG.info('Pika version %s connecting to %r', __version__, addr)
        self._task_ref = self._nbio.connect_socket(
            self._sock, addr, on_done=self._on_tcp_connection_done)

        # Start socket connection timeout timer
        self._tcp_timeout_ref = None
        if self._conn_params.socket_timeout is not None:
            self._tcp_timeout_ref = self._nbio.call_later(
                self._conn_params.socket_timeout,
                self._on_tcp_connection_timeout)

        # Start overall TCP/[SSL]/AMQP stack connection timeout timer
        self._stack_timeout_ref = None
        if self._conn_params.stack_timeout is not None:
            self._stack_timeout_ref = self._nbio.call_later(
                self._conn_params.stack_timeout, self._on_overall_timeout)

    def abort(self) -> None:
        """
        Abort the workflow asynchronously.

        The completion callback will be called with an instance of AMQPConnectorAborted.

        NOTE: we can't cancel/close synchronously because aborting pika
        Connection and its transport requires an asynchronous operation.

        :raises AMQPConnectorWrongState: If called after completion has been
            reported or the workflow not started yet.
        """
        if self._state == self._STATE_INIT:
            raise AMQPConnectorWrongState('Cannot abort before starting.')

        if self._state == self._STATE_DONE:
            raise AMQPConnectorWrongState(
                'Cannot abort after completion was reported')

        self._state = self._STATE_ABORTING
        self._deactivate()

        assert self._conn_params is not None
        assert self._nbio is not None
        _LOG.info(
            'AMQPConnector: beginning client-initiated asynchronous '
            'abort; %r/%s', self._conn_params.host, self._addr_record)

        if self._amqp_conn is None:
            _LOG.debug('AMQPConnector.abort(): no connection, so just '
                       'scheduling completion report via I/O loop.')
            self._nbio.add_callback_threadsafe(
                functools.partial(self._report_completion_and_cleanup,
                                  AMQPConnectorAborted()))
        else:
            if not self._amqp_conn.is_closing:
                # Initiate close of AMQP connection and wait for asynchronous
                # callback from the Connection instance before reporting
                # completion to client
                _LOG.debug('AMQPConnector.abort(): closing Connection.')
                self._amqp_conn.close(
                    320, 'Client-initiated abort of AMQP Connection Workflow.')
            else:
                # It's already closing, must be due to our timeout processing,
                # so we'll just piggy back on the callback it registered
                _LOG.debug('AMQPConnector.abort(): closing of Connection was '
                           'already initiated.')
                assert self._state == self._STATE_TIMEOUT, (
                    f'Connection is closing, but not in TIMEOUT state; state={self._state}'
                )

    def _close(self) -> None:
        """
        Cancel asynchronous tasks and clean up to assist garbage collection.

        Transition to STATE_DONE.
        """
        self._deactivate()

        if self._sock is not None:
            self._sock.close()
            self._sock = None

        self._conn_factory = None
        self._nbio = None
        self._addr_record = None
        self._on_done = None

        self._state = self._STATE_DONE

    def _deactivate(self) -> None:
        """Cancel asynchronous tasks."""
        # NOTE: self._amqp_conn requires special handling as it doesn't support
        # synchronous closing. We special-case it elsewhere in the code where
        # needed.
        assert self._amqp_conn is None, (
            f'_deactivate called with self._amqp_conn not None; state={self._state}'
        )

        if self._tcp_timeout_ref is not None:
            self._tcp_timeout_ref.cancel()
            self._tcp_timeout_ref = None

        if self._stack_timeout_ref is not None:
            self._stack_timeout_ref.cancel()
            self._stack_timeout_ref = None

        if self._task_ref is not None:
            self._task_ref.cancel()
            self._task_ref = None

    def _report_completion_and_cleanup(
        self, result: (pika.connection.Connection | BaseException)) -> None:
        """
        Clean up and invoke client's `on_done` callback.

        :param result: value to pass to user's `on_done` callback.
        """
        if isinstance(result, BaseException):
            _LOG.error('AMQPConnector - reporting failure: %r', result)
        else:
            _LOG.info('AMQPConnector - reporting success: %r', result)

        assert self._on_done is not None
        on_done = self._on_done
        self._close()

        on_done(result)

    def _on_tcp_connection_timeout(self) -> None:
        """
        Handle TCP connection timeout.

        Reports AMQPConnectorSocketConnectError with socket.timeout inside.
        """
        assert self._conn_params is not None
        self._tcp_timeout_ref = None

        error = AMQPConnectorSocketConnectError(socket.timeout(
            f'TCP connection attempt timed out: {self._conn_params.host!r}/{self._addr_record}'
        ),
                                                host=self._conn_params.host,
                                                port=self._conn_params.port)
        self._report_completion_and_cleanup(error)

    def _on_overall_timeout(self) -> None:
        """
        Handle overall TCP/[SSL]/AMQP connection attempt timeout by reporting `Timeout` error to the
        client.

        Reports AMQPConnectorSocketConnectError if timeout occurred during     socket TCP connection
        attempt. Reports AMQPConnectorTransportSetupError if timeout occurred during     tramsport
        [SSL] setup attempt. Reports AMQPConnectorAMQPHandshakeError if timeout occurred during AMQP
        handshake.
        """
        assert self._conn_params is not None
        self._stack_timeout_ref = None

        prev_state = self._state
        self._state = self._STATE_TIMEOUT

        if prev_state == self._STATE_AMQP:
            msg = (
                f'Timeout while setting up AMQP to {self._conn_params.host!r}/{self._addr_record}; ssl={bool(self._conn_params.ssl_options)}'
            )
            _LOG.error(msg)
            # Initiate close of AMQP connection and wait for asynchronous
            # callback from the Connection instance before reporting completion
            # to client
            assert self._amqp_conn is not None
            assert not self._amqp_conn.is_open, f'Unexpected open state of {self._amqp_conn!r}'
            if not self._amqp_conn.is_closing:
                self._amqp_conn.close(320, msg)
            return

        if prev_state == self._STATE_TCP:
            error: Exception = AMQPConnectorSocketConnectError(
                AMQPConnectorStackTimeout(
                    f'Timeout while connecting socket to {self._conn_params.host!r}/{self._addr_record}'
                ),
                host=self._conn_params.host,
                port=self._conn_params.port)
        else:
            assert prev_state == self._STATE_TRANSPORT
            error = AMQPConnectorTransportSetupError(AMQPConnectorStackTimeout(
                f'Timeout while setting up transport to {self._conn_params.host!r}/{self._addr_record}; ssl={bool(self._conn_params.ssl_options)}'
            ),
                                                     host=self._conn_params.
                                                     host,
                                                     port=self._conn_params.port
                                                    )

        self._report_completion_and_cleanup(error)

    def _on_tcp_connection_done(self, exc: BaseException | None) -> None:
        """
        Handle completion of asynchronous socket connection attempt.

        Reports AMQPConnectorSocketConnectError if TCP socket connection     failed.

        :param exc: None on success; exception object on failure
        """
        assert self._conn_params is not None
        assert self._nbio is not None
        assert self._conn_factory is not None

        self._task_ref = None
        if self._tcp_timeout_ref is not None:
            self._tcp_timeout_ref.cancel()
            self._tcp_timeout_ref = None

        if exc is not None:
            _LOG.error('TCP Connection attempt failed: %r; dest=%r', exc,
                       self._addr_record)
            self._report_completion_and_cleanup(
                AMQPConnectorSocketConnectError(exc,
                                                host=self._conn_params.host,
                                                port=self._conn_params.port))
            return

        assert self._sock is not None

        # We succeeded in making a TCP/IP connection to the server
        _LOG.debug('TCP connection to broker established: %r.', self._sock)

        # Now set up the transport
        self._state = self._STATE_TRANSPORT

        ssl_context = server_hostname = None
        if self._conn_params.ssl_options is not None:
            ssl_context = self._conn_params.ssl_options.context
            server_hostname = self._conn_params.ssl_options.server_hostname
            if server_hostname is None:
                server_hostname = self._conn_params.host

        self._task_ref = self._nbio.create_streaming_connection(
            protocol_factory=functools.partial(self._conn_factory,
                                               self._conn_params),
            sock=self._sock,
            ssl_context=ssl_context,
            server_hostname=server_hostname,
            on_done=self._on_transport_establishment_done)

        self._sock = None

    def _on_transport_establishment_done(
        self,
        result: (tuple[nbio_interface.AbstractStreamTransport,
                       nbio_interface.AbstractStreamProtocol] | BaseException)
    ) -> None:
        """Handle asynchronous completion of
        `AbstractIOServices.create_streaming_connection()`

        Reports AMQPConnectorTransportSetupError if transport ([SSL]) setup
            failed.

        :param result: On success, a two-tuple
            (transport, protocol); on failure, exception instance.

        """
        assert self._conn_params is not None

        self._task_ref = None

        if isinstance(result, BaseException):
            _LOG.error(
                'Attempt to create the streaming transport failed: %r; '
                '%r/%s; ssl=%s', result, self._conn_params.host,
                self._addr_record, bool(self._conn_params.ssl_options))
            self._report_completion_and_cleanup(
                AMQPConnectorTransportSetupError(result,
                                                 host=self._conn_params.host,
                                                 port=self._conn_params.port))
            return

        # We succeeded in setting up the streaming transport!
        # result is a two-tuple (transport, protocol)
        _LOG.info('Streaming transport linked up: %r.', result)
        assert isinstance(result, tuple)
        # The protocol is pika's _StreamingProtocolShim, which delegates to the
        # Connection it wraps (via __getattr__); treat it as that Connection.
        _transport, protocol = result
        self._amqp_conn = cast('pika.connection.Connection', protocol)

        # AMQP handshake is in progress - initiated during transport link-up
        self._state = self._STATE_AMQP
        # We explicitly remove default handler because it raises an exception.
        assert self._amqp_conn is not None
        self._amqp_conn.add_on_open_error_callback(self._on_amqp_handshake_done,
                                                   remove_default=True)
        self._amqp_conn.add_on_open_callback(self._on_amqp_handshake_done)

    def _on_amqp_handshake_done(self,
                                connection: pika.connection.Connection,
                                error: BaseException | None = None) -> None:
        """
        Handle completion of AMQP connection handshake attempt.

        NOTE: we handle two types of callbacks - success with just connection
        arg as well as the open-error callback with connection and error

        Reports AMQPConnectorAMQPHandshakeError if AMQP handshake failed.

        :param connection: AMQP connection instance from the callback.
        :param error: None on success, otherwise failure
        """
        assert self._conn_params is not None

        _LOG.debug(
            'AMQPConnector: AMQP handshake attempt completed; state=%s; '
            'error=%r; %r/%s', self._state, error, self._conn_params.host,
            self._addr_record)

        # Don't need it any more; and _deactivate() checks that it's None
        self._amqp_conn = None

        if self._state == self._STATE_ABORTING:
            # Client-initiated abort takes precedence over timeout
            result: (BaseException |
                     pika.connection.Connection) = AMQPConnectorAborted()
        elif self._state == self._STATE_TIMEOUT:
            result = AMQPConnectorAMQPHandshakeError(AMQPConnectorStackTimeout(
                f'Timeout during AMQP handshake{self._conn_params.host!r}/{self._addr_record}; ssl={bool(self._conn_params.ssl_options)}'
            ),
                                                     host=self._conn_params.
                                                     host,
                                                     port=self._conn_params.port
                                                    )
        elif self._state == self._STATE_AMQP:
            if error is None:
                _LOG.debug(
                    'AMQPConnector: AMQP connection established for %r/%s: %r',
                    self._conn_params.host, self._addr_record, connection)
                result = connection
            else:
                _LOG.debug(
                    'AMQPConnector: AMQP connection handshake failed for '
                    '%r/%s: %r', self._conn_params.host, self._addr_record,
                    error)
                result = AMQPConnectorAMQPHandshakeError(
                    error,
                    host=self._conn_params.host,
                    port=self._conn_params.port)
        else:
            # We timed out or aborted and initiated closing of the connection,
            # but this callback snuck in
            _LOG.debug(
                'AMQPConnector: Ignoring AMQP handshake completion '
                'notification due to wrong state=%s; error=%r; conn=%r',
                self._state, error, connection)
            return

        self._report_completion_and_cleanup(result)


class AbstractAMQPConnectionWorkflow(abc.ABC):
    """Interface for implementing a custom TCP/[SSL]/AMQP connection workflow."""

    @abc.abstractmethod
    def start(
        self, connection_configs: Sequence[pika.connection.Parameters],
        connector_factory: Callable[..., Any], native_loop,
        on_done: Callable[[pika.connection.Connection | AMQPConnectorException],
                          None]
    ) -> None:
        """
        Asynchronously perform the workflow until success or all retries are exhausted.

        Called by the adapter.

        :param connection_configs: A sequence of one or more
            `pika.connection.Parameters`-based objects. Will attempt to connect
            using each config in the given order.
        :param connector_factory: call it without args to obtain a new
            instance of `AMQPConnector` for each connection attempt.
            See `AMQPConnector` for details.
        :param native_loop: Native I/O loop passed by app to the adapter or
            obtained by the adapter by default.
        :param on_done: Function to call upon completion of the
            workflow:
            `on_done(pika.connection.Connection |
                     AMQPConnectionWorkflowFailed |
                     AMQPConnectionWorkflowAborted)`.
            `Connection`-based adapter on success,
            `AMQPConnectionWorkflowFailed` on failure,
            `AMQPConnectionWorkflowAborted` if workflow was aborted.

        :raises AMQPConnectionWorkflowWrongState: If called in wrong state, such
            as after starting the workflow.
        """

    @abc.abstractmethod
    def abort(self) -> None:
        """
        Abort the workflow asynchronously.

        The completion callback will be called with an instance of AMQPConnectionWorkflowAborted.

        NOTE: we can't cancel/close synchronously because aborting pika
        Connection and its transport requires an asynchronous operation.

        :raises AMQPConnectionWorkflowWrongState: If called in wrong state, such
            as before starting or after completion has been reported.
        """


class AMQPConnectionWorkflow(AbstractAMQPConnectionWorkflow):
    """
    Implements Pika's default workflow for performing multiple TCP/[SSL]/AMQP connection attempts
    with timeouts and retries until one succeeds or all attempts fail.

    The workflow:
        while not success and retries remain:
            1. For each given config (pika.connection.Parameters object):
                A. Perform DNS resolution of the config's host.
                B. Attempt to establish TCP/[SSL]/AMQP for each resolved address
                   until one succeeds, in which case we're done.
            2. If all configs failed but retries remain, resume from beginning
               after the given retry pause. NOTE: failure of DNS resolution
               is equivalent to one cycle and will be retried after the pause
               if retries remain.
    """

    _SOCK_TYPE = socket.SOCK_STREAM
    _IPPROTO = socket.IPPROTO_TCP

    _STATE_INIT = 0
    _STATE_ACTIVE = 1
    _STATE_ABORTING = 2
    _STATE_DONE = 3

    def __init__(self, _until_first_amqp_attempt: bool = False) -> None:
        """
        :param _until_first_amqp_attempt: INTERNAL USE ONLY; ends workflow
            after first AMQP handshake attempt, regardless of outcome (success
            or failure). The automatic connection logic in
            `pika.connection.Connection` enables this because it's not
            designed/tested to reset all state properly to handle more than one
            AMQP handshake attempt.

        TODO: Do we need getaddrinfo timeout?
        TODO: Would it be useful to implement exponential back-off?

        """
        self._attempts_remaining: int | None = None
        self._retry_pause: float | None = None
        self._until_first_amqp_attempt = _until_first_amqp_attempt

        # Provided by set_io_services()
        self._nbio: nbio_interface.AbstractIOServices | None = None

        # Current index within `_connection_configs`; initialized when
        # starting a new connection sequence.
        self._current_config_index: int | None = None

        self._connection_configs: Sequence[
            pika.connection.Parameters] | None = None
        self._connector_factory: Callable[..., Any] | None = None
        self._on_done: Callable[
            [pika.connection.Connection | AMQPConnectorException],
            None] | None = None

        self._connector: AMQPConnector | None = None

        self._task_ref: (
            nbio_interface.AbstractTimerReference |
            nbio_interface.AbstractIOReference |
            None) = None  # current cancelable asynchronous task or timer
        self._addrinfo_iter: Iterator[ADDRESS_INFO] | None = None

        # Exceptions from all failed connection attempts in this workflow
        self._connection_errors: list[BaseException] | None = []

        self._state = self._STATE_INIT

    def set_io_services(self, nbio: nbio_interface.AbstractIOServices) -> None:
        """
        Called by the conneciton adapter only on pika's `AMQPConnectionWorkflow` instance to provide
        it the adapter-specific `AbstractIOServices` object before calling the `start()` method.

        NOTE: Custom workflow implementations should use the native I/O loop
        directly because `AbstractIOServices` is private to Pika
        implementation and its interface may change without notice.

        :param nbio:
        """
        self._nbio = nbio

    @override
    def start(
        self, connection_configs: Sequence[pika.connection.Parameters],
        connector_factory: Callable[..., Any], native_loop,
        on_done: Callable[[pika.connection.Connection | AMQPConnectorException],
                          None]
    ) -> None:
        """
        Override `AbstractAMQPConnectionWorkflow.start()`.

        NOTE: This implementation uses `connection_attempts` and `retry_delay`
        values from the last element of the given `connection_configs` sequence
        as the overall number of connection attempts of the entire
        `connection_configs` sequence and pause between each sequence.

        :param connection_configs: A sequence of one or more
            `pika.connection.Parameters`-based objects.
        :param connector_factory: call it without args to obtain a new
            instance of `AMQPConnector` for each connection attempt. See
            `AMQPConnector` for details.
        :param native_loop: Native I/O loop passed by app to the adapter or
            obtained by the adapter by default.
        :param on_done: Function to call upon completion of the workflow.
            Signature: `on_done(pika.connection.Connection |
            AMQPConnectionWorkflowFailed |
            AMQPConnectionWorkflowAborted)`. `Connection`-based adapter on
            success, `AMQPConnectionWorkflowFailed` on failure,
            `AMQPConnectionWorkflowAborted` if workflow was aborted.
        """
        if self._state != self._STATE_INIT:
            raise AMQPConnectorWrongState(
                f'Already in progress or finished; state={self._state}')

        try:
            iter(connection_configs)
        except Exception as error:
            raise TypeError(
                f'connection_configs does not support iteration: {error!r}')
        if not connection_configs:
            raise ValueError(
                f'connection_configs is empty: {connection_configs!r}.')

        self._connection_configs = connection_configs
        self._connector_factory = connector_factory
        self._on_done = on_done

        self._attempts_remaining = connection_configs[-1].connection_attempts
        self._retry_pause = connection_configs[-1].retry_delay

        self._state = self._STATE_ACTIVE

        _LOG.debug('Starting AMQP Connection workflow asynchronously.')

        # Begin from our own I/O loop context to avoid calling back into client
        # from client's call here
        assert self._nbio is not None
        self._task_ref = self._nbio.call_later(
            0, functools.partial(self._start_new_cycle_async, first=True))

    @override
    def abort(self) -> None:
        """Override `AbstractAMQPConnectionWorkflow.abort()`."""
        if self._state == self._STATE_INIT:
            raise AMQPConnectorWrongState('Cannot abort before starting.')
        if self._state == self._STATE_DONE:
            raise AMQPConnectorWrongState(
                'Cannot abort after completion was reported')

        self._state = self._STATE_ABORTING
        self._deactivate()

        assert self._nbio is not None
        _LOG.info('AMQPConnectionWorkflow: beginning client-initiated '
                  'asynchronous abort.')

        if self._connector is None:
            _LOG.debug('AMQPConnectionWorkflow.abort(): no connector, so just '
                       'scheduling completion report via I/O loop.')
            self._nbio.add_callback_threadsafe(
                functools.partial(self._report_completion_and_cleanup,
                                  AMQPConnectionWorkflowAborted()))
        else:
            _LOG.debug('AMQPConnectionWorkflow.abort(): requesting '
                       'connector.abort().')
            self._connector.abort()

    def _close(self) -> None:
        """
        Cancel asynchronous tasks and clean up to assist garbage collection.

        Transition to _STATE_DONE.
        """
        self._deactivate()

        self._connection_configs = None
        self._nbio = None
        self._connector_factory = None
        self._on_done = None
        self._connector = None
        self._addrinfo_iter = None
        self._connection_errors = None

        self._state = self._STATE_DONE

    def _deactivate(self) -> None:
        """Cancel asynchronous tasks."""
        if self._task_ref is not None:
            self._task_ref.cancel()
            self._task_ref = None

    def _report_completion_and_cleanup(
        self, result: (pika.connection.Connection | AMQPConnectorException)
    ) -> None:
        """
        Clean up and invoke client's `on_done` callback.

        :param result: value to pass to user's `on_done` callback.
        """
        if isinstance(result, BaseException):
            _LOG.error('AMQPConnectionWorkflow - reporting failure: %r', result)
        else:
            _LOG.info('AMQPConnectionWorkflow - reporting success: %r', result)

        assert self._on_done is not None
        on_done = self._on_done
        self._close()

        on_done(result)

    def _start_new_cycle_async(self, first: bool) -> None:
        """
        Start a new workflow cycle (if any more attempts are left) beginning with the first
        Parameters object in self._connection_configs. If out of attempts, report
        `AMQPConnectionWorkflowFailed`.

        :param first: if True, don't delay; otherwise delay next attempt by `self._retry_pause`
            seconds.
        """
        self._task_ref = None

        assert self._attempts_remaining is not None
        assert self._retry_pause is not None
        assert self._nbio is not None
        assert self._connection_errors is not None
        assert self._attempts_remaining >= 0, self._attempts_remaining

        if self._attempts_remaining <= 0:
            error = AMQPConnectionWorkflowFailed(self._connection_errors)
            _LOG.error('AMQP connection workflow failed: %r.', error)
            self._report_completion_and_cleanup(error)
            return

        self._attempts_remaining -= 1
        _LOG.debug(
            'Beginning a new AMQP connection workflow cycle; attempts '
            'remaining after this: %s', self._attempts_remaining)

        self._current_config_index = None

        self._task_ref = self._nbio.call_later(
            0 if first else self._retry_pause, self._try_next_config_async)

    def _try_next_config_async(self) -> None:
        """
        Attempt to connect using the next Parameters config.

        If there are no more configs, start a new cycle.
        """
        assert self._connection_configs is not None
        assert self._nbio is not None

        self._task_ref = None

        if self._current_config_index is None:
            self._current_config_index = 0
        else:
            self._current_config_index += 1

        if self._current_config_index >= len(self._connection_configs):
            _LOG.debug('_try_next_config_async: starting a new cycle.')
            self._start_new_cycle_async(first=False)
            return

        params = self._connection_configs[self._current_config_index]

        _LOG.debug('_try_next_config_async: %r:%s', params.host, params.port)

        # Begin with host address resolution
        assert self._task_ref is None
        self._task_ref = self._nbio.getaddrinfo(
            host=params.host,
            port=params.port,
            socktype=self._SOCK_TYPE,
            proto=self._IPPROTO,
            on_done=self._on_getaddrinfo_async_done)

    def _on_getaddrinfo_async_done(
        self, addrinfos_or_exc: (list[ADDRESS_INFO] | BaseException)) -> None:
        """
        Handles completion callback from asynchronous `getaddrinfo()`.

        :param addrinfos_or_exc: resolved address records returned by `getaddrinfo()` or an
            exception object from failure.
        """
        assert self._connection_errors is not None

        self._task_ref = None

        if isinstance(addrinfos_or_exc, BaseException):
            _LOG.error('getaddrinfo failed: %r.', addrinfos_or_exc)
            self._connection_errors.append(addrinfos_or_exc)
            self._start_new_cycle_async(first=False)
            return

        _LOG.debug('getaddrinfo returned %s records', len(addrinfos_or_exc))
        self._addrinfo_iter = iter(addrinfos_or_exc)

        self._try_next_resolved_address()

    def _try_next_resolved_address(self) -> None:
        """
        Try connecting using next resolved address.

        If there aren't any left, continue with next Parameters config.
        """
        assert self._addrinfo_iter is not None
        assert self._connector_factory is not None
        assert self._connection_configs is not None
        assert self._current_config_index is not None

        try:
            addr_record = next(self._addrinfo_iter)
        except StopIteration:
            _LOG.debug(
                '_try_next_resolved_address: continuing with next config.')
            self._try_next_config_async()
            return

        _LOG.debug('Attempting to connect using address record %r', addr_record)

        self._connector = self._connector_factory()
        assert self._connector is not None

        self._connector.start(
            addr_record=addr_record,
            conn_params=self._connection_configs[self._current_config_index],
            on_done=self._on_connector_done)

    def _on_connector_done(
        self,
        conn_or_exc: (pika.connection.Connection | BaseException)) -> None:
        """
        Handle completion of connection attempt by `AMQPConnector`.

        :param conn_or_exc: See `AMQPConnector.start()` for exception details.
        """
        assert self._connection_errors is not None
        self._connector = None
        _LOG.debug('Connection attempt completed with %r', conn_or_exc)

        if isinstance(conn_or_exc, BaseException):
            self._connection_errors.append(conn_or_exc)

            if isinstance(conn_or_exc, AMQPConnectorAborted):
                assert self._state == self._STATE_ABORTING, (
                    f'Expected _STATE_ABORTING, but got {self._state!r}')

                self._report_completion_and_cleanup(
                    AMQPConnectionWorkflowAborted())
            elif (self._until_first_amqp_attempt and
                  isinstance(conn_or_exc, AMQPConnectorAMQPHandshakeError)):
                _LOG.debug('Ending AMQP connection workflow after first failed '
                           'AMQP handshake due to _until_first_amqp_attempt.')
                assert self._connection_errors is not None
                if isinstance(conn_or_exc.exception,
                              pika.exceptions.ConnectionOpenAborted):
                    result: AMQPConnectorException = (
                        AMQPConnectionWorkflowAborted())
                else:
                    result = AMQPConnectionWorkflowFailed(
                        self._connection_errors)

                self._report_completion_and_cleanup(result)
            else:
                self._try_next_resolved_address()
        else:
            # Success!
            self._report_completion_and_cleanup(conn_or_exc)
