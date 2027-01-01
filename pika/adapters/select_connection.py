"""A connection adapter that tries to use the best polling method for the platform pika is running
on.
"""

from __future__ import annotations

import abc
import collections
import heapq
import logging
import select
import socket
import sys
import threading
import time
from typing import TYPE_CHECKING, Any, Callable, Sequence

import pika._utils
from pika._utils import override
from pika.adapters.base_connection import BaseConnection
from pika.adapters.utils import nbio_interface
from pika.adapters.utils.selector_ioloop_adapter import (
    AbstractSelectorIOLoop,
    SelectorIOServicesAdapter,
)

if TYPE_CHECKING:
    from typing_extensions import TypedDict

    from pika import connection
    from pika.adapters.utils import connection_workflow

    class POLLER_PARAMS(TypedDict):
        get_wait_seconds: Callable[[], float | None]
        process_timeouts: Callable[[], None]


LOGGER = logging.getLogger(__name__)

# One of select, epoll, kqueue or poll
SELECT_TYPE = None


class SelectConnection(BaseConnection):
    """An asynchronous connection adapter that attempts to use the fastest event loop adapter for
    the given platform.
    """

    def __init__(
            self,
            parameters: connection.Parameters | None = None,
            on_open_callback: Callable[[connection.Connection], None] |
        None = None,
            on_open_error_callback: Callable[
                [connection.Connection, BaseException], None] | None = None,
            on_close_callback: Callable[[connection.Connection, BaseException],
                                        None] | None = None,
            custom_ioloop: nbio_interface.AbstractIOServices | IOLoop |
        None = None,
            internal_connection_workflow: bool = True) -> None:
        """
        Create a new instance of the Connection object.

        :param parameters: Connection parameters
        :param on_open_callback: Method to call on connection open
        :param on_open_error_callback: Callback (or None) with signature
            ``(Connection, BaseException) -> None``; called if the connection
            can't be established or connection establishment is interrupted by
            `Connection.close()`: on_open_error_callback(Connection, exception).
        :param on_close_callback: Callback (or None) with signature
            ``(Connection, BaseException) -> None``; called when a previously fully
            open connection is closed:
            `on_close_callback(Connection, exception)`, where `exception` is
            either an instance of `exceptions.ConnectionClosed` if closed by
            user or broker or exception of another type that describes the cause
            of connection failure.
        :param custom_ioloop: Provide a custom I/O Loop object.
        :param internal_connection_workflow: True for autonomous connection
            establishment which is default; False for externally-managed
            connection workflow via the `create_connection()` factory.
        :raises RuntimeError:
        """
        own_ioloop = None
        if isinstance(custom_ioloop, nbio_interface.AbstractIOServices):
            nbio = custom_ioloop
        else:
            if not custom_ioloop:
                custom_ioloop = own_ioloop = IOLoop()
            nbio = SelectorIOServicesAdapter(custom_ioloop)

        try:
            super().__init__(
                parameters,
                on_open_callback,
                on_open_error_callback,
                on_close_callback,
                nbio,
                internal_connection_workflow=internal_connection_workflow)
        except BaseException:
            if own_ioloop is not None:
                own_ioloop.close()
            raise

    @classmethod
    @override
    def create_connection(
        cls,
        connection_configs: Sequence[connection.Parameters],
        on_done: Callable[[(connection.Connection |
                            connection_workflow.AMQPConnectorException)], None],
        custom_ioloop: Any | None = None,
        workflow: connection_workflow.AbstractAMQPConnectionWorkflow |
        None = None
    ) -> connection_workflow.AbstractAMQPConnectionWorkflow:
        """
        :param connection_configs: One or more connection parameter objects
        :param on_done: Callback to report when connection workflow is done
        :param custom_ioloop: Optional custom IOLoop or nbio interface to use
            for the connection workflow
        :param workflow: Optional connection workflow instance to use; if None,
            a default workflow will be created
        """
        nbio = SelectorIOServicesAdapter(custom_ioloop or IOLoop())

        def connection_factory(params) -> SelectConnection:
            """
            Connection factory.

            :param params: Connection parameters
            """
            if params is None:
                raise ValueError('Expected pika.connection.Parameters '
                                 'instance, but got None in params arg.')
            return cls(parameters=params,
                       custom_ioloop=nbio,
                       internal_connection_workflow=False)

        return cls._start_connection_workflow(
            connection_configs=connection_configs,
            connection_factory=connection_factory,
            nbio=nbio,
            workflow=workflow,
            on_done=on_done)

    def _get_write_buffer_size(self) -> int:
        """
        :returns: Current size of output data buffered by the transport
        """
        assert self._transport is not None
        return self._transport.get_write_buffer_size()


class _Timeout:
    """Represents a timeout."""

    __slots__ = (
        'callback',
        'deadline',
    )

    def __init__(self, deadline: float, callback: Callable[[], None]) -> None:
        """
        :param deadline: timer expiration as non-negative epoch number
        :param callback: callback to call when timeout expires
        :raises ValueError, TypeError:
        """
        if deadline < 0:
            raise ValueError(
                f'deadline must be non-negative epoch number, but got {deadline!r}'
            )

        if not callable(callback):
            raise TypeError(
                f'callback must be a callable, but got {callback!r}')

        self.deadline = deadline
        self.callback: Callable[[], None] | None = callback

    @override
    def __eq__(self, other: object) -> bool:
        """NOTE: not supporting sort stability."""
        if isinstance(other, _Timeout):
            return self.deadline == other.deadline
        return NotImplemented

    @override
    def __ne__(self, other: object) -> bool:
        """NOTE: not supporting sort stability."""
        result = self.__eq__(other)
        if result is not NotImplemented:
            return not result
        return NotImplemented

    def __lt__(self, other: object) -> bool:
        """NOTE: not supporting sort stability."""
        if isinstance(other, _Timeout):
            return self.deadline < other.deadline
        return NotImplemented

    def __gt__(self, other: object) -> bool:
        """NOTE: not supporting sort stability."""
        if isinstance(other, _Timeout):
            return self.deadline > other.deadline
        return NotImplemented

    def __le__(self, other: object) -> bool:
        """NOTE: not supporting sort stability."""
        if isinstance(other, _Timeout):
            return self.deadline <= other.deadline
        return NotImplemented

    def __ge__(self, other: object) -> bool:
        """NOTE: not supporting sort stability."""
        if isinstance(other, _Timeout):
            return self.deadline >= other.deadline
        return NotImplemented


class _Timer:
    """Manage timeouts for use in ioloop."""

    # Cancellation count threshold for triggering garbage collection of
    # cancelled timers
    _GC_CANCELLATION_THRESHOLD = 1024

    def __init__(self) -> None:
        self._timeout_heap: list[_Timeout] | None = []
        # Number of canceled timeouts on heap; for scheduling garbage
        # collection of canceled timeouts
        self._num_cancellations = 0

    def close(self) -> None:
        """
        Release resources.

        Don't use the `_Timer` instance after closing it
        """
        # Eliminate potential reference cycles to aid garbage-collection
        if self._timeout_heap is not None:
            for timeout in self._timeout_heap:
                timeout.callback = None
            self._timeout_heap = None

    def call_later(self, delay: float, callback: Callable[[],
                                                          None]) -> _Timeout:
        """
        Schedule a one-shot timeout given delay seconds.

        NOTE: you may cancel the timer before dispatch of the callback. Timer
            Manager cancels the timer upon dispatch of the callback.

        :param delay: Non-negative number of seconds from now until
            expiration
        :param callback: The callback method, having the signature
            `callback()`

        :raises ValueError, TypeError
        """
        if self._timeout_heap is None:
            raise ValueError('Timeout closed before call')

        if delay < 0 or pika._utils.is_nan(delay):
            raise ValueError(
                f'call_later: delay must be non-negative, but got {delay!r}')

        now = pika._utils.time_now()

        timeout = _Timeout(now + delay, callback)

        heapq.heappush(self._timeout_heap, timeout)

        LOGGER.debug(
            'call_later: added timeout %r with deadline=%r and '
            'callback=%r; now=%s; delay=%s', timeout, timeout.deadline,
            timeout.callback, now, delay)

        return timeout

    def remove_timeout(self, timeout: _Timeout) -> None:
        """
        Cancel the timeout.

        :param timeout: The timer to cancel
        """
        # NOTE removing from the heap is difficult, so we just deactivate the
        # timeout and garbage-collect it at a later time; see discussion
        # in https://docs.python.org/library/heapq.html
        if timeout.callback is None:
            LOGGER.debug(
                'remove_timeout: timeout was already removed or called %r',
                timeout)
        else:
            LOGGER.debug(
                'remove_timeout: removing timeout %r with deadline=%r '
                'and callback=%r', timeout, timeout.deadline, timeout.callback)
            timeout.callback = None
            self._num_cancellations += 1

    def get_remaining_interval(self) -> float | None:
        """
        Get the interval to the next timeout expiration.

        :returns: non-negative number of seconds until next timer expiration; None if there are no
            timers
        """
        if self._timeout_heap:
            now = pika._utils.time_now()
            interval = max(0, self._timeout_heap[0].deadline - now)
        else:
            interval = None

        return interval

    def process_timeouts(self) -> None:
        """Process pending timeouts, invoking callbacks for those whose time has come."""
        if self._timeout_heap:
            now = pika._utils.time_now()

            # Remove ready timeouts from the heap now to prevent IO starvation
            # from timeouts added during callback processing
            ready_timeouts = []

            while self._timeout_heap and self._timeout_heap[0].deadline <= now:
                timeout = heapq.heappop(self._timeout_heap)
                if timeout.callback is not None:
                    ready_timeouts.append(timeout)
                else:
                    self._num_cancellations -= 1

            # Invoke ready timeout callbacks
            for index, timeout in enumerate(ready_timeouts):
                if timeout.callback is None:
                    # Must have been canceled from a prior callback
                    self._num_cancellations -= 1
                    continue

                callback = timeout.callback
                timeout.callback = None
                try:
                    callback()
                except BaseException:
                    # The loop may resume after the caller handles the error.
                    # Restore unprocessed timers, including cancellations.
                    if self._timeout_heap is not None:
                        for pending in ready_timeouts[index + 1:]:
                            heapq.heappush(self._timeout_heap, pending)
                    raise

            # Garbage-collect canceled timeouts if they exceed threshold
            if (self._num_cancellations >= self._GC_CANCELLATION_THRESHOLD and
                    self._num_cancellations > (len(self._timeout_heap) >> 1)):
                self._num_cancellations = 0
                self._timeout_heap = [
                    t for t in self._timeout_heap if t.callback is not None
                ]
                heapq.heapify(self._timeout_heap)


class PollEvents:
    """Event flags for I/O."""

    # Use epoll's constants to keep life easy
    READ = getattr(select, 'POLLIN', 0x01)  # available for read
    WRITE = getattr(select, 'POLLOUT', 0x04)  # available for write
    ERROR = getattr(select, 'POLLERR', 0x08)  # error on associated fd
    HANGUP = getattr(select, 'POLLHUP', 0x10)  # hangup on associated fd


class IOLoop(AbstractSelectorIOLoop):
    """
    I/O loop implementation that picks a suitable poller (`select`, `poll`, `epoll`, `kqueue`) to
    use based on platform.

    Implements the
    `pika.adapters.utils.selector_ioloop_adapter.AbstractSelectorIOLoop`
    interface.
    """

    # READ/WRITE/ERROR per `AbstractSelectorIOLoop` requirements
    READ = PollEvents.READ
    WRITE = PollEvents.WRITE
    ERROR = PollEvents.ERROR

    def __init__(self) -> None:
        self._timer = _Timer()

        # Callbacks requested via `add_callback`
        self._callbacks: collections.deque[Callable[
            [], None]] | list[Any] = collections.deque()

        self._poller = self._get_poller(self._get_remaining_interval,
                                        self.process_timeouts)

    @override
    def close(self) -> None:
        """
        Release IOLoop's resources.

        `IOLoop.close` must not be called while `IOLoop.start()` is running. After calling
        `close()`, no other interaction with the closed instance of `IOLoop` should be performed. A
        thread still waking the loop through `add_callback_threadsafe` closes its interrupt sockets
        when that wakeup finishes, rather than `close()` waiting for it.
        """
        if self._callbacks is not None:
            self._poller.close()
            self._timer.close()
            # Set _callbacks to empty list rather than None so that race from
            # another thread calling add_callback_threadsafe() won't result in
            # AttributeError
            self._callbacks = []

    @staticmethod
    def _get_poller(get_wait_seconds: Callable[[], float | None],
                    process_timeouts: Callable[[], None]) -> _PollerBase:
        """
        Determine the best poller to use for this environment and instantiate it.

        :param get_wait_seconds: Function for getting the maximum number of
                                 seconds to wait for IO for use by the poller
        :param process_timeouts: Function for processing timeouts for use by the
                                 poller

        :returns: The instantiated poller instance supporting `_PollerBase` API
        """
        poller: _PollerBase | None = None

        kwargs: POLLER_PARAMS = {
            'get_wait_seconds': get_wait_seconds,
            'process_timeouts': process_timeouts
        }

        def requested(name: str) -> bool:
            """Whether `SELECT_TYPE` permits the named poller."""
            return not SELECT_TYPE or SELECT_TYPE == name

        if hasattr(select, 'epoll') and requested('epoll'):
            LOGGER.debug('Using EPollPoller')
            poller = EPollPoller(**kwargs)

        if not poller and hasattr(select, 'kqueue') and requested('kqueue'):
            LOGGER.debug('Using KQueuePoller')
            poller = KQueuePoller(**kwargs)

        if (not poller and hasattr(select, 'poll') and
                hasattr(select.poll(), 'modify') and requested('poll')):
            LOGGER.debug('Using PollPoller')
            poller = PollPoller(**kwargs)

        if not poller:
            LOGGER.debug('Using SelectPoller')
            poller = SelectPoller(**kwargs)

        return poller

    @override
    def call_later(self, delay: float, callback: Callable[[],
                                                          None]) -> _Timeout:
        """
        Add the callback to the IOLoop timer to be called after delay seconds from the time of call
        on best-effort basis. Returns a handle to the timeout.

        :param delay: The number of seconds to wait to call callback
        :param callback: The callback method
        :returns: handle to the created timeout that may be passed to `remove_timeout()`
        """
        return self._timer.call_later(delay, callback)

    @override
    def remove_timeout(self, timeout_handle: _Timeout) -> None:
        """
        Remove a timeout.

        :param timeout_handle: Handle of timeout to remove
        """
        self._timer.remove_timeout(timeout_handle)

    def add_callback_threadsafe(self, callback: Callable[[], None]) -> None:
        """
        Requests a call to the given function as soon as possible in the context of this IOLoop's
        thread.

        NOTE: This is the only thread-safe method in IOLoop. All other
        manipulations of IOLoop must be performed from the IOLoop's thread.

        For example, a thread may request a call to the `stop` method of an
        ioloop that is running in a different thread via
        `ioloop.add_callback_threadsafe(ioloop.stop)`

        :param callback: The callback method
        """
        if not callable(callback):
            raise TypeError(
                f'callback must be a callable, but got {callback!r}')

        # NOTE: `deque.append` is atomic
        self._callbacks.append(callback)

        # Wake up the IOLoop which may be running in another thread
        self._poller.wake_threadsafe()

        LOGGER.debug('add_callback_threadsafe: added callback=%r', callback)

    # To satisfy `AbstractSelectorIOLoop` requirement
    add_callback = add_callback_threadsafe

    def process_timeouts(self) -> None:
        """
        [Extension] Process pending callbacks and timeouts, invoking those whose time has come.

        Internal use only.
        """
        # Avoid I/O starvation by postponing new callbacks to the next iteration
        assert isinstance(self._callbacks, collections.deque)
        for _ in range(len(self._callbacks)):
            callback = self._callbacks.popleft()
            LOGGER.debug('process_timeouts: invoking callback=%r', callback)
            callback()

        self._timer.process_timeouts()

    def _get_remaining_interval(self) -> float | None:
        """
        Get the remaining interval to the next callback or timeout expiration.

        :returns: non-negative number of seconds until next callback or timer expiration; None if
            there are no callbacks and timers
        """
        if self._callbacks:
            return 0

        return self._timer.get_remaining_interval()

    @override
    def add_handler(self, fd: int, handler: Callable[[int, int], None],
                    events: int) -> None:
        """
        Start watching the given file descriptor for events.

        :param fd: The file descriptor
        :param handler: When requested event(s) occur, `handler(fd, events)` will be called.
        :param events: The event mask using READ, WRITE, ERROR.
        """
        self._poller.add_handler(fd, handler, events)

    @override
    def update_handler(self, fd: int, events: int) -> None:
        """
        Changes the events we watch for.

        :param fd: The file descriptor
        :param events: The event mask using READ, WRITE, ERROR
        """
        self._poller.update_handler(fd, events)

    @override
    def remove_handler(self, fd: int) -> None:
        """
        Stop watching the given file descriptor for events.

        :param fd: The file descriptor
        """
        self._poller.remove_handler(fd)

    @override
    def start(self) -> None:
        """
        [API] Start the main poller loop.

        It will loop until requested to exit. See `IOLoop.stop`.
        """
        self._poller.start()

    @override
    def stop(self) -> None:
        """
        [API] Request exit from the ioloop.

        The loop is NOT guaranteed to stop before this method returns.

        To invoke `stop()` safely from a thread other than this IOLoop's thread, call it via
        `add_callback_threadsafe`; e.g.,

        `ioloop.add_callback_threadsafe(ioloop.stop)`
        """
        self._poller.stop()

    def activate_poller(self) -> None:
        """[Extension] Activate the poller."""
        self._poller.activate_poller()

    def deactivate_poller(self) -> None:
        """[Extension] Deactivate the poller."""
        self._poller.deactivate_poller()

    def poll(self) -> None:
        """[Extension] Wait for events of interest on registered file
        descriptors until an event of interest occurs or next timer deadline or
        `_PollerBase._MAX_POLL_TIMEOUT`, whichever is sooner, and dispatch the
        corresponding event handlers.

        """
        self._poller.poll()


class _PollerBase(abc.ABC):
    """Base class for select-based IOLoop implementations."""

    # Drop out of the poll loop every _MAX_POLL_TIMEOUT secs as a worst case;
    # this is only a backstop value; we will run timeouts when they are
    # scheduled.
    _MAX_POLL_TIMEOUT = 5

    # if the poller uses MS override with 1000
    POLL_TIMEOUT_MULT = 1

    def __init__(self, get_wait_seconds: Callable[[], float | None],
                 process_timeouts: Callable[[], None]) -> None:
        """
        :param get_wait_seconds: Function for getting the maximum number of
                                 seconds to wait for IO for use by the poller
        :param process_timeouts: Function for processing timeouts for use by the
                                 poller

        """
        self._get_wait_seconds = get_wait_seconds
        self._process_timeouts = process_timeouts

        # We guard access to the waking file descriptors to avoid races from
        # closing them while another thread is calling our `wake()` method.
        # Re-entrant: a signal handler that schedules a callback re-enters it on
        # the thread it interrupted (#1863).
        self._waking_mutex = threading.RLock()

        # fd-to-handler function mappings
        self._fd_handlers: dict[int, Callable[..., None]] | None = {}

        # event-to-fdset mappings
        self._fd_events: dict[int, set[int]] | None = {
            PollEvents.READ: set(),
            PollEvents.WRITE: set(),
            PollEvents.ERROR: set()
        }

        self._processing_fd_event_map: dict[int, int] | None = {}

        # Reentrancy tracker of the `start` method
        self._running = False

        # Set while `start` runs; see `wake_threadsafe`.
        self._thread: threading.Thread | None = None

        self._stopping = False

        # Set by `close`; see `_close_interrupt_pair`.
        self._close_requested = False

        # Create ioloop-interrupt socket pair and register read handler.
        r_interrupt, w_interrupt = self._get_interrupt_pair()
        self._r_interrupt: socket.socket | None = r_interrupt
        self._w_interrupt: socket.socket | None = w_interrupt
        self.add_handler(self._r_interrupt.fileno(), self._read_interrupt,
                         PollEvents.READ)

    def close(self) -> None:
        """
        Release poller's resources.

        `close()` must not be called while the poller's `start()` method is running. After calling
        `close()`, no other interaction with the closed poller instance should be performed. If
        another thread is waking the poller, that thread closes the interrupt socket pair once it is
        done, so `close()` never waits for it.
        """
        assert not self._running, 'Cannot call close() before start() unwinds.'

        try:
            if self._fd_handlers is not None:
                if self._r_interrupt is not None:
                    self.remove_handler(self._r_interrupt.fileno())
                self.deactivate_poller()
                self._fd_handlers = None
                self._fd_events = None
                self._processing_fd_event_map = None
        finally:
            self._close_requested = True
            self._close_interrupt_pair()

    def _close_interrupt_pair(self) -> None:
        """Close the interrupt socket pair, unless another thread holds `_waking_mutex`."""
        # Waiting could deadlock, as in `wake_threadsafe`. The flag is set before this try and
        # read after the holder releases, so one of the two always closes the pair.
        acquired = False
        try:
            acquired = self._waking_mutex.acquire(blocking=False)
            if acquired:
                # Cleared before closing, so a wakeup re-entering from a signal
                # handler returns instead of sending on a closed socket.
                pair = (self._r_interrupt, self._w_interrupt)
                self._r_interrupt = self._w_interrupt = None
                for sock in pair:
                    if sock is not None:
                        try:
                            sock.close()
                        except OSError as error:
                            LOGGER.warning(
                                'Failed to close an interrupt socket: %r',
                                error)
        finally:
            if acquired:
                self._waking_mutex.release()

    def wake_threadsafe(self) -> None:
        """
        Wake up the poller as soon as possible.

        As the name indicates, this method is thread-safe.
        """
        if self._running and threading.current_thread() is self._thread:
            # `close()` asserts the loop is not running, and the mutex's holder
            # may be the thread a signal handler interrupted to wait on us (#1863).
            self._send_wakeup()
            return

        try:
            with self._waking_mutex:
                self._send_wakeup()
        finally:
            if self._close_requested:
                self._close_interrupt_pair()

    def _send_wakeup(self) -> None:
        """Write a byte to the interrupt socket, if it is still open."""
        w_interrupt = self._w_interrupt
        if w_interrupt is None:
            return

        try:
            # Send byte to interrupt the poll loop, use send() instead of
            # os.write for Windows compatibility
            w_interrupt.send(b'X')
        except OSError as err:
            if self._w_interrupt is None:
                # A signal handler on this thread closed the poller mid-send.
                return
            if err.errno not in pika._utils.TRY_IO_AGAIN_SOCK_ERROR_CODES:
                raise
        except Exception as err:
            # There's nothing sensible to do here, we'll exit the interrupt
            # loop after POLL_TIMEOUT secs in worst case anyway.
            LOGGER.warning('Failed to send interrupt to poller: %s', err)
            raise

    def _get_max_wait(self) -> float:
        """
        Get the interval to the next timeout event, or a default interval.

        :returns: maximum number of self.POLL_TIMEOUT_MULT-scaled time units to wait for IO events
        """
        delay = self._get_wait_seconds()
        if delay is None:
            delay = self._MAX_POLL_TIMEOUT
        else:
            delay = min(delay, self._MAX_POLL_TIMEOUT)

        return delay * self.POLL_TIMEOUT_MULT

    def add_handler(self, fileno: int, handler: Callable[..., None],
                    events: int) -> None:
        """
        Add a new fileno to the set to be monitored.

        :param fileno: The file descriptor
        :param handler: What is called when an event happens
        :param events: The event mask using READ, WRITE, ERROR
        """
        assert self._fd_handlers is not None
        assert self._fd_events is not None
        self._fd_handlers[fileno] = handler
        self._set_handler_events(fileno, events)

        # Inform the derived class
        self._register_fd(fileno, events)

    def update_handler(self, fileno: int, events: int) -> None:
        """
        Set the events to the current events.

        :param fileno: The file descriptor
        :param events: The event mask using READ, WRITE, ERROR
        """
        # Record the change
        events_cleared, events_set = self._set_handler_events(fileno, events)

        # Inform the derived class
        self._modify_fd_events(fileno,
                               events=events,
                               events_to_clear=events_cleared,
                               events_to_set=events_set)

    def remove_handler(self, fileno: int) -> None:
        """
        Remove a file descriptor from the set.

        :param fileno: The file descriptor
        """
        assert self._fd_handlers is not None
        assert self._fd_events is not None
        assert self._processing_fd_event_map is not None
        try:
            del self._processing_fd_event_map[fileno]
        except KeyError:
            pass

        events_cleared, _ = self._set_handler_events(fileno, 0)
        del self._fd_handlers[fileno]

        # Inform the derived class
        self._unregister_fd(fileno, events_to_clear=events_cleared)

    def _set_handler_events(self, fileno: int, events: int) -> tuple[int, int]:
        """
        Set the handler's events to the given events; internal to `_PollerBase`.

        :param fileno: The file descriptor
        :param events: The event mask (READ, WRITE, ERROR)
        :returns: a 2-tuple (events_cleared, events_set)
        """
        assert self._fd_events is not None

        events_cleared = 0
        events_set = 0

        for evt in (PollEvents.READ, PollEvents.WRITE, PollEvents.ERROR):
            if events & evt:
                if fileno not in self._fd_events[evt]:
                    self._fd_events[evt].add(fileno)
                    events_set |= evt
            else:
                if fileno in self._fd_events[evt]:
                    self._fd_events[evt].discard(fileno)
                    events_cleared |= evt

        return events_cleared, events_set

    def activate_poller(self) -> None:
        """Activate the poller."""
        assert self._fd_events is not None

        # Activate the underlying poller and register current events
        self._init_poller()
        fd_to_events: dict[int, int] = collections.defaultdict(int)
        for event, file_descriptors in self._fd_events.items():
            for fileno in file_descriptors:
                fd_to_events[fileno] |= event

        for fileno, events in fd_to_events.items():
            self._register_fd(fileno, events)

    def deactivate_poller(self) -> None:
        """Deactivate the poller."""
        self._uninit_poller()

    def start(self) -> None:
        """
        Start the main poller loop.

        It will loop until requested to exit. This method is not reentrant and will raise an error
        if called recursively (pika/pika#1095)

        :raises: RuntimeError
        """
        if self._running:
            raise RuntimeError('IOLoop is not reentrant and is already running')

        LOGGER.debug('Entering IOLoop')
        self._thread = threading.current_thread()
        self._running = True

        try:
            self.activate_poller()
            # Run event loop
            while not self._stopping:
                self.poll()
                self._process_timeouts()
        finally:
            try:
                LOGGER.debug('Deactivating poller')
                self.deactivate_poller()
            finally:
                self._stopping = False
                self._running = False
                self._thread = None

    def stop(self) -> None:
        """
        Request exit from the ioloop.

        The loop is NOT guaranteed to stop before this method returns.
        """
        LOGGER.debug('Stopping IOLoop')
        self._stopping = True
        self.wake_threadsafe()

    @abc.abstractmethod
    def poll(self) -> None:
        """Wait for events on interested filedescriptors."""

    @abc.abstractmethod
    def _init_poller(self) -> None:
        """Notify the implementation to allocate the poller resource."""

    @abc.abstractmethod
    def _uninit_poller(self) -> None:
        """Notify the implementation to release the poller resource."""

    @abc.abstractmethod
    def _register_fd(self, fileno: int, events: int) -> None:
        """
        The base class invokes this method to notify the implementation to register the file
        descriptor with the polling object. The request must be ignored if the poller is not
        activated.

        :param fileno: The file descriptor
        :param events: The event mask (READ, WRITE, ERROR)
        """

    @abc.abstractmethod
    def _modify_fd_events(self, fileno: int, events: int, events_to_clear: int,
                          events_to_set: int) -> None:
        """
        The base class invokes this method to notify the implementation to modify an already
        registered file descriptor. The request must be ignored if the poller is not activated.

        :param fileno: The file descriptor
        :param events: absolute events (READ, WRITE, ERROR)
        :param events_to_clear: The events to clear (READ, WRITE, ERROR)
        :param events_to_set: The events to set (READ, WRITE, ERROR)
        """

    @abc.abstractmethod
    def _unregister_fd(self, fileno: int, events_to_clear: int) -> None:
        """
        The base class invokes this method to notify the implementation to unregister the file
        descriptor being tracked by the polling object. The request must be ignored if the poller is
        not activated.

        :param fileno: The file descriptor
        :param events_to_clear: The events to clear (READ, WRITE, ERROR)
        """

    def _dispatch_fd_events(self, fd_event_map: dict[int, int]) -> None:
        """
        Helper to dispatch callbacks for file descriptors that received events.

        Before doing so we re-calculate the event mask based on what is currently set in case it has
        been changed under our feet by a previous callback. We also take a store a refernce to the
        fd_event_map so that we can detect removal of an fileno during processing of another
        callback and not generate spurious callbacks on it.

        :param fd_event_map: Map of fds to events received on them.
        """
        assert self._processing_fd_event_map is not None
        assert self._fd_events is not None
        assert self._fd_handlers is not None

        # Reset the prior map; if the call is nested, this will suppress the
        # remaining dispatch in the earlier call.
        self._processing_fd_event_map.clear()

        self._processing_fd_event_map = fd_event_map

        for fileno in list(fd_event_map.keys()):
            if fileno not in fd_event_map:
                # the fileno has been removed from the map under our feet.
                continue

            events = fd_event_map[fileno]
            for evt in [PollEvents.READ, PollEvents.WRITE, PollEvents.ERROR]:
                if fileno not in self._fd_events[evt]:
                    events &= ~evt

            if events:
                handler = self._fd_handlers[fileno]
                handler(fileno, events)

    @staticmethod
    def _get_interrupt_pair() -> tuple[socket.socket, socket.socket]:
        """
        Create the non-blocking socket pair that interrupts the ioloop from another thread.

        POSIX gets a native `socket.socketpair()`. Windows has none, so it gets a loopback TCP pair
        from `pika._utils.nonblocking_socketpair`, which rejects a peer that is not its own client.
        """
        if pika._utils.ON_WINDOWS:
            return pika._utils.nonblocking_socketpair()
        # No listening socket, so nothing else can connect to the pair (#1820).
        pair = socket.socketpair()
        for sock in pair:
            sock.setblocking(False)
        return pair

    def _read_interrupt(self, _interrupt_fd: int, _events: int) -> None:
        """
        Read the interrupt byte(s).

        We ignore the event mask as we can ony get here if there's data to be read on our fd.

        :param _interrupt_fd: (unused) The file descriptor to read from
        :param _events: (unused) The events generated for this fd
        """
        assert self._r_interrupt is not None
        try:
            # NOTE Use recv instead of os.read for windows compatibility
            self._r_interrupt.recv(512)
        except OSError as err:
            if err.errno not in pika._utils.TRY_IO_AGAIN_SOCK_ERROR_CODES:
                raise


class SelectPoller(_PollerBase):
    """
    Default behavior is to use Select since it's the widest supported and has all of the methods we
    need for child classes as well.

    One should only need to override the update_handler and start methods for additional types.
    """

    # if the poller uses MS specify 1000
    POLL_TIMEOUT_MULT = 1

    @override
    def poll(self) -> None:
        """Wait for events of interest on registered file descriptors until an event of interest
        occurs or next timer deadline or _MAX_POLL_TIMEOUT, whichever is sooner, and dispatch the
        corresponding event handlers.
        """
        assert self._fd_events is not None

        if (self._fd_events[PollEvents.READ] or
                self._fd_events[PollEvents.WRITE] or
                self._fd_events[PollEvents.ERROR]):
            read, write, error = select.select(
                self._fd_events[PollEvents.READ],
                self._fd_events[PollEvents.WRITE],
                self._fd_events[PollEvents.ERROR], self._get_max_wait())
        else:
            # NOTE When called without any FDs, select fails on
            # Windows with error 10022, 'An invalid argument was
            # supplied'.
            time.sleep(self._get_max_wait())
            read, write, error = [], [], []

        # Build an event bit mask for each fileno we've received an event for
        fd_event_map: dict[int, int] = collections.defaultdict(int)
        for fd_set, evt in zip(
            (read, write, error),
            (PollEvents.READ, PollEvents.WRITE, PollEvents.ERROR)):
            for fileno in fd_set:
                fd_event_map[fileno] |= evt

        self._dispatch_fd_events(fd_event_map)

    @override
    def _init_poller(self) -> None:
        """Notify the implementation to allocate the poller resource."""

        # It's a no op in SelectPoller

    @override
    def _uninit_poller(self) -> None:
        """Notify the implementation to release the poller resource."""

        # It's a no op in SelectPoller

    @override
    def _register_fd(self, fileno: int, events: int) -> None:
        """
        The base class invokes this method to notify the implementation to register the file
        descriptor with the polling object. The request must be ignored if the poller is not
        activated.

        :param fileno: The file descriptor
        :param events: The event mask using READ, WRITE, ERROR
        """

        # It's a no op in SelectPoller

    @override
    def _modify_fd_events(self, fileno: int, events: int, events_to_clear: int,
                          events_to_set: int) -> None:
        """
        The base class invokes this method to notify the implementation to modify an already
        registered file descriptor. The request must be ignored if the poller is not activated.

        :param fileno: The file descriptor
        :param events: absolute events (READ, WRITE, ERROR)
        :param events_to_clear: The events to clear (READ, WRITE, ERROR)
        :param events_to_set: The events to set (READ, WRITE, ERROR)
        """

        # It's a no op in SelectPoller

    @override
    def _unregister_fd(self, fileno: int, events_to_clear: int) -> None:
        """
        The base class invokes this method to notify the implementation to unregister the file
        descriptor being tracked by the polling object. The request must be ignored if the poller is
        not activated.

        This is a no-op in SelectPoller.

        :param fileno: The file descriptor
        :param events_to_clear: The events to clear (READ, WRITE, ERROR)
        """


class KQueuePoller(_PollerBase):
    """
    KQueuePoller works on BSD based systems and is faster than select.

    `select.kqueue`, `select.kevent`, and the `KQ_*` constants exist only on BSD
    platforms, and typeshed declares them behind a `sys.platform` guard to match.
    Every method that touches them therefore opens with the same guard, which
    narrows the platform for the type checker and never fires at runtime:
    `_get_poller()` only constructs this class when `select.kqueue` exists.
    """

    def __init__(self, get_wait_seconds: Callable[[], float | None],
                 process_timeouts: Callable[[], None]) -> None:
        """Create an instance of the KQueuePoller."""
        # `Any` because the value is either `None` or a `select.kqueue` object,
        # a type the checker cannot name on platforms without that attribute.
        self._kqueue: Any = None
        super().__init__(get_wait_seconds, process_timeouts)

    @staticmethod
    def _map_event(kevent: Any) -> int:
        """
        Return the event type associated with a kevent object.

        :param kevent: a kevent object as returned by kqueue.control()
        """
        if sys.platform == 'linux' or sys.platform == 'win32':
            raise NotImplementedError('kqueue is available on BSD only.')

        mask = 0
        kq_filter_read = select.KQ_FILTER_READ
        kq_filter_write = select.KQ_FILTER_WRITE
        kq_ev_eof = select.KQ_EV_EOF
        kq_ev_error = select.KQ_EV_ERROR

        if kevent.filter == kq_filter_read:
            mask = PollEvents.READ
        elif kevent.filter == kq_filter_write:
            mask = PollEvents.WRITE
            if kevent.flags & kq_ev_eof:
                # May be set when the peer reader disconnects. We don't check
                # KQ_EV_EOF for KQ_FILTER_READ because in that case it may be
                # set before the remaining data is consumed from sockbuf.
                mask |= PollEvents.ERROR
        elif kevent.flags & kq_ev_error:
            mask = PollEvents.ERROR
        else:
            LOGGER.critical('Unexpected kevent: %s', kevent)

        return mask

    @override
    def poll(self) -> None:
        """Wait for events of interest on registered file descriptors until an event of interest
        occurs or next timer deadline or _MAX_POLL_TIMEOUT, whichever is sooner, and dispatch the
        corresponding event handlers.
        """
        assert self._kqueue is not None
        kevents = self._kqueue.control(None, 1000, self._get_max_wait())

        fd_event_map: dict[int, int] = collections.defaultdict(int)
        for event in kevents:
            fd_event_map[event.ident] |= self._map_event(event)

        self._dispatch_fd_events(fd_event_map)

    @override
    def _init_poller(self) -> None:
        """Notify the implementation to allocate the poller resource."""
        assert self._kqueue is None

        if sys.platform == 'linux' or sys.platform == 'win32':
            raise NotImplementedError('kqueue is available on BSD only.')

        self._kqueue = select.kqueue()

    @override
    def _uninit_poller(self) -> None:
        """Notify the implementation to release the poller resource."""
        if self._kqueue is not None:
            self._kqueue.close()
            self._kqueue = None

    @override
    def _register_fd(self, fileno: int, events: int) -> None:
        """
        The base class invokes this method to notify the implementation to register the file
        descriptor with the polling object. The request must be ignored if the poller is not
        activated.

        :param fileno: The file descriptor
        :param events: The event mask using READ, WRITE, ERROR
        """
        self._modify_fd_events(fileno,
                               events=events,
                               events_to_clear=0,
                               events_to_set=events)

    @override
    def _modify_fd_events(self, fileno: int, events: int, events_to_clear: int,
                          events_to_set: int) -> None:
        """
        The base class invokes this method to notify the implementation to modify an already
        registered file descriptor. The request must be ignored if the poller is not activated.

        :param fileno: The file descriptor
        :param events: absolute events (READ, WRITE, ERROR)
        :param events_to_clear: The events to clear (READ, WRITE, ERROR)
        :param events_to_set: The events to set (READ, WRITE, ERROR)
        """
        if self._kqueue is None:
            return

        if sys.platform == 'linux' or sys.platform == 'win32':
            raise NotImplementedError('kqueue is available on BSD only.')

        kevents = []

        if events_to_clear & PollEvents.READ:
            kevents.append(
                select.kevent(fileno,
                              filter=select.KQ_FILTER_READ,
                              flags=select.KQ_EV_DELETE))
        if events_to_set & PollEvents.READ:
            kevents.append(
                select.kevent(fileno,
                              filter=select.KQ_FILTER_READ,
                              flags=select.KQ_EV_ADD))
        if events_to_clear & PollEvents.WRITE:
            kevents.append(
                select.kevent(fileno,
                              filter=select.KQ_FILTER_WRITE,
                              flags=select.KQ_EV_DELETE))
        if events_to_set & PollEvents.WRITE:
            kevents.append(
                select.kevent(fileno,
                              filter=select.KQ_FILTER_WRITE,
                              flags=select.KQ_EV_ADD))

        self._kqueue.control(kevents, 0)

    @override
    def _unregister_fd(self, fileno: int, events_to_clear: int) -> None:
        """
        The base class invokes this method to notify the implementation to unregister the file
        descriptor being tracked by the polling object. The request must be ignored if the poller is
        not activated.

        :param fileno: The file descriptor
        :param events_to_clear: The events to clear (READ, WRITE, ERROR)
        """
        self._modify_fd_events(fileno,
                               events=0,
                               events_to_clear=events_to_clear,
                               events_to_set=0)


class PollPoller(_PollerBase):
    """
    Poll works on Linux and can have better performance than EPoll in certain scenarios.

    Both are faster than select.
    """

    POLL_TIMEOUT_MULT = 1000

    def __init__(self, get_wait_seconds: Callable[[], float | None],
                 process_timeouts: Callable[[], None]) -> None:
        """Create an instance of the PollPoller."""
        self._poll: Any = None
        super().__init__(get_wait_seconds, process_timeouts)

    @staticmethod
    def _create_poller() -> Any:
        # By name: `select.poll` is absent on Windows.
        return getattr(select, 'poll')()  # noqa: B009

    @override
    def poll(self) -> None:
        """Wait for events of interest on registered file descriptors until an event of interest
        occurs or next timer deadline or _MAX_POLL_TIMEOUT, whichever is sooner, and dispatch the
        corresponding event handlers.
        """
        events = self._poll.poll(self._get_max_wait())

        fd_event_map: dict[int, int] = collections.defaultdict(int)
        for fileno, event in events:
            # NOTE: On OS X, when poll() sets POLLHUP, it's mutually-exclusive with
            # POLLOUT and it doesn't seem to set POLLERR along with POLLHUP when
            # socket connection fails, for example. So, we need to at least add
            # POLLERR when we see POLLHUP
            if (event & PollEvents.HANGUP) and pika._utils.ON_OSX:
                event |= PollEvents.ERROR

            fd_event_map[fileno] |= event

        self._dispatch_fd_events(fd_event_map)

    @override
    def _init_poller(self) -> None:
        """Notify the implementation to allocate the poller resource."""
        assert self._poll is None

        self._poll = self._create_poller()

    @override
    def _uninit_poller(self) -> None:
        """Notify the implementation to release the poller resource."""
        if self._poll is not None:
            if hasattr(self._poll, 'close'):
                self._poll.close(
                )  # pyright: ignore[reportAttributeAccessIssue]

            self._poll = None

    @override
    def _register_fd(self, fileno: int, events: int) -> None:
        """
        The base class invokes this method to notify the implementation to register the file
        descriptor with the polling object. The request must be ignored if the poller is not
        activated.

        :param fileno: The file descriptor
        :param events: The event mask using READ, WRITE, ERROR
        """
        if self._poll is not None:
            self._poll.register(fileno, events)

    @override
    def _modify_fd_events(self, fileno: int, events: int, events_to_clear: int,
                          events_to_set: int) -> None:
        """
        The base class invokes this method to notify the implementation to modify an already
        registered file descriptor. The request must be ignored if the poller is not activated.

        :param fileno: The file descriptor
        :param events: absolute events (READ, WRITE, ERROR)
        :param events_to_clear: The events to clear (READ, WRITE, ERROR)
        :param events_to_set: The events to set (READ, WRITE, ERROR)
        """
        if self._poll is not None:
            self._poll.modify(fileno, events)

    @override
    def _unregister_fd(self, fileno: int, events_to_clear: int) -> None:
        """
        The base class invokes this method to notify the implementation to unregister the file
        descriptor being tracked by the polling object. The request must be ignored if the poller is
        not activated.

        :param fileno: The file descriptor
        :param events_to_clear: The events to clear (READ, WRITE, ERROR)
        """
        if self._poll is not None:
            self._poll.unregister(fileno)


class EPollPoller(PollPoller):
    """
    EPoll works on Linux and can have better performance than Poll in certain scenarios.

    Both are faster than select.
    """

    POLL_TIMEOUT_MULT = 1

    @staticmethod
    @override
    def _create_poller() -> Any:
        # By name: `select.epoll` is Linux-only.
        return getattr(select, 'epoll')()  # noqa: B009
