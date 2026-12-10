"""
`pika.adapters.asyncio_connection.AsyncioConnection` draining a prefilled queue.

Besides throughput and CPU, a run reports how late a 1 ms asyncio timer fires while deliveries
arrive, which is how long pika's delivery handling holds the event loop.
"""

from __future__ import annotations

import asyncio
import statistics
import sys
from typing import TYPE_CHECKING, Any

import pika
from benchmarks.clients.pika_blocking import session
from benchmarks.clients.pika_connection import parameters, prefill
from benchmarks.workloads import TIMEOUT, BenchmarkError, DrainCounter, Stopwatch, throughput
from pika.adapters.asyncio_connection import AsyncioConnection

if TYPE_CHECKING:
    from benchmarks.workloads import Broker, Workload

TIMER_INTERVAL = 0.001
CLOSE_TIMEOUT = 10.0


def version() -> str:
    """Return the version of the pika this run imported."""
    return pika.__version__


class LagSampler:
    """Record how late each 1 ms timer fires, re-arming it after every firing."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._deadline = 0.0
        self._handle: asyncio.Handle | None = None
        self.lateness: list[float] = []

    def start(self) -> None:
        """Arm the first timer."""
        self._arm()

    def stop(self) -> None:
        """Cancel the pending timer."""
        if self._handle is not None:
            self._handle.cancel()

    def p99_ms(self) -> float | None:
        """Return the 99th percentile lateness in ms, or None when no timer fired."""
        if len(self.lateness) < 2:
            return self.lateness[0] * 1000 if self.lateness else None
        return statistics.quantiles(self.lateness, n=100,
                                    method='inclusive')[98] * 1000

    def _arm(self) -> None:
        self._deadline = self._loop.time() + TIMER_INTERVAL
        self._handle = self._loop.call_at(self._deadline, self._fire)

    def _fire(self) -> None:
        self.lateness.append(max(0.0, self._loop.time() - self._deadline))
        self._arm()


class Drain:
    """Consume a prefilled queue with `auto_ack` on an `AsyncioConnection`, timing and checking
    it.
    """

    def __init__(self, loop: asyncio.AbstractEventLoop, params: Any, queue: str,
                 count: int, size: int) -> None:
        self.loop = loop
        self.params = params
        self.queue = queue
        self.counter = DrainCounter(count, size)
        self.done: asyncio.Future[None] = loop.create_future()
        self.closed: asyncio.Future[None] = loop.create_future()
        self.connection: Any = None
        self.sampler = LagSampler(loop)
        self.watch = Stopwatch()

    def run(self) -> dict[str, Any]:
        """Drain the queue and return the run's throughput, CPU time and p99 loop lag."""
        self.connection = AsyncioConnection(
            self.params,
            on_open_callback=self._on_open,
            on_open_error_callback=self._on_open_error,
            on_close_callback=self._on_close,
            custom_ioloop=self.loop)
        try:
            self.loop.run_until_complete(asyncio.wait_for(self.done, TIMEOUT))
        finally:
            self.sampler.stop()
            self._close()
        self.counter.finish()
        return {
            **throughput(self.counter.count, self.watch), 'lag_p99_ms':
                self.sampler.p99_ms()
        }

    def _close(self) -> None:
        if self.connection.is_closed:
            return
        if self.connection.is_open:
            self.connection.close()
        self.loop.run_until_complete(
            asyncio.wait_for(self.closed, CLOSE_TIMEOUT))

    def _fail(self, error: BaseException) -> None:
        if not self.done.done():
            self.done.set_exception(error)

    def _on_open(self, connection: Any) -> None:
        connection.channel(on_open_callback=self._on_channel)

    def _on_open_error(self, _connection: Any, error: BaseException) -> None:
        self._fail(BenchmarkError(f'could not open the connection: {error!r}'))

    def _on_close(self, _connection: Any, reason: BaseException) -> None:
        self._fail(BenchmarkError(f'the connection closed: {reason!r}'))
        if not self.closed.done():
            self.closed.set_result(None)

    def _on_channel(self, channel: Any) -> None:
        channel.add_on_close_callback(self._on_channel_close)
        self.sampler.start()
        self.watch.__enter__()
        channel.basic_consume(self.queue, self._on_message, auto_ack=True)

    def _on_channel_close(self, _channel: Any, reason: BaseException) -> None:
        self._fail(BenchmarkError(f'the channel closed: {reason!r}'))

    def _on_message(self, _channel: Any, _method: Any, _properties: Any,
                    body: bytes) -> None:
        if self.counter.add(body) and not self.done.done():
            self.watch.__exit__()
            self.done.set_result(None)


def new_loop() -> asyncio.AbstractEventLoop:
    """Create a selector event loop, which is what `AsyncioConnection` needs on Windows."""
    if sys.platform == 'win32':
        return asyncio.SelectorEventLoop()
    return asyncio.new_event_loop()


def drain(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Consume a prefilled queue with `auto_ack`, from `basic_consume` to the last delivery.

    The queue is filled and deleted through a `BlockingConnection`, outside the timed span.

    :param broker: Where to connect
    :param workload: What the queue holds
    :param queue: Queue to fill and drain
    """
    with session(broker, queue) as channel:
        prefill(channel, queue, workload)
        loop = new_loop()
        try:
            return Drain(loop, parameters(broker), queue, workload.count,
                         workload.size).run()
        finally:
            loop.close()
