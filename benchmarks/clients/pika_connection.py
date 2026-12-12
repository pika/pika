"""
`pika.Connection` in each workload.

Publishes pipeline: confirms are counted as they arrive and waited for once, after the last publish.
"""

from __future__ import annotations

import concurrent.futures
import contextlib
import itertools
import queue as queue_module
import threading
import time
from typing import TYPE_CHECKING, Any

import tenacity

import pika
from benchmarks.workloads import (
    QUEUE_ARGUMENTS,
    TIMEOUT,
    BenchmarkError,
    DrainCounter,
    Stopwatch,
    check_body,
    make_body,
    read_sequence,
    round_trips,
    throughput,
    until,
    wait_for_depth,
)
from pika import spec

if TYPE_CHECKING:
    from collections.abc import Generator

    from benchmarks.workloads import Broker, Workload

#: Soak settings: consumers slower than the publishers, behind small work queues, so the IOLoop
#: keeps blocking on a full pool and a queue capped by `x-max-length` keeps nacking publishes.
SOAK_CONSUMERS = 2
SOAK_CALLBACK_SECONDS = 0.0002
SOAK_WORK_QUEUE_MAXSIZE = 20
SOAK_PREFETCH = 200
SOAK_MAX_LENGTH = 20000
SOAK_CONFIRM_WINDOW = 500
SOAK_CLOSE_TIMEOUT = 60.0
SOAK_THREAD_EXIT_TIMEOUT = 10.0
SOAK_ARGUMENTS = {
    **QUEUE_ARGUMENTS, 'x-max-length': SOAK_MAX_LENGTH,
    'x-overflow': 'reject-publish'
}


def version() -> str:
    """Return the version of the pika this run imported."""
    return pika.__version__


def parameters(broker: Broker) -> pika.ConnectionParameters:
    """
    Build the connection parameters for `broker`.

    :param broker: Where to connect
    """
    context = broker.ssl_context()
    return pika.ConnectionParameters(
        host=broker.host,
        port=broker.port,
        virtual_host=broker.vhost,
        credentials=pika.PlainCredentials(broker.username, broker.password),
        ssl_options=pika.SSLOptions(context, broker.host) if context else None)


class ConfirmTracker:
    """
    Follow the broker's acks and nacks for one channel, whose delivery tags run from 1.

    A multiple ack or nack resolves every lower tag not yet resolved, so the tracker keeps the
    highest tag resolved that way plus the single confirms above it.
    """

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._floor = 0
        self._above: set[int] = set()
        self.nacked: set[int] = set()

    def on_confirm(self, method_frame: Any) -> None:
        """
        Record one Basic.Ack or Basic.Nack; the `confirm_delivery` callback.

        :param method_frame: The frame the broker sent
        """
        method = method_frame.method
        tag = method.delivery_tag
        nack = not isinstance(method, spec.Basic.Ack)
        with self._condition:
            if method.multiple:
                if nack:
                    self.nacked.update(t for t in range(self._floor + 1, tag +
                                                        1)
                                       if t not in self._above)
                self._above = {t for t in self._above if t > tag}
                self._floor = max(self._floor, tag)
            elif tag > self._floor:
                self._above.add(tag)
                if nack:
                    self.nacked.add(tag)
            self._condition.notify_all()

    @property
    def resolved(self) -> int:
        """Count the publishes the broker has acked or nacked."""
        return self._floor + len(self._above)

    def acked(self) -> set[int]:
        """Return the tags the broker acked."""
        with self._condition:
            tags = set(range(1, self._floor + 1)) | self._above
            return tags - self.nacked

    def has_room(self,
                 published: int,
                 window: int,
                 timeout: float = 0.1) -> bool:
        """
        Wait up to `timeout` for fewer than `window` of `published` publishes to be unresolved.

        :param published: Publishes made on the channel so far
        :param window: Unresolved publishes allowed
        :param timeout: Seconds to wait
        """
        with self._condition:
            return self._condition.wait_for(
                lambda: published - self.resolved < window, timeout)

    def wait(self, count: int, timeout: float = TIMEOUT) -> None:
        """
        Wait until the first `count` publishes are resolved, and raise if any was nacked.

        :param count: Publishes to wait for
        :param timeout: Seconds before giving up
        """
        with self._condition:
            if not self._condition.wait_for(lambda: self.resolved >= count,
                                            timeout):
                raise BenchmarkError(
                    f'{self.resolved} of {count} publishes confirmed after {timeout} s'
                )
        if self.nacked:
            raise BenchmarkError(
                f'the broker nacked {len(self.nacked)} publishes')


@contextlib.contextmanager
def session(broker: Broker, queue: str,
            **kwargs: Any) -> Generator[tuple[pika.Connection, Any]]:
    """
    Open a connection and a channel, declare `queue`, and delete it and close afterwards.

    :param broker: Where to connect
    :param queue: Queue to declare
    :param kwargs: Passed to `pika.Connection`
    """
    connection = pika.Connection(parameters(broker), **kwargs)
    try:
        channel = connection.channel()
        channel.queue_declare(queue, durable=True, arguments=QUEUE_ARGUMENTS)
        try:
            yield connection, channel
        finally:
            # Cleanup must not mask the run's own error; QUEUE_ARGUMENTS expires a leaked queue.
            with contextlib.suppress(Exception):
                connection.channel().queue_delete(queue)
    finally:
        connection.close()


def _publish_all(channel: Any, queue: str, body: bytes, count: int,
                 confirm: bool) -> None:
    tracker = ConfirmTracker()
    if confirm:
        channel.confirm_delivery(tracker.on_confirm)
    for _ in range(count):
        channel.basic_publish('', queue, body)
    if confirm:
        tracker.wait(count)
    else:
        # The broker answers a channel's frames in order, so this returns after every publish.
        channel.queue_declare(queue, passive=True)


def publish(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Publish `workload.count` messages, until the broker has received or confirmed all of them.

    :param broker: Where to connect
    :param workload: What to publish
    :param queue: Queue to publish to
    """
    body = make_body(0, workload.size)
    with session(broker, queue) as (_, channel), Stopwatch() as watch:
        _publish_all(channel, queue, body, workload.count, workload.confirm)
    return throughput(workload.count, watch)


def prefill(channel: Any, queue: str, workload: Workload) -> None:
    """
    Publish the numbered bodies a drain checks, and wait for all of them to be queued.

    :param channel: An open channel
    :param queue: Queue to fill
    :param workload: How many messages and how large
    """
    for sequence in range(workload.count):
        channel.basic_publish('', queue, make_body(sequence, workload.size))
    wait_for_depth(
        lambda: channel.queue_declare(queue, passive=True).method.message_count,
        workload.count)


def drain(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Consume a prefilled queue with `auto_ack`, from `basic_consume` to the last delivery.

    :param broker: Where to connect
    :param workload: What the queue holds
    :param queue: Queue to fill and drain
    """
    with session(broker, queue) as (_, channel):
        prefill(channel, queue, workload)
        counter = DrainCounter(workload.count, workload.size)
        done = threading.Event()

        def on_message(_channel: Any, _method: Any, _properties: Any,
                       body: bytes) -> None:
            if counter.add(body):
                done.set()

        with Stopwatch() as watch:
            channel.basic_consume(queue, on_message, auto_ack=True)
            if not done.wait(TIMEOUT):
                raise BenchmarkError(
                    f'{counter.received} of {workload.count} delivered')
        counter.finish()
    return throughput(workload.count, watch)


def latency(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Time sequential round trips from `basic_publish` to the consumer callback.

    :param broker: Where to connect
    :param workload: How many round trips and how large
    :param queue: Queue to publish to and consume from
    """
    arrivals: queue_module.SimpleQueue[tuple[
        float, bytes]] = queue_module.SimpleQueue()

    def on_message(_channel: Any, _method: Any, _properties: Any,
                   body: bytes) -> None:
        arrivals.put((time.perf_counter(), body))

    samples = []
    with session(broker, queue) as (_, channel):
        channel.basic_consume(queue, on_message, auto_ack=True)
        with Stopwatch() as watch:
            for sequence in range(workload.count):
                body = make_body(sequence, workload.size)
                sent = time.perf_counter()
                channel.basic_publish('', queue, body)
                arrived, received = arrivals.get(timeout=TIMEOUT)
                samples.append(arrived - sent)
                check_body(received, sequence, workload.size)
    return round_trips(samples, watch)


def threaded_publish(broker: Broker, workload: Workload,
                     queue: str) -> dict[str, Any]:
    """
    Publish from `workload.threads` threads at once, each on its own channel of one connection.

    :param broker: Where to connect
    :param workload: How many threads, messages and bytes
    :param queue: Queue every thread publishes to
    """
    per_thread = workload.count // workload.threads
    body = make_body(0, workload.size)
    with session(broker, queue) as (connection, _):
        channels = [connection.channel() for _ in range(workload.threads)]
        start = threading.Barrier(workload.threads + 1)

        def publisher(channel: Any) -> None:
            start.wait()
            _publish_all(channel, queue, body, per_thread, workload.confirm)

        with concurrent.futures.ThreadPoolExecutor(workload.threads) as pool:
            futures = [pool.submit(publisher, channel) for channel in channels]
            with Stopwatch() as watch:
                start.wait()
                for future in futures:
                    future.result()
    return throughput(per_thread * workload.threads, watch)


class _SoakPublisher:
    """Publish numbered bodies until told to stop, with at most a window of them unconfirmed."""

    def __init__(self, number: int, channel: Any, queue: str, size: int,
                 stop: threading.Event) -> None:
        self.thread = threading.Thread(target=self._run,
                                       name=f'soak-publisher-{number}',
                                       daemon=True)
        self.number = number
        self.channel = channel
        self.queue = queue
        self.size = size
        self.stop = stop
        self.tracker = ConfirmTracker()
        self.error: BaseException | None = None

    def _run(self) -> None:
        try:
            self.channel.confirm_delivery(self.tracker.on_confirm)
            for index in itertools.count():
                while not self.tracker.has_room(index, SOAK_CONFIRM_WINDOW):
                    if self.stop.is_set():
                        return
                if self.stop.is_set():
                    return
                self.channel.basic_publish(
                    '', self.queue, make_body(self.sequence(index), self.size))
        except BaseException as error:
            # A publish racing the close is expected to fail; anything else is a finding.
            if not self.stop.is_set():
                self.error = error

    def sequence(self, index: int) -> int:
        """
        Number a body uniquely across publishers.

        :param index: Position in this publisher's own order, from 0
        """
        return self.number << 32 | index

    def confirmed(self) -> set[int]:
        """Return the sequence numbers the broker acked; delivery tag `n` is index `n - 1`."""
        return {self.sequence(tag - 1) for tag in self.tracker.acked()}


def soak(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Load one connection for `workload.seconds`, close it under load, and check what survived.

    Problems are returned rather than raised, so the run keeps its figures: a confirmed message that
    is neither consumed nor still queued, a publisher that outlives the close, a thread the
    connection leaves behind, or an unexpected error in a publisher thread.

    :param broker: Where to connect
    :param workload: Publisher threads, body size and duration
    :param queue: Queue to load
    """
    threads_before = set(threading.enumerate())
    stop = threading.Event()
    consumed: set[int] = set()
    consumed_lock = threading.Lock()
    problems: list[str] = []
    publishers: list[_SoakPublisher] = []

    def on_message(channel: Any, method: Any, _properties: Any,
                   body: bytes) -> None:
        time.sleep(SOAK_CALLBACK_SECONDS)
        with consumed_lock:
            consumed.add(read_sequence(body))
        # The close can overtake an ack; the message is then still queued, which is not a loss.
        with contextlib.suppress(Exception):
            channel.basic_ack(method.delivery_tag)

    connection = pika.Connection(parameters(broker),
                                 work_queue_maxsize=SOAK_WORK_QUEUE_MAXSIZE)
    try:
        connection.channel().queue_declare(queue,
                                           durable=True,
                                           arguments=SOAK_ARGUMENTS)
        for _ in range(SOAK_CONSUMERS):
            channel = connection.channel()
            channel.basic_qos(prefetch_count=SOAK_PREFETCH)
            channel.basic_consume(queue, on_message)
        for number in range(workload.threads):
            publishers.append(
                _SoakPublisher(number, connection.channel(), queue,
                               workload.size, stop))
            publishers[-1].thread.start()
        time.sleep(workload.seconds)
    finally:
        stop.set()
        with Stopwatch() as close:
            connection.close(timeout=SOAK_CLOSE_TIMEOUT)

    for publisher in publishers:
        publisher.thread.join(SOAK_THREAD_EXIT_TIMEOUT)
        if publisher.thread.is_alive():
            problems.append(
                f'{publisher.thread.name} still running after the close')
        elif publisher.error is not None:
            problems.append(
                f'{publisher.thread.name} raised {publisher.error!r}')
    leaked = _wait_for_threads_to_exit(
        threads_before | {publisher.thread for publisher in publishers})
    if leaked:
        problems.append(f'threads left after the close: {leaked}')

    confirmed = set().union(
        *(publisher.confirmed() for publisher in publishers))
    lost = confirmed - consumed - _drain_remaining(broker, queue)
    if lost:
        problems.append(
            f'{len(lost)} confirmed messages neither consumed nor still queued')
    return {
        'messages':
            len(confirmed),
        'seconds':
            workload.seconds,
        'msg_per_s':
            len(confirmed) / workload.seconds,
        'consumed_per_s':
            len(consumed) / workload.seconds,
        'nacked':
            sum(len(publisher.tracker.nacked) for publisher in publishers),
        'close_ms':
            close.wall * 1000,
        'problems':
            problems,
    }


def _wait_for_threads_to_exit(expected: set[threading.Thread]) -> list[str]:
    """Return the names of threads beyond `expected` still alive after a grace period."""
    return tenacity.Retrying(**until(
        lambda extra: not extra, SOAK_THREAD_EXIT_TIMEOUT, 0.1))(lambda: sorted(
            t.name for t in threading.enumerate() if t not in expected))


def _drain_remaining(broker: Broker, queue: str) -> set[int]:
    """Consume what is left in `queue`, delete it, and return the sequence numbers found."""
    found: set[int] = set()
    done = threading.Event()
    connection = pika.Connection(parameters(broker))
    try:
        channel = connection.channel()
        depth = channel.queue_declare(queue, passive=True).method.message_count

        def on_message(_channel: Any, _method: Any, _properties: Any,
                       body: bytes) -> None:
            found.add(read_sequence(body))
            if len(found) == depth:
                done.set()

        if depth:
            channel.basic_consume(queue, on_message, auto_ack=True)
            if not done.wait(TIMEOUT):
                raise BenchmarkError(
                    f'{len(found)} of {depth} remaining messages delivered')
        channel.queue_delete(queue)
    finally:
        connection.close()
    return found
