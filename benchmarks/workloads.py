"""
The workloads the harness runs, and the pieces every client's implementation of them shares.

Nothing here imports a client library, so the runner and the report can use it without importing the
pika under test.
"""

from __future__ import annotations

import dataclasses
import ssl
import statistics
import time
import urllib.parse
from typing import TYPE_CHECKING, Any, final

import tenacity

if TYPE_CHECKING:
    from collections.abc import Callable

KIB = 1024
MIB = 1024 * KIB

#: Seconds any single wait in a workload may take before the run fails.
TIMEOUT = 300.0

#: A queue the harness leaked, because a worker died before deleting it, goes after ten idle minutes.
QUEUE_ARGUMENTS: dict[str, Any] = {'x-expires': 600_000}

#: The sequence number is the first 8 bytes of every body that is checked on delivery.
SEQUENCE_BYTES = 8


class BenchmarkError(RuntimeError):
    """A run did not do what it measured, so its figures mean nothing."""


@dataclasses.dataclass(frozen=True)
class Workload:
    """
    One measured scenario.

    `kind` names the function each client module implements; the other fields parameterise it.
    """

    name: str
    kind: str
    description: str
    count: int = 0
    size: int = KIB
    confirm: bool = False
    threads: int = 1
    seconds: float = 0.0
    default: bool = True


# Counts give pika.Connection about a second per run on a laptop, so one stall of the machine moves
# a run by a few percent rather than by half. Clients that wait for each confirm take longer.
WORKLOADS = {
    workload.name: workload for workload in (
        Workload('publish-1KiB', 'publish',
                 '100000 x 1 KiB, until the broker has received them all',
                 100000),
        Workload('publish-1KiB-confirm',
                 'publish',
                 '50000 x 1 KiB, until the broker has confirmed them all',
                 50000,
                 confirm=True),
        Workload('publish-1MiB', 'publish',
                 '1024 x 1 MiB, until the broker has received them all', 1024,
                 MIB),
        Workload('publish-1MiB-confirm',
                 'publish',
                 '1024 x 1 MiB, until the broker has confirmed them all',
                 1024,
                 MIB,
                 confirm=True),
        Workload('drain-1KiB', 'drain',
                 'consume a queue prefilled with 75000 x 1 KiB, auto_ack',
                 75000),
        Workload('drain-1MiB', 'drain',
                 'consume a queue prefilled with 512 x 1 MiB, auto_ack', 512,
                 MIB),
        Workload(
            'latency-1KiB', 'latency',
            '5000 sequential round trips of 1 KiB, publish to consumer callback',
            5000),
        Workload(
            'threaded-publish',
            'threaded-publish',
            '4 threads on one connection, a channel each, 15000 x 1 KiB each, confirmed',
            60000,
            confirm=True,
            threads=4),
        Workload(
            'soak',
            'soak',
            '8 publisher threads and 2 slow consumers on one connection for --soak-seconds, '
            'then a close under load; fails on a lost confirmed message or a leaked thread',
            threads=8,
            seconds=60.0,
            default=False),
    )
}


@dataclasses.dataclass(frozen=True)
class Broker:
    """Where and how a worker connects."""

    host: str = 'localhost'
    port: int = 5672
    vhost: str = '/'
    username: str = 'guest'
    password: str = 'guest'
    tls: bool = False
    ca_certs: str | None = None
    client_cert: str | None = None
    client_key: str | None = None

    @classmethod
    def from_url(cls, url: str, **tls_files: str | None) -> Broker:
        """
        Read an `amqp://` or `amqps://` URL, as RabbitMQ documents its URI scheme.

        :param url: The broker URL; an empty path means the default vhost `/`
        :param tls_files: The `ca_certs`, `client_cert` and `client_key` paths, for `amqps`
        """
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme not in ('amqp', 'amqps'):
            raise ValueError(f'{url!r} is not an amqp:// or amqps:// URL')
        tls = parsed.scheme == 'amqps'
        path = parsed.path.removeprefix('/')
        return cls(host=parsed.hostname or 'localhost',
                   port=parsed.port or (5671 if tls else 5672),
                   vhost=urllib.parse.unquote(path) or '/',
                   username=urllib.parse.unquote(parsed.username or 'guest'),
                   password=urllib.parse.unquote(parsed.password or 'guest'),
                   tls=tls,
                   **tls_files)

    def ssl_context(self) -> ssl.SSLContext | None:
        """Build the TLS context every client shares, or None for plaintext."""
        if not self.tls:
            return None
        context = ssl.create_default_context(cafile=self.ca_certs)
        if self.client_cert:
            context.load_cert_chain(self.client_cert, self.client_key)
        return context


@final
class Stopwatch:
    """Time a block in wall-clock seconds and in CPU seconds of the whole process."""

    wall = 0.0
    cpu = 0.0

    def __enter__(self) -> Stopwatch:
        self._started = (time.perf_counter(), time.process_time())
        return self

    def __exit__(self, *_exc_info: object) -> None:
        self.wall = time.perf_counter() - self._started[0]
        self.cpu = time.process_time() - self._started[1]


def throughput(messages: int, watch: Stopwatch) -> dict[str, Any]:
    """
    Report a run that moved `messages` in the time `watch` measured.

    :param messages: Messages the timed block published or consumed
    :param watch: The timed block
    """
    return {
        'messages': messages,
        'seconds': watch.wall,
        'msg_per_s': messages / watch.wall,
        'cpu_us_per_msg': watch.cpu / messages * 1e6,
    }


def round_trips(samples: list[float], watch: Stopwatch) -> dict[str, Any]:
    """
    Report a run of sequential round trips.

    :param samples: Seconds each round trip took
    :param watch: The block that ran them all
    """
    cuts = statistics.quantiles(samples, n=100, method='inclusive')
    return {
        'messages': len(samples),
        'seconds': watch.wall,
        'p50_ms': cuts[49] * 1000,
        'p99_ms': cuts[98] * 1000,
        'cpu_us_per_msg': watch.cpu / len(samples) * 1e6,
    }


def make_body(sequence: int, size: int) -> bytes:
    """
    Build a body of `size` bytes that starts with its sequence number.

    :param sequence: Position of the message in the publish order
    :param size: Bytes in the body, at least `SEQUENCE_BYTES`
    """
    return sequence.to_bytes(SEQUENCE_BYTES,
                             'big') + bytes(size - SEQUENCE_BYTES)


def read_sequence(body: bytes) -> int:
    """
    Return the sequence number `make_body` wrote.

    :param body: A body `make_body` built
    """
    return int.from_bytes(body[:SEQUENCE_BYTES], 'big')


def check_body(body: bytes, sequence: int, size: int) -> None:
    """
    Raise `BenchmarkError` unless `body` is the one `make_body(sequence, size)` built.

    :param body: The delivered body
    :param sequence: Sequence number it must carry
    :param size: Bytes it must have
    """
    if len(body) != size:
        raise BenchmarkError(
            f'delivery {sequence} has {len(body)} bytes, expected {size}')
    if read_sequence(body) != sequence:
        raise BenchmarkError(
            f'delivery out of order: got {read_sequence(body)}, expected {sequence}'
        )


class DrainCounter:
    """
    Check each delivery of a drain in order, from whichever thread a client delivers on.

    A client callback cannot usually raise into the measuring thread, so the first problem is kept
    and `finish` raises it.
    """

    def __init__(self, count: int, size: int) -> None:
        self.count = count
        self.size = size
        self.received = 0
        self._error: BenchmarkError | None = None

    def add(self, body: bytes) -> bool:
        """
        Check the next delivery and return True when it is the last.

        :param body: The delivered body
        """
        if self._error is None:
            try:
                check_body(body, self.received, self.size)
            except BenchmarkError as error:
                self._error = error
        self.received += 1
        return self.received == self.count

    def finish(self) -> None:
        """Raise the first problem seen, if any."""
        if self._error is not None:
            raise self._error


def until(done: Callable[[Any], bool],
          timeout: float = TIMEOUT,
          interval: float = 0.05) -> dict[str, Any]:
    """
    Build `tenacity` arguments that call again every `interval` until `done` accepts the result.

    On timeout the last result is returned rather than raised, so the caller can say what it saw.
    """
    return {
        'stop': tenacity.stop_after_delay(timeout),
        'wait': tenacity.wait_fixed(interval),
        'retry': tenacity.retry_if_not_result(done),
        'retry_error_callback': lambda state: state.outcome.result(),
    }


def wait_for_depth(depth: Callable[[], int],
                   count: int,
                   timeout: float = TIMEOUT) -> None:
    """
    Wait until a prefilled queue holds exactly `count` messages.

    The prefill publishes without confirms, as every client can, so the last messages may still be
    on their way to the queue when the publisher returns.

    :param depth: Returns the queue's current message count
    :param count: Messages published into it
    :param timeout: Seconds to wait
    """
    current = tenacity.Retrying(
        **until(lambda depth: depth >= count, timeout))(depth)
    if current != count:
        raise BenchmarkError(f'published {count} but the queue holds {current}')
