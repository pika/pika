"""
`pika.BlockingConnection` in each workload.

With confirms on, `basic_publish` waits for each message's ack before returning, which is the only
way this connection confirms.
"""

from __future__ import annotations

import contextlib
import time
from typing import TYPE_CHECKING, Any

import pika
from benchmarks.clients.pika_connection import parameters
from benchmarks.workloads import (
    QUEUE_ARGUMENTS,
    TIMEOUT,
    BenchmarkError,
    DrainCounter,
    Stopwatch,
    check_body,
    make_body,
    round_trips,
    throughput,
    wait_for_depth,
)

if TYPE_CHECKING:
    from collections.abc import Generator

    from benchmarks.workloads import Broker, Workload


def version() -> str:
    """Return the version of the pika this run imported."""
    return pika.__version__


@contextlib.contextmanager
def session(broker: Broker, queue: str) -> Generator[Any]:
    """
    Open a connection and a channel, declare `queue`, and delete it and close afterwards.

    :param broker: Where to connect
    :param queue: Queue to declare
    """
    connection = pika.BlockingConnection(parameters(broker))
    try:
        channel = connection.channel()
        channel.queue_declare(queue, durable=True, arguments=QUEUE_ARGUMENTS)
        try:
            yield channel
        finally:
            with contextlib.suppress(Exception):
                connection.channel().queue_delete(queue)
    finally:
        with contextlib.suppress(Exception):
            connection.close()


def publish(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Publish `workload.count` messages, until the broker has received or confirmed all of them.

    :param broker: Where to connect
    :param workload: What to publish
    :param queue: Queue to publish to
    """
    body = make_body(0, workload.size)
    with session(broker, queue) as channel:
        if workload.confirm:
            channel.confirm_delivery()
        with Stopwatch() as watch:
            for _ in range(workload.count):
                channel.basic_publish('', queue, body)
            if not workload.confirm:
                channel.queue_declare(queue, passive=True)
    return throughput(workload.count, watch)


def drain(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Consume a prefilled queue with `auto_ack`, from the first wait for a delivery to the last.

    :param broker: Where to connect
    :param workload: What the queue holds
    :param queue: Queue to fill and drain
    """
    with session(broker, queue) as channel:
        for sequence in range(workload.count):
            channel.basic_publish('', queue, make_body(sequence, workload.size))
        wait_for_depth(
            lambda: channel.queue_declare(queue, passive=True).method.
            message_count, workload.count)
        counter = DrainCounter(workload.count, workload.size)
        with Stopwatch() as watch:
            for method, _properties, body in channel.consume(
                    queue, auto_ack=True, inactivity_timeout=TIMEOUT):
                if method is None:
                    raise BenchmarkError(
                        f'{counter.received} of {workload.count} delivered')
                if counter.add(body):
                    break
        channel.cancel()
        counter.finish()
    return throughput(workload.count, watch)


def latency(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Time sequential round trips from `basic_publish` to the delivery reaching the caller.

    :param broker: Where to connect
    :param workload: How many round trips and how large
    :param queue: Queue to publish to and consume from
    """
    samples = []
    with session(broker, queue) as channel:
        deliveries = channel.consume(queue,
                                     auto_ack=True,
                                     inactivity_timeout=TIMEOUT)
        with Stopwatch() as watch:
            for sequence in range(workload.count):
                body = make_body(sequence, workload.size)
                sent = time.perf_counter()
                channel.basic_publish('', queue, body)
                method, _properties, received = next(deliveries)
                samples.append(time.perf_counter() - sent)
                if method is None:
                    raise BenchmarkError(f'round trip {sequence} timed out')
                check_body(received, sequence, workload.size)
        channel.cancel()
    return round_trips(samples, watch)
