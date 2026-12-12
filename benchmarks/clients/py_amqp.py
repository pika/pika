"""
Py-amqp (`amqp`), the client Kombu and Celery use, in each workload.

With `confirm_publish`, `basic_publish` waits for each message's ack before returning.
"""

from __future__ import annotations

import contextlib
import importlib.metadata
import ssl
import time
from typing import TYPE_CHECKING, Any

import amqp

from benchmarks.workloads import (
    QUEUE_ARGUMENTS,
    TIMEOUT,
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
    """Return the installed py-amqp version."""
    return importlib.metadata.version('amqp')


def ssl_options(broker: Broker) -> dict[str, Any] | bool:
    """
    Build py-amqp's TLS options, which it takes as `wrap_socket` arguments and not as a context.

    :param broker: Where to connect
    """
    if not broker.tls:
        return False
    return {
        'ca_certs': broker.ca_certs,
        'certfile': broker.client_cert,
        'keyfile': broker.client_key,
        'cert_reqs': ssl.CERT_REQUIRED,
        'server_hostname': broker.host,
    }


@contextlib.contextmanager
def session(broker: Broker, workload: Workload,
            queue: str) -> Generator[tuple[Any, Any]]:
    """
    Open a connection and a channel, declare `queue`, and delete it and close afterwards.

    :param broker: Where to connect
    :param workload: The run, which decides whether the channel uses publisher confirms
    :param queue: Queue to declare
    """
    connection = amqp.Connection(host=f'{broker.host}:{broker.port}',
                                 userid=broker.username,
                                 password=broker.password,
                                 virtual_host=broker.vhost,
                                 ssl=ssl_options(broker),
                                 confirm_publish=workload.confirm)
    connection.connect()
    try:
        channel = connection.channel()
        channel.queue_declare(queue,
                              durable=True,
                              auto_delete=False,
                              arguments=QUEUE_ARGUMENTS)
        try:
            yield connection, channel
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
    with session(broker, workload, queue) as (_, channel), Stopwatch() as watch:
        for _ in range(workload.count):
            channel.basic_publish(amqp.Message(body),
                                  exchange='',
                                  routing_key=queue)
        if not workload.confirm:
            channel.queue_declare(queue, passive=True)
    return throughput(workload.count, watch)


def drain(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Consume a prefilled queue with `no_ack`, from `basic_consume` to the last delivery.

    :param broker: Where to connect
    :param workload: What the queue holds
    :param queue: Queue to fill and drain
    """
    with session(broker, workload, queue) as (connection, channel):
        for sequence in range(workload.count):
            channel.basic_publish(amqp.Message(
                make_body(sequence, workload.size)),
                                  exchange='',
                                  routing_key=queue)
        wait_for_depth(
            lambda: channel.queue_declare(queue, passive=True).message_count,
            workload.count)
        counter = DrainCounter(workload.count, workload.size)
        done = [False]

        def on_message(message: Any) -> None:
            done[0] = counter.add(message.body)

        with Stopwatch() as watch:
            channel.basic_consume(queue, callback=on_message, no_ack=True)
            while not done[0]:
                connection.drain_events(timeout=TIMEOUT)
        counter.finish()
    return throughput(workload.count, watch)


def latency(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Time sequential round trips from `basic_publish` to the consumer callback.

    :param broker: Where to connect
    :param workload: How many round trips and how large
    :param queue: Queue to publish to and consume from
    """
    arrivals: list[tuple[float, bytes]] = []

    def on_message(message: Any) -> None:
        arrivals.append((time.perf_counter(), message.body))

    samples = []
    with session(broker, workload, queue) as (connection, channel):
        channel.basic_consume(queue, callback=on_message, no_ack=True)
        with Stopwatch() as watch:
            for sequence in range(workload.count):
                message = amqp.Message(make_body(sequence, workload.size))
                sent = time.perf_counter()
                channel.basic_publish(message, exchange='', routing_key=queue)
                while not arrivals:
                    connection.drain_events(timeout=TIMEOUT)
                arrived, received = arrivals.pop()
                samples.append(arrived - sent)
                check_body(received, sequence, workload.size)
    return round_trips(samples, watch)
