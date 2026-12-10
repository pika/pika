"""
Aio-pika in each workload.

With confirms on, every publish is started at once and awaited together, which is how aio-pika
pipelines confirms.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.metadata
import time
from typing import TYPE_CHECKING, Any

import aio_pika
import tenacity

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
    until,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from benchmarks.workloads import Broker, Workload


def version() -> str:
    """Return the installed aio-pika version."""
    return importlib.metadata.version('aio-pika')


@contextlib.asynccontextmanager
async def session(broker: Broker, workload: Workload,
                  queue: str) -> AsyncGenerator[tuple[Any, Any]]:
    """
    Open a connection and a channel, declare `queue`, and delete it and close afterwards.

    :param broker: Where to connect
    :param workload: The run, which decides whether the channel uses publisher confirms
    :param queue: Queue to declare
    """
    context = broker.ssl_context()
    connection = await aio_pika.connect(host=broker.host,
                                        port=broker.port,
                                        login=broker.username,
                                        password=broker.password,
                                        virtualhost=broker.vhost,
                                        ssl=context is not None,
                                        ssl_context=context)
    try:
        channel = await connection.channel(publisher_confirms=workload.confirm)
        declared = await channel.declare_queue(queue,
                                               durable=True,
                                               arguments=QUEUE_ARGUMENTS)
        try:
            yield channel, declared
        finally:
            with contextlib.suppress(Exception):
                await declared.delete(if_unused=False, if_empty=False)
    finally:
        await connection.close()


def publish(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Publish `workload.count` messages, until the broker has received or confirmed all of them.

    :param broker: Where to connect
    :param workload: What to publish
    :param queue: Queue to publish to
    """

    async def run() -> dict[str, Any]:
        body = make_body(0, workload.size)
        async with session(broker, workload, queue) as (channel, _):
            exchange = channel.default_exchange
            with Stopwatch() as watch:
                if workload.confirm:
                    await asyncio.gather(*(exchange.publish(
                        aio_pika.Message(body), queue, mandatory=False)
                                           for _ in range(workload.count)))
                else:
                    for _ in range(workload.count):
                        await exchange.publish(aio_pika.Message(body),
                                               queue,
                                               mandatory=False)
                    await channel.declare_queue(queue, passive=True)
        return throughput(workload.count, watch)

    return asyncio.run(run())


def drain(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Consume a prefilled queue with `no_ack`, from `consume` to the last delivery.

    :param broker: Where to connect
    :param workload: What the queue holds
    :param queue: Queue to fill and drain
    """

    async def run() -> dict[str, Any]:
        async with session(broker, workload, queue) as (channel, declared):
            for sequence in range(workload.count):
                await channel.default_exchange.publish(aio_pika.Message(
                    make_body(sequence, workload.size)),
                                                       queue,
                                                       mandatory=False)
            await _wait_for_depth(channel, queue, workload.count)
            counter = DrainCounter(workload.count, workload.size)
            done = asyncio.get_running_loop().create_future()

            async def on_message(message: Any) -> None:
                if counter.add(message.body) and not done.done():
                    done.set_result(None)

            with Stopwatch() as watch:
                await declared.consume(on_message, no_ack=True)
                await asyncio.wait_for(done, TIMEOUT)
            counter.finish()
        return throughput(workload.count, watch)

    return asyncio.run(run())


async def _wait_for_depth(channel: Any, queue: str, count: int) -> None:
    """The asyncio form of `benchmarks.workloads.wait_for_depth`."""

    async def depth() -> int:
        declared = await channel.declare_queue(queue, passive=True)
        return declared.declaration_result.message_count

    current: int = await tenacity.AsyncRetrying(
        **until(lambda depth: depth >= count))(depth)
    if current != count:
        raise BenchmarkError(f'published {count} but the queue holds {current}')


def latency(broker: Broker, workload: Workload, queue: str) -> dict[str, Any]:
    """
    Time sequential round trips from `publish` to the consumer callback.

    :param broker: Where to connect
    :param workload: How many round trips and how large
    :param queue: Queue to publish to and consume from
    """

    async def run() -> dict[str, Any]:
        loop = asyncio.get_running_loop()
        arrival: asyncio.Future[tuple[float, bytes]] = loop.create_future()

        async def on_message(message: Any) -> None:
            if not arrival.done():
                arrival.set_result((time.perf_counter(), message.body))

        samples = []
        async with session(broker, workload, queue) as (channel, declared):
            await declared.consume(on_message, no_ack=True)
            with Stopwatch() as watch:
                for sequence in range(workload.count):
                    message = aio_pika.Message(
                        make_body(sequence, workload.size))
                    sent = time.perf_counter()
                    await channel.default_exchange.publish(message,
                                                           queue,
                                                           mandatory=False)
                    arrived, received = await asyncio.wait_for(arrival, TIMEOUT)
                    arrival = loop.create_future()
                    samples.append(arrived - sent)
                    check_body(received, sequence, workload.size)
        return round_trips(samples, watch)

    return asyncio.run(run())
