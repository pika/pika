"""
The AMQP clients the harness can measure, and the workload kinds each implements.

Each module named here defines one function per kind, `publish`, `drain`, `latency` and so on,
taking `(broker, workload, queue)` and returning the measurements of one run. The registry is static
so the runner can plan without importing any client library.
"""

from __future__ import annotations

import dataclasses

COMMON = frozenset({'publish', 'drain', 'latency'})


@dataclasses.dataclass(frozen=True)
class Client:
    """A client library the harness drives."""

    name: str
    module: str
    description: str
    kinds: frozenset[str]
    #: Whether a run imports pika from the tree under test, so the client can be compared across
    #: trees with `--baseline`.
    pika: bool


CLIENTS = {
    client.name: client for client in (
        Client('pika', 'benchmarks.clients.pika_connection',
               'pika.Connection, the thread-safe connection', COMMON |
               {'threaded-publish', 'soak'}, True),
        Client('pika-asyncio', 'benchmarks.clients.pika_asyncio',
               'pika AsyncioConnection, reporting event-loop lag',
               frozenset({'drain'}), True),
        Client('pika-blocking', 'benchmarks.clients.pika_blocking',
               'pika.BlockingConnection, the 1.x baseline', COMMON, True),
        Client('aio-pika', 'benchmarks.clients.aio_pika_client',
               'aio-pika, asyncio', COMMON, False),
        Client('py-amqp', 'benchmarks.clients.py_amqp',
               'amqp, the client Kombu uses', COMMON, False),
    )
}
