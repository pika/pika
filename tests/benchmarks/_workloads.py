"""Broker-free inputs for the CodSpeed benchmarks, built outside the measured callables."""

from __future__ import annotations

import datetime
import decimal

from pika import frame, spec

#: `Connection._body_max_length` at the default `frame_max`.
BODY_MAX_LENGTH = spec.FRAME_MAX_SIZE - spec.FRAME_HEADER_SIZE - spec.FRAME_END_SIZE

#: A single-frame and a multi-frame body.
SIZES = {'1KiB': 1024, '1MiB': 1024 * 1024}

#: A typical application header table, covering each field type pika encodes.
HEADERS = {
    'x-trace-id': '4bf92f3577b34da6a3ce929d0e0e4736',
    'x-span-id': '00f067aa0ba902b7',
    'x-retry-count': 3,
    'x-origin': {
        'service': 'billing',
        'region': 'eu-west-1',
        'ts': 1764460800,
    },
    'x-tags': ['priority', 'invoice'],
    'x-amount': decimal.Decimal('12.50'),
    'x-sent-at': datetime.datetime(2026, 11, 30, tzinfo=datetime.timezone.utc),
    'x-signature': b'\x8f\x1e\x03\xa4',
    'x-score': 0.75,
    'x-replay': False,
    'x-sequence': 2**40,
    'x-parent-id': None,
}

PROPERTIES = spec.BasicProperties(
    content_type='application/json',
    delivery_mode=spec.PERSISTENT_DELIVERY_MODE,
    priority=5,
    correlation_id='c0ffee',
    reply_to='amq.rabbitmq.reply-to',
    message_id='0b8c1f1e-6d4a-4f6b-9a7e-0f3c2a1b9d8e',
    headers=HEADERS,
)

PUBLISH = spec.Basic.Publish(exchange='orders', routing_key='orders.created')


def body(size: int) -> bytes:
    """Return a deterministic body of `size` bytes."""
    return bytes(i % 251 for i in range(size))


def marshal_delivery(channel_number: int, delivery_tag: int,
                     payload: bytes) -> bytes:
    """Return the wire bytes of one Basic.Deliver, its content header and body frames."""
    method = frame.Method(
        channel_number,
        spec.Basic.Deliver(consumer_tag='ctag1.0',
                           delivery_tag=delivery_tag,
                           exchange='orders',
                           routing_key='orders.created'))
    pieces = [
        method.marshal(),
        frame.Header(channel_number, len(payload), PROPERTIES).marshal()
    ]
    view = memoryview(payload)
    pieces.extend(
        frame._marshal_body_frame(channel_number, view[start:start +
                                                       BODY_MAX_LENGTH])
        for start in range(0, len(payload), BODY_MAX_LENGTH))
    return b''.join(pieces)


def delivery_stream(count: int, size: int) -> bytearray:
    """Return `count` back-to-back deliveries, as a socket read buffer would hold them."""
    payload = body(size)
    return bytearray(b''.join(
        marshal_delivery(1, tag, payload) for tag in range(1, count + 1)))
