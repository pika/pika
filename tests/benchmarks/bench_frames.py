"""CodSpeed benchmarks for frame and field-table encoding and decoding."""

from __future__ import annotations

import pytest

from pika import data, frame, spec
from tests.benchmarks import _workloads as w

_DELIVER = frame.Method(
    1,
    spec.Basic.Deliver(consumer_tag='ctag1.0',
                       delivery_tag=42,
                       exchange='orders',
                       routing_key='orders.created'))
# The receive path decodes from the `bytearray` in `Connection._frame_buffer`, and
# `decode_frame` copies a small frame differently from a `bytearray` than from `bytes`.
_DELIVER_BYTES = bytearray(_DELIVER.marshal())
_PUBLISH = frame.Method(1, w.PUBLISH)
_HEADER = frame.Header(1, 1024, w.PROPERTIES)
_HEADER_BYTES = bytearray(_HEADER.marshal())
_BODY_SIZES = {'1KiB': 1024, 'max': w.BODY_MAX_LENGTH}
_BODY_BYTES = {
    name: bytearray(frame.Body(1, w.body(size)).marshal())
    for name, size in _BODY_SIZES.items()
}


def _decode(raw: bytes) -> frame.Frame:
    """Decode one whole frame, to check what a marshal benchmark produced."""
    consumed, value = frame.decode_frame(bytearray(raw))
    assert consumed == len(raw)
    return value


def test_marshal_method_frame(benchmark):
    method = _decode(benchmark(_PUBLISH.marshal)).method
    assert (method.exchange, method.routing_key) == ('orders', 'orders.created')


def test_marshal_header_frame(benchmark):
    assert _decode(benchmark(_HEADER.marshal)).properties.headers == w.HEADERS


def test_decode_method_frame(benchmark):
    consumed, value = benchmark(frame.decode_frame, _DELIVER_BYTES)
    assert consumed == len(_DELIVER_BYTES)
    assert isinstance(value, frame.Method)
    assert value.method.delivery_tag == 42


def test_decode_header_frame(benchmark):
    consumed, value = benchmark(frame.decode_frame, _HEADER_BYTES)
    assert consumed == len(_HEADER_BYTES)
    assert isinstance(value, frame.Header)
    assert value.properties.headers == w.HEADERS


@pytest.mark.parametrize('size', list(_BODY_BYTES))
def test_decode_body_frame(benchmark, size):
    raw = _BODY_BYTES[size]
    consumed, value = benchmark(frame.decode_frame, raw)
    assert consumed == len(raw)
    assert isinstance(value, frame.Body)
    assert len(value.fragment) == _BODY_SIZES[size]


def _encode_table() -> bytes:
    pieces: list[bytes] = []
    data.encode_table(pieces, w.HEADERS)
    return b''.join(pieces)


def test_encode_table(benchmark):
    assert data.decode_table(benchmark(_encode_table), 0)[0] == w.HEADERS


def test_decode_table(benchmark):
    encoded = _encode_table()
    table, _ = benchmark(data.decode_table, encoded, 0)
    assert table == w.HEADERS
