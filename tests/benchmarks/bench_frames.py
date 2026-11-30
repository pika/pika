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
_DELIVER_BYTES = _DELIVER.marshal()
_HEADER = frame.Header(1, 1024, w.PROPERTIES)
_HEADER_BYTES = _HEADER.marshal()
_BODY_BYTES = {
    name: frame.Body(1, w.body(size)).marshal()
    for name, size in (('1KiB', 1024), ('max', w.BODY_MAX_LENGTH))
}


def test_marshal_method_frame(benchmark):
    benchmark(_DELIVER.marshal)


def test_marshal_header_frame(benchmark):
    benchmark(_HEADER.marshal)


def test_decode_method_frame(benchmark):
    consumed, value = benchmark(frame.decode_frame, _DELIVER_BYTES)
    assert consumed == len(_DELIVER_BYTES)
    assert isinstance(value, frame.Method)


def test_decode_header_frame(benchmark):
    consumed, value = benchmark(frame.decode_frame, _HEADER_BYTES)
    assert consumed == len(_HEADER_BYTES)
    assert isinstance(value, frame.Header)
    assert value.properties.headers == w.HEADERS


@pytest.mark.parametrize('size', list(_BODY_BYTES))
def test_decode_body_frame(benchmark, size):
    raw = bytearray(_BODY_BYTES[size])
    consumed, value = benchmark(frame.decode_frame, raw)
    assert consumed == len(raw)
    assert isinstance(value, frame.Body)


def test_encode_table(benchmark):
    benchmark(data.encode_table, [], w.HEADERS)


def test_decode_table(benchmark):
    pieces: list[bytes] = []
    data.encode_table(pieces, w.HEADERS)
    encoded = b''.join(pieces)
    table, _ = benchmark(data.decode_table, encoded, 0)
    assert table == w.HEADERS
