"""CodSpeed benchmarks for whole messages: marshaling a publish and reassembling deliveries."""

from __future__ import annotations

import types

import pytest

from pika import channel, connection, frame
from tests.benchmarks import _workloads as w

#: `_marshal_message` reads only `_body_max_length`, so no real connection is needed.
_FAKE_CONNECTION = types.SimpleNamespace(_body_max_length=w.BODY_MAX_LENGTH)

#: Deliveries per stream, small enough to keep simulated runs short.
_STREAM_COUNT = {'1KiB': 200, '1MiB': 4}


@pytest.mark.parametrize('size', list(w.SIZES))
def test_marshal_publish(benchmark, size):
    content = (w.PROPERTIES, w.body(w.SIZES[size]))
    frames = benchmark(connection.Connection._marshal_message, _FAKE_CONNECTION,
                       1, w.PUBLISH, content)
    assert sum(len(f) for f in frames) > w.SIZES[size]


def _consume(stream: bytearray) -> int:
    """Decode `stream` frame by frame and reassemble it, as the receive path does."""
    assembler = channel.ContentFrameAssembler()
    offset = 0
    messages = 0
    end = len(stream)
    while offset < end:
        consumed, value = frame.decode_frame(stream, offset)
        offset += consumed
        if assembler.process(value) is not None:
            messages += 1
    return messages


@pytest.mark.parametrize('size', list(w.SIZES))
def test_decode_and_assemble_deliveries(benchmark, size):
    count = _STREAM_COUNT[size]
    stream = w.delivery_stream(count, w.SIZES[size])
    assert benchmark(_consume, stream) == count
