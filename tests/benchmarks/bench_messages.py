"""CodSpeed benchmarks for whole messages: marshaling a publish and reassembling deliveries."""

from __future__ import annotations

import types

import pytest

from pika import channel, connection, frame
from pika.adapters.utils import io_services_utils
from tests.benchmarks import _workloads as w

#: `_marshal_message` reads only `_body_max_length`, so no real connection is needed.
_FAKE_CONNECTION = types.SimpleNamespace(_body_max_length=w.BODY_MAX_LENGTH)

#: Deliveries per stream, small enough to keep simulated runs short.
_STREAM_COUNT = {'1KiB': 200, '1MiB': 4}


@pytest.mark.parametrize('size', list(w.SIZES))
def test_marshal_publish(benchmark, size):
    payload = w.body(w.SIZES[size])
    frames = benchmark(connection.Connection._marshal_message, _FAKE_CONNECTION,
                       1, w.PUBLISH, (w.PROPERTIES, payload))
    wire = bytearray(b''.join(frames))
    offset, decoded = 0, []
    while offset < len(wire):
        consumed, value = frame.decode_frame(wire, offset)
        offset += consumed
        decoded.append(value)
    assert isinstance(decoded[0].method, type(w.PUBLISH))
    assert decoded[1].properties.headers == w.HEADERS
    assert b''.join(bytes(f.fragment) for f in decoded[2:]) == payload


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


class _Connection(connection.Connection):
    """A `Connection` with no transport, so frames enter only through `_on_data_available`."""

    def _adapter_connect_stream(self):
        pass

    def _adapter_disconnect_stream(self):
        raise NotImplementedError

    def _adapter_call_later(self, delay, callback):
        raise NotImplementedError

    def _adapter_remove_timeout(self, timeout_id):
        raise NotImplementedError

    def _adapter_add_callback_threadsafe(self, callback):
        raise NotImplementedError

    def _adapter_emit_data(self, data):
        raise NotImplementedError


def _open_consumer() -> tuple[_Connection, list[bytes]]:
    """Return a tuned, open connection whose channel 1 consumer appends each body it receives."""
    conn = _Connection()
    conn._set_connection_state(connection.Connection.CONNECTION_OPEN)
    conn._opened = True
    conn._frame_max_tuned = True
    chan = channel.Channel(conn, 1, None)
    chan._set_state(chan.OPEN)
    received: list[bytes] = []
    chan._consumers[
        'ctag1.0'] = lambda _ch, _method, _props, body: received.append(body)
    conn._channels[1] = chan
    return conn, received


def _receive(conn: _Connection, received: list[bytes],
             reads: list[bytes]) -> int:
    """Feed `reads` to `conn` as the adapters do and return the number of deliveries."""
    received.clear()
    for data in reads:
        conn._on_data_available(data)
    return len(received)


@pytest.mark.parametrize('size', list(w.SIZES))
def test_receive_deliveries(benchmark, size):
    count = _STREAM_COUNT[size]
    stream = bytes(w.delivery_stream(count, w.SIZES[size]))
    # Reads of the adapters' recv size put many frames in one read for small messages, which is
    # where per-frame buffer trimming would turn quadratic, and split each large body across reads.
    step = io_services_utils._AsyncTransportBase._MAX_RECV_BYTES
    reads = [stream[i:i + step] for i in range(0, len(stream), step)]
    conn, received = _open_consumer()
    assert benchmark(_receive, conn, received, reads) == count
    assert all(len(body) == w.SIZES[size] for body in received)
    assert not conn._frame_buffer
