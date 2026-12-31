"""Tests for pika.frame."""

import struct
import unittest
from array import array

from pika import DeliveryMode, exceptions, frame, spec


class FrameTests(unittest.TestCase):

    BASIC_ACK = (b'\x01\x00\x01\x00\x00\x00\r\x00<\x00P\x00\x00\x00\x00\x00\x00'
                 b'\x00d\x00\xce')
    BODY_FRAME = b'\x03\x00\x01\x00\x00\x00\x14I like it that sound\xce'
    BODY_FRAME_VALUE = b'I like it that sound'
    CONTENT_HEADER = (b'\x02\x00\x01\x00\x00\x00\x0f\x00<\x00\x00\x00'
                      b'\x00\x00\x00\x00\x00\x00d\x10\x00\x02\xce')
    HEARTBEAT = b'\x08\x00\x00\x00\x00\x00\x00\xce'
    PROTOCOL_HEADER = b'AMQP\x00\x00\t\x01'

    def test_frame_marshal_not_implemented(self):
        frame_obj = frame.Frame(0x000A000B, 1)
        self.assertRaises(NotImplementedError, frame_obj.marshal)

    def test_frame_underscore_marshal(self):
        basic_ack = frame.Method(1, spec.Basic.Ack(100))
        self.assertEqual(basic_ack.marshal(), self.BASIC_ACK)

    def test_headers_marshal(self):
        header = frame.Header(
            1, 100,
            spec.BasicProperties(delivery_mode=DeliveryMode.Persistent.value))
        self.assertEqual(header.marshal(), self.CONTENT_HEADER)

    def test_body_marshal(self):
        body = frame.Body(1, b'I like it that sound')
        self.assertEqual(body.marshal(), self.BODY_FRAME)

    def test_body_marshal_uses_buffer_size_for_bytes_subclasses(self):

        class MisreportedLength(bytes):

            def __len__(self):
                return 5

        body = frame.Body(1, MisreportedLength(b'abc')).marshal()

        self.assertEqual(struct.unpack('>BHI', body[:7]), (3, 1, 3))
        self.assertEqual(body[7:-1], b'abc')

    def test_marshal_body_frame_accepts_memoryview(self):
        fragment = memoryview(b'xxI like it that soundxx')[2:-2]
        marshaled = frame._marshal_body_frame(1, fragment)
        self.assertIsInstance(marshaled, bytes)
        self.assertEqual(marshaled, self.BODY_FRAME)

    def test_body_frame_declares_memoryview_size_in_bytes(self):
        fragment = memoryview(array('I', [1, 2, 3]))

        marshaled = frame.Body(1, fragment).marshal()

        self.assertEqual(struct.unpack('>BHI', marshaled[:7]), (3, 1, 12))
        self.assertEqual(marshaled[7:-1], fragment.tobytes())

    def test_heartbeat_marshal(self):
        heartbeat = frame.Heartbeat()
        self.assertEqual(heartbeat.marshal(), self.HEARTBEAT)

    def test_protocol_header_marshal(self):
        protocol_header = frame.ProtocolHeader()
        self.assertEqual(protocol_header.marshal(), self.PROTOCOL_HEADER)

    def test_decode_frame_refuses_a_size_above_the_limit_from_its_header_alone(
            self):
        frame_header = self.BODY_FRAME[:7]
        with self.assertRaises(exceptions.FrameTooLargeError) as raised:
            frame.decode_frame(frame_header, 0, len(self.BODY_FRAME) - 9)
        self.assertEqual((len(self.BODY_FRAME) - 8, len(self.BODY_FRAME) - 9),
                         raised.exception.args)

    def test_decode_frame_accepts_a_size_at_the_limit(self):
        consumed, decoded = frame.decode_frame(self.BODY_FRAME, 0,
                                               len(self.BODY_FRAME) - 8)
        self.assertEqual(len(self.BODY_FRAME), consumed)
        self.assertIsInstance(decoded, frame.Body)

    def test_decode_frame_holds_header_frames_to_their_own_limit(self):
        header = frame.Header(1, 10, spec.BasicProperties()).marshal()
        payload = len(header) - 8
        consumed, decoded = frame.decode_frame(header, 0, payload - 1, payload)
        self.assertEqual(len(header), consumed)
        self.assertIsInstance(decoded, frame.Header)
        with self.assertRaises(exceptions.FrameTooLargeError) as raised:
            frame.decode_frame(header, 0, payload, payload - 1)
        self.assertEqual((payload, payload - 1), raised.exception.args)
        with self.assertRaises(exceptions.FrameTooLargeError):
            frame.decode_frame(self.BODY_FRAME, 0,
                               len(self.BODY_FRAME) - 9, len(self.BODY_FRAME))

    def test_decode_protocol_header_instance(self):
        self.assertIsInstance(
            frame.decode_frame(self.PROTOCOL_HEADER)[1], frame.ProtocolHeader)

    def test_decode_protocol_header_bytes(self):
        self.assertEqual(frame.decode_frame(self.PROTOCOL_HEADER)[0], 8)

    def test_decode_method_frame_instance(self):
        self.assertIsInstance(
            frame.decode_frame(self.BASIC_ACK)[1], frame.Method)

    def test_decode_protocol_header_failure(self):
        self.assertEqual(frame.decode_frame(b'AMQPa'), (0, None))

    def test_decode_method_frame_bytes(self):
        self.assertEqual(frame.decode_frame(self.BASIC_ACK)[0], 21)

    def test_decode_method_frame_method(self):
        decoded = frame.decode_frame(self.BASIC_ACK)[1]
        assert isinstance(decoded, frame.Method)
        self.assertIsInstance(decoded.method, spec.Basic.Ack)

    def test_decode_header_frame_instance(self):
        self.assertIsInstance(
            frame.decode_frame(self.CONTENT_HEADER)[1], frame.Header)

    def test_decode_header_frame_bytes(self):
        self.assertEqual(frame.decode_frame(self.CONTENT_HEADER)[0], 23)

    def test_decode_header_frame_properties(self):
        frame_value = frame.decode_frame(self.CONTENT_HEADER)[1]
        assert isinstance(frame_value, frame.Header)
        self.assertIsInstance(frame_value.properties, spec.BasicProperties)

    def test_decode_frame_decoding_failure(self):
        self.assertEqual(frame.decode_frame(b'\x01\x00\x01\x00\x00\xce'),
                         (0, None))

    def test_decode_frame_decoding_no_end_byte(self):
        self.assertEqual(frame.decode_frame(self.BASIC_ACK[:-1]), (0, None))

    def test_decode_frame_decoding_wrong_end_byte(self):
        self.assertRaises(exceptions.InvalidFrameError, frame.decode_frame,
                          self.BASIC_ACK[:-1] + b'A')

    def test_decode_body_frame_instance(self):
        self.assertIsInstance(
            frame.decode_frame(self.BODY_FRAME)[1], frame.Body)

    def test_decode_body_frame_fragment(self):
        decoded = frame.decode_frame(self.BODY_FRAME)[1]
        assert isinstance(decoded, frame.Body)
        self.assertEqual(decoded.fragment, self.BODY_FRAME_VALUE)

    def test_decode_body_frame_fragment_consumed_bytes(self):
        self.assertEqual(frame.decode_frame(self.BODY_FRAME)[0], 28)

    def test_decode_heartbeat_frame(self):
        self.assertIsInstance(
            frame.decode_frame(self.HEARTBEAT)[1], frame.Heartbeat)

    def test_decode_heartbeat_frame_bytes_consumed(self):
        self.assertEqual(frame.decode_frame(self.HEARTBEAT)[0], 8)

    def test_decode_header_frame_timestamp_out_of_datetime_range(self):
        # `timestamp` is a u64, so a header can carry a value `datetime` cannot
        # hold. Decoding must not raise: an exception escaping here reaches the
        # connection's read path, which reports it as a lost stream and drops
        # the connection.
        table = b'\x02ts' + b'T' + struct.pack('>Q', 1772000000000)
        payload = (struct.pack('>HHQ', spec.BasicProperties.INDEX, 0, 0) +
                   struct.pack('>H', spec.BasicProperties.FLAG_HEADERS) +
                   struct.pack('>I', len(table)) + table)
        encoded = (struct.pack('>BHI', spec.FRAME_HEADER, 1, len(payload)) +
                   payload + bytes((spec.FRAME_END,)))
        consumed, frame_value = frame.decode_frame(encoded)
        self.assertEqual(consumed, len(encoded))
        assert isinstance(frame_value, frame.Header)
        self.assertEqual(frame_value.properties.headers, {'ts': 1772000000000})

    def test_decode_frame_invalid_frame_type(self):
        self.assertRaises(exceptions.InvalidFrameError, frame.decode_frame,
                          b'\x09\x00\x00\x00\x00\x00\x00\xce')

    def test_decode_malformed_method_and_header_frames_raise_invalid_frame_error(
            self):
        cases = (
            ('method_short', spec.FRAME_METHOD, b'\x00\x00'),
            ('method_unknown_id', spec.FRAME_METHOD,
             struct.pack('>I', 0xdeadbeef)),
            ('method_truncated_body', spec.FRAME_METHOD,
             struct.pack('>I', spec.Basic.Ack.INDEX) + b'\x00\x01'),
            ('header_short', spec.FRAME_HEADER, b'\x00\x00\x00\x00'),
            ('header_unknown_class', spec.FRAME_HEADER,
             struct.pack('>HHQ', 9999, 0, 0)),
            ('header_truncated_properties', spec.FRAME_HEADER,
             struct.pack('>HHQ', spec.BasicProperties.INDEX, 0, 0) + b'\x10'),
        )
        for name, frame_type, payload in cases:
            with self.subTest(case=name):
                raw = (struct.pack('>BHI', frame_type, 1, len(payload)) +
                       payload + bytes((spec.FRAME_END,)))
                with self.assertRaises(exceptions.InvalidFrameError):
                    frame.decode_frame(raw)
