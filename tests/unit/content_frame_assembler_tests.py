"""Tests for pika.channel.ContentFrameAssembler."""

import contextlib
import io
import marshal
import unittest
from unittest import mock

from pika import channel, exceptions, frame, spec


class ContentFrameAssemblerTests(unittest.TestCase):

    def setUp(self):
        self.obj = channel.ContentFrameAssembler()

    def test_init_method_frame(self):
        self.assertEqual(self.obj._method_frame, None)

    def test_init_header_frame(self):
        self.assertEqual(self.obj._header_frame, None)

    def test_init_seen_so_far(self):
        self.assertEqual(self.obj._seen_so_far, 0)

    def test_init_body_accumulator(self):
        self.assertIsNone(self.obj._body)

    def test_process_with_basic_deliver(self):
        value = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(value)
        self.assertEqual(self.obj._method_frame, value)

    def test_process_with_content_header(self):
        value = frame.Header(1, 100, spec.BasicProperties())
        self.obj.process(value)
        self.assertEqual(self.obj._header_frame, value)

    def test_process_with_body_frame_partial(self):
        value = frame.Header(1, 100, spec.BasicProperties())
        self.obj.process(value)
        value = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(value)
        value = frame.Body(1, b'abc123')
        self.obj.process(value)
        self.assertIs(self.obj._body, value.fragment)

    def test_process_with_full_message(self):
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        header_frame = frame.Header(1, 6, spec.BasicProperties())
        self.obj.process(header_frame)
        body_frame = frame.Body(1, b'abc123')
        response = self.obj.process(body_frame)
        self.assertEqual(response, (method_frame, header_frame, b'abc123'))

    def test_process_with_three_body_frames_returns_immutable_bytes(self):
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        header_frame = frame.Header(1, 6, spec.BasicProperties())
        self.obj.process(header_frame)
        self.obj.process(frame.Body(1, b'ab'))
        self.obj.process(frame.Body(1, b'cd'))
        response = self.obj.process(frame.Body(1, b'ef'))
        self.assertEqual(response, (method_frame, header_frame, b'abcdef'))
        self.assertIsInstance(response[2], bytes)

    def test_body_buffer_grows_with_what_arrived_not_the_claimed_size(self):
        self.obj.process(frame.Method(1, spec.Basic.Deliver()))
        self.obj.process(frame.Header(1, 1000, spec.BasicProperties()))
        self.obj.process(frame.Body(1, b'ab'))
        self.obj.process(frame.Body(1, b'cd'))
        self.assertEqual(len(self.obj._body.getbuffer()), 8)
        self.obj.process(frame.Body(1, b'f' * 96))
        self.assertEqual(len(self.obj._body.getbuffer()), 200)
        response = self.obj.process(frame.Body(1, b'e' * 900))
        self.assertEqual(response[2], b'abcd' + b'f' * 96 + b'e' * 900)

    def test_process_with_body_frame_six_bytes(self):
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        header_frame = frame.Header(1, 10, spec.BasicProperties())
        self.obj.process(header_frame)
        body_frame = frame.Body(1, b'abc123')
        self.obj.process(body_frame)
        self.assertEqual(self.obj._seen_so_far, 6)

    def test_process_with_body_frame_too_big(self):
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        header_frame = frame.Header(1, 6, spec.BasicProperties())
        self.obj.process(header_frame)
        body_frame = frame.Body(1, b'abcd1234')
        self.assertRaises(exceptions.BodyTooLongError, self.obj.process,
                          body_frame)

    def test_oversized_body_fragment_fails_before_accumulator_growth(self):
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        header_frame = frame.Header(1, 6, spec.BasicProperties())
        self.obj.process(header_frame)
        self.obj.process(frame.Body(1, b'abc'))

        with contextlib.ExitStack() as stack:
            buffer = stack.enter_context(
                mock.patch('pika.channel.io.BytesIO', wraps=io.BytesIO))
            raised = stack.enter_context(
                self.assertRaises(exceptions.BodyTooLongError))
            self.obj.process(frame.Body(1, b'defgh'))

        self.assertEqual((8, 6), raised.exception.args)
        buffer.assert_not_called()
        self.assertEqual(8, self.obj._seen_so_far)

    def test_process_with_unexpected_frame_type(self):
        value = frame.Method(1, spec.Basic.Qos())
        self.assertRaises(exceptions.UnexpectedFrameError, self.obj.process,
                          value)

    def test_reset_method_frame(self):
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        header_frame = frame.Header(1, 10, spec.BasicProperties())
        self.obj.process(header_frame)
        body_frame = frame.Body(1, b'abc123')
        self.obj.process(body_frame)
        self.obj._reset()
        self.assertEqual(self.obj._method_frame, None)

    def test_reset_header_frame(self):
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        header_frame = frame.Header(1, 10, spec.BasicProperties())
        self.obj.process(header_frame)
        body_frame = frame.Body(1, b'abc123')
        self.obj.process(body_frame)
        self.obj._reset()
        self.assertEqual(self.obj._header_frame, None)

    def test_reset_seen_so_far(self):
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        header_frame = frame.Header(1, 10, spec.BasicProperties())
        self.obj.process(header_frame)
        body_frame = frame.Body(1, b'abc123')
        self.obj.process(body_frame)
        self.obj._reset()
        self.assertEqual(self.obj._seen_so_far, 0)

    def test_reset_body_accumulator(self):
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        header_frame = frame.Header(1, 10, spec.BasicProperties())
        self.obj.process(header_frame)
        body_frame = frame.Body(1, b'abc123')
        self.obj.process(body_frame)
        self.obj._reset()
        self.assertIsNone(self.obj._body)

    def test_ascii_bytes_body_instance(self):
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        header_frame = frame.Header(1, 11, spec.BasicProperties())
        self.obj.process(header_frame)
        body_frame = frame.Body(1, b'foo-bar-baz')
        result = self.obj.process(body_frame)
        assert result is not None
        method_frame, header_frame, body_value = result
        self.assertIsInstance(body_value, bytes)

    def test_ascii_body_value(self):
        expectation = b'foo-bar-baz'
        self.obj = channel.ContentFrameAssembler()
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        header_frame = frame.Header(1, 11, spec.BasicProperties())
        self.obj.process(header_frame)
        body_frame = frame.Body(1, b'foo-bar-baz')
        result = self.obj.process(body_frame)
        assert result is not None
        method_frame, header_frame, body_value = result
        self.assertEqual(body_value, expectation)
        self.assertIsInstance(body_value, bytes)

    def test_binary_non_unicode_value(self):
        expectation = ('a', 0.8)
        self.obj = channel.ContentFrameAssembler()
        method_frame = frame.Method(1, spec.Basic.Deliver())
        self.obj.process(method_frame)
        marshalled_body = marshal.dumps(expectation)
        header_frame = frame.Header(1, len(marshalled_body),
                                    spec.BasicProperties())
        self.obj.process(header_frame)
        body_frame = frame.Body(1, marshalled_body)
        result = self.obj.process(body_frame)
        assert result is not None
        method_frame, header_frame, body_value = result
        self.assertEqual(marshal.loads(body_value), expectation)

    def test_a_body_abandoned_mid_way_does_not_pad_the_next(self):
        # A peer that breaks the protocol: a new delivery before the first body completes.
        for value in (frame.Method(1, spec.Basic.Deliver()),
                      frame.Header(1, 1000, spec.BasicProperties()),
                      frame.Body(1, b'ab'), frame.Body(1, b'cd'),
                      frame.Method(1, spec.Basic.Deliver()),
                      frame.Header(1, 6, spec.BasicProperties())):
            self.assertIsNone(self.obj.process(value))
        result = self.obj.process(frame.Body(1, b'ef'))
        assert result is not None
        self.assertEqual(result[2], b'abcdef')
