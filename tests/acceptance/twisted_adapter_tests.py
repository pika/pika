"""Twisted adapter test."""

import functools
import unittest
from unittest import mock

import pytest
from twisted.internet import defer, reactor
from twisted.internet import error as twisted_error
from twisted.python.failure import Failure

import pika
from pika import exceptions, spec
from pika.adapters.twisted_connection import (
    ClosableDeferredQueue,
    ReceivedMessage,
    TwistedChannel,
    TwistedProtocolConnection,
    _TimerHandle,
    _TwistedConnectionAdapter,
)
from pika.exceptions import (
    AMQPConnectionError,
    ChannelClosedByBroker,
    ChannelWrongStateError,
    ConnectionClosedByBroker,
    ConnectionClosedByClient,
    ConsumerCancelled,
    DuplicateGetOkCallback,
    NackError,
    UnroutableError,
)
from pika.frame import Method


class TestCase(unittest.TestCase):
    """
    Imported from twisted.trial.unittest.TestCase.

    We only want the assertFailure implementation, using the class directly hides some assertion
    errors.
    """

    def assertFailure(self, d, *expectedFailures):
        """
        Fail if C{deferred} does not errback with one of C{expectedFailures}.

        Returns the original Deferred with callbacks added. You will need to return this Deferred
        from your test case.
        """

        def _cb(ignore):
            raise self.failureException(
                f'did not catch an error, instead got {ignore!r}')

        def _eb(failure):
            if failure.check(*expectedFailures):
                return failure.value
            output = (f'\nExpected: {expectedFailures!r}\nGot:\n{failure!s}')
            raise self.failureException(output)

        return d.addCallbacks(_cb, _eb)


class ClosableDeferredQueueTestCase(TestCase):

    @pytest.mark.timeout(5)
    def test_put_closed(self):
        # Verify that the .put() method errbacks when the queue is closed.
        q = ClosableDeferredQueue()
        q.closed = RuntimeError('testing')
        d = self.assertFailure(q.put(None), RuntimeError)
        d.addCallback(lambda e: self.assertEqual(e.args[0], 'testing'))
        assert d.called

    @pytest.mark.timeout(5)
    def test_get_closed(self):
        # Verify that the .get() method errbacks when the queue is closed.
        q = ClosableDeferredQueue()
        q.closed = RuntimeError('testing')
        d = self.assertFailure(q.get(), RuntimeError)
        d.addCallback(lambda e: self.assertEqual(e.args[0], 'testing'))
        assert d.called

    def test_close(self):
        # Verify that the queue can be closed.
        q = ClosableDeferredQueue()
        reason = RuntimeError('testing')
        q.close(reason)
        self.assertEqual(q.closed, reason)
        self.assertEqual(q.waiting, [])
        self.assertEqual(q.pending, [])

    def test_close_waiting(self):
        # Verify that the deferred waiting for new data are errbacked when the
        # queue is closed.
        q = ClosableDeferredQueue()
        d = q.get()
        q.close(RuntimeError('testing'))
        self.assertTrue(q.closed)
        self.assertEqual(q.waiting, [])
        self.assertEqual(q.pending, [])
        self.assertFailure(d, RuntimeError)
        assert d.called

    def test_close_twice(self):
        # If a queue it called twice, it must not crash.
        q = ClosableDeferredQueue()
        reason = RuntimeError('testing')
        q.close(reason)
        self.assertEqual(q.closed, reason)
        q.close(reason)
        self.assertEqual(q.closed, reason)


class TwistedChannelTestCase(TestCase):

    def setUp(self):
        self.pika_channel = mock.Mock()
        self.channel = TwistedChannel(self.pika_channel)
        # This is only needed on Python2 for functools.wraps to work.
        wrapped = (
            'basic_cancel',
            'basic_get',
            'basic_qos',
            'basic_recover',
            'exchange_bind',
            'exchange_unbind',
            'exchange_declare',
            'exchange_delete',
            'confirm_delivery',
            'flow',
            'queue_bind',
            'queue_declare',
            'queue_delete',
            'queue_purge',
            'queue_unbind',
            'tx_commit',
            'tx_rollback',
            'tx_select',
        )
        for meth_name in wrapped:
            getattr(self.pika_channel, meth_name).__name__ = meth_name

    def test_repr(self):
        self.pika_channel.__repr__ = mock.Mock(return_value='<TestChannel>')
        self.assertEqual(
            repr(self.channel),
            '<TwistedChannel channel=<TestChannel>>',
        )

    @pytest.mark.timeout(5)
    def test_on_close(self):
        # Verify that the channel can be closed and that pending calls and
        # consumers are errbacked.
        self.pika_channel.add_on_close_callback.assert_called_with(
            self.channel._on_channel_closed)
        call = defer.Deferred()
        self.channel._calls = {call}
        consumer_mock = mock.Mock()
        self.channel._consumers = {'test-delivery-tag': consumer_mock}
        error = RuntimeError('testing')
        self.channel._on_channel_closed(mock.Mock(), error)
        consumer_mock.close.assert_called_once_with(error)
        self.assertEqual(len(self.channel._calls), 0)
        self.assertEqual(len(self.channel._consumers), 0)
        self.assertFailure(call, RuntimeError)
        assert call.called

    @pytest.mark.timeout(5)
    def test_basic_consume(self):
        # Verify that the basic_consume method works properly.
        d = self.channel.basic_consume(queue='testqueue')
        self.pika_channel.basic_consume.assert_called_once()
        kwargs = self.pika_channel.basic_consume.call_args_list[0][1]
        self.assertEqual(kwargs['queue'], 'testqueue')
        on_message = kwargs['on_message_callback']

        def check_cb(result):
            queue, _consumer_tag = result
            # Make sure the queue works
            queue_get_d = queue.get()
            queue_get_d.addCallback(
                self.assertEqual,
                (self.channel, 'testmethod', 'testprops', 'testbody'))
            # Simulate reception of a message
            on_message('testchan', 'testmethod', 'testprops', 'testbody')
            return queue_get_d

        d.addCallback(check_cb)
        # Simulate a ConsumeOk from the server
        frame = Method(1, spec.Basic.ConsumeOk(consumer_tag='testconsumertag'))
        kwargs['callback'](frame)
        assert d.called

    @pytest.mark.timeout(5)
    def test_basic_consume_while_closed(self):
        # Verify that a Failure is returned when the channel's basic_consume
        # is called and the channel is closed.
        error = RuntimeError('testing')
        self.channel._on_channel_closed(mock.Mock(), error)
        d = self.channel.basic_consume(queue='testqueue')
        self.assertFailure(d, RuntimeError)
        assert d.called

    @pytest.mark.timeout(5)
    def test_basic_consume_failure(self):
        # Verify that a Failure is returned when the channel's basic_consume
        # method fails.
        self.pika_channel.basic_consume.side_effect = RuntimeError()
        d = self.channel.basic_consume(queue='testqueue')
        self.assertFailure(d, RuntimeError)
        assert d.called
        # A Deferred left here is errbacked, unhandled, when the channel closes.
        self.assertEqual(self.channel._calls, set())

    def test_basic_consume_errback_on_close(self):
        # Verify Deferreds that haven't had their callback invoked errback when
        # the channel closes.
        d = self.channel.basic_consume(queue='testqueue')
        self.channel._on_channel_closed(mock.Mock(),
                                        ChannelClosedByBroker(404, 'NOT FOUND'))
        self.assertFailure(d, ChannelClosedByBroker)
        assert d.called

    @pytest.mark.timeout(5)
    def test_queue_delete(self):
        # Verify that the consumers are cleared when a queue is deleted.
        queue_obj = mock.Mock()
        self.channel._consumers = {
            'test-delivery-tag': queue_obj,
        }
        self.channel._queue_name_to_consumer_tags['testqueue'] = {
            'test-delivery-tag'
        }
        self.channel._calls = set()
        self.pika_channel.queue_delete.__name__ = 'queue_delete'
        d = self.channel.queue_delete(queue='testqueue')
        self.pika_channel.queue_delete.assert_called_once()
        call_kw = self.pika_channel.queue_delete.call_args_list[0][1]
        self.assertEqual(call_kw['queue'], 'testqueue')

        def check(_):
            self.assertEqual(len(self.channel._consumers), 0)
            queue_obj.close.assert_called_once()
            close_call_args = queue_obj.close.call_args_list[0][0]
            self.assertEqual(len(close_call_args), 1)
            self.assertTrue(isinstance(close_call_args[0], ConsumerCancelled))

        d.addCallback(check)
        # Simulate a server response
        self.assertEqual(len(self.channel._calls), 1)
        next(iter(self.channel._calls)).callback(None)
        assert d.called

    @pytest.mark.timeout(5)
    def test_wrapped_method(self):
        # Verify that the wrapped method is called and the result is properly
        # transmitted via the Deferred.
        self.pika_channel.queue_declare.__name__ = 'queue_declare'
        d = self.channel.queue_declare(queue='testqueue')
        self.pika_channel.queue_declare.assert_called_once()
        call_kw = self.pika_channel.queue_declare.call_args_list[0][1]
        self.assertIn('queue', call_kw)
        self.assertEqual(call_kw['queue'], 'testqueue')
        self.assertIn('callback', call_kw)
        self.assertTrue(callable(call_kw['callback']))
        call_kw['callback']('testresult')
        d.addCallback(self.assertEqual, 'testresult')
        assert d.called

    @pytest.mark.timeout(5)
    def test_wrapped_method_while_closed(self):
        # Verify that a Failure is returned when one of the channel's wrapped
        # methods is called and the channel is closed.
        error = RuntimeError('testing')
        self.channel._on_channel_closed(mock.Mock(), error)
        self.pika_channel.queue_declare.__name__ = 'queue_declare'
        d = self.channel.queue_declare(queue='testqueue')
        self.assertFailure(d, RuntimeError)
        assert d.called

    @pytest.mark.timeout(5)
    def test_wrapped_method_multiple_args(self):
        # Verify that multiple arguments to the callback are properly converted
        # to a tuple for the Deferred's result.
        self.pika_channel.queue_declare.__name__ = 'queue_declare'
        d = self.channel.queue_declare(queue='testqueue')
        call_kw = self.pika_channel.queue_declare.call_args_list[0][1]
        call_kw['callback']('testresult-1', 'testresult-2')
        d.addCallback(self.assertEqual, ('testresult-1', 'testresult-2'))
        assert d.called

    @pytest.mark.timeout(5)
    def test_wrapped_method_failure(self):
        # Verify that exceptions are properly handled in wrapped methods.
        error = RuntimeError('testing')
        self.pika_channel.queue_declare.__name__ = 'queue_declare'
        self.pika_channel.queue_declare.side_effect = error
        d = self.channel.queue_declare(queue='testqueue')
        self.assertFailure(d, RuntimeError)
        assert d.called
        self.assertEqual(self.channel._calls, set())

    def test_method_not_wrapped(self):
        # Test that only methods that can be wrapped are wrapped.
        result = self.channel.basic_ack()
        self.assertFalse(isinstance(result, defer.Deferred))
        self.pika_channel.basic_ack.assert_called_once()

    def test_passthrough(self):
        # Check the simple attribute passthroughs
        attributes = (
            'channel_number',
            'connection',
            'is_closed',
            'is_closing',
            'is_open',
            'flow_active',
            'consumer_tags',
        )
        for name in attributes:
            value = f'testvalue-{name}'
            setattr(self.pika_channel, name, value)
            self.assertEqual(getattr(self.channel, name), value)

    def test_callback_deferred(self):
        # Check that the deferred will be called back.
        d = defer.Deferred()
        replies = [spec.Basic.CancelOk]
        self.channel.callback_deferred(d, replies)
        self.pika_channel.add_callback.assert_called_with(d.callback, replies)

    def test_add_on_return_callback(self):
        # Check that the deferred contains the right value.
        cb = mock.Mock()
        self.channel.add_on_return_callback(cb)
        self.pika_channel.add_on_return_callback.assert_called_once()
        self.pika_channel.add_on_return_callback.call_args[0][0]('testchannel',
                                                                 'testmethod',
                                                                 'testprops',
                                                                 'testbody')
        cb.assert_called_once()
        self.assertEqual(len(cb.call_args[0]), 1)
        self.assertEqual(cb.call_args[0][0],
                         (self.channel, 'testmethod', 'testprops', 'testbody'))

    @pytest.mark.timeout(5)
    def test_basic_cancel(self):
        # Verify that basic_cancels calls clean up the consumer queue.
        # Real queues rather than bare Mocks: the cancel reads their pending
        # deliveries, and a Mock makes that raise.
        queue_obj = mock.Mock(wraps=ClosableDeferredQueue())
        queue_obj.pending = []
        queue_obj_2 = mock.Mock(wraps=ClosableDeferredQueue())
        queue_obj_2.pending = []
        self.channel._consumers['test-consumer'] = queue_obj
        self.channel._consumers['test-consumer-2'] = queue_obj_2
        self.channel._queue_name_to_consumer_tags.update({
            'testqueue': {'test-consumer'},
            'testqueue-2': {'test-consumer-2'},
        })
        d = self.channel.basic_cancel('test-consumer')

        self.pika_channel.basic_cancel.assert_called_once()
        self.pika_channel.basic_cancel.call_args[1]['callback'](Method(
            1, spec.Basic.CancelOk(consumer_tag='test-consumer')))
        assert d.called

        # Asserted here rather than in a Deferred callback: this TestCase is a
        # plain unittest one, so a failure raised in a callback stays in the
        # Deferred and the test passes with an unhandled-error warning.
        results = []
        d.addCallback(results.append)
        self.assertEqual(len(results), 1)
        self.assertTrue(isinstance(results[0], Method))
        queue_obj.close.assert_called_once()
        self.assertTrue(
            isinstance(queue_obj.close.call_args[0][0], ConsumerCancelled))
        self.assertEqual(len(self.channel._consumers), 1)
        queue_obj_2.close.assert_not_called()
        self.assertEqual(self.channel._queue_name_to_consumer_tags['testqueue'],
                         set())

    @pytest.mark.timeout(5)
    def test_basic_cancel_no_consumer(self):
        # Verify that basic_cancel does not crash if there is no consumer.
        d = self.channel.basic_cancel('test-consumer')

        def check(result):
            self.assertTrue(isinstance(result, Method))

        d.addCallback(check)
        self.pika_channel.basic_cancel.assert_called_once()
        self.pika_channel.basic_cancel.call_args[1]['callback'](Method(
            1, spec.Basic.CancelOk(consumer_tag='test-consumer')))
        assert d.called

    def test_cancel_rejects_deliveries_pending_on_the_queue(self):
        # A delivery that arrives while the cancel is in flight now reaches the
        # queue rather than being rejected by the channel (#1389), and close()
        # discards what is pending, so the cancel must reject them first or the
        # broker holds them unacknowledged until the channel closes.
        queue_obj = mock.Mock(wraps=ClosableDeferredQueue())
        queue_obj.pending = [
            ReceivedMessage(channel=self.channel,
                            method=spec.Basic.Deliver(delivery_tag=7),
                            properties=None,
                            body=b'body')
        ]
        self.channel._consumers['test-consumer'] = queue_obj
        self.channel._queue_name_to_consumer_tags['testqueue'] = {
            'test-consumer'
        }

        self.channel._on_consumer_cancelled(
            Method(1, spec.Basic.CancelOk(consumer_tag='test-consumer')))

        self.pika_channel.basic_reject.assert_called_once_with(7, requeue=True)
        queue_obj.close.assert_called_once()

    def test_basic_consume_records_an_auto_ack_consumer(self):
        # The cancel path reads this to decide whether rejecting is safe, so the
        # recording is what stands between an auto_ack consumer and a 406 that
        # closes the channel.
        d = self.channel.basic_consume(queue='testqueue', auto_ack=True)
        self.pika_channel.basic_consume.assert_called_once()
        kwargs = self.pika_channel.basic_consume.call_args_list[0][1]
        kwargs['callback'](Method(
            1, spec.Basic.ConsumeOk(consumer_tag='noack-tag')))

        self.assertTrue(d.called)
        self.assertIn('noack-tag', self.channel._consumers_with_noack)

    def test_queue_delete_forgets_an_auto_ack_consumer(self):
        # Left behind, the entry makes a later consumer that reuses the tag skip
        # the reject it needs, and the set grows for the life of the channel.
        self.channel._consumers['t'] = mock.Mock(wraps=ClosableDeferredQueue())
        self.channel._consumers_with_noack.add('t')
        self.channel._queue_name_to_consumer_tags['q'] = {'t'}
        self.pika_channel.queue_delete.return_value = None

        d = self.channel.queue_delete('q')
        self.pika_channel.queue_delete.call_args[1]['callback'](Method(
            1, spec.Queue.DeleteOk(message_count=0)))

        self.assertTrue(d.called)
        self.assertNotIn('t', self.channel._consumers_with_noack)

    def test_cancel_does_not_reject_for_an_auto_ack_consumer(self):
        # The broker keeps no delivery tag for an auto_ack delivery, so
        # rejecting one draws 406 PRECONDITION_FAILED and closes the channel,
        # taking every other consumer on it down with it.
        queue_obj = mock.Mock(wraps=ClosableDeferredQueue())
        queue_obj.pending = [
            ReceivedMessage(channel=self.channel,
                            method=spec.Basic.Deliver(delivery_tag=3),
                            properties=None,
                            body=b'body')
        ]
        self.channel._consumers['noack-consumer'] = queue_obj
        self.channel._consumers_with_noack.add('noack-consumer')
        self.channel._queue_name_to_consumer_tags['testqueue'] = {
            'noack-consumer'
        }

        self.channel._on_consumer_cancelled(
            Method(1, spec.Basic.CancelOk(consumer_tag='noack-consumer')))

        self.pika_channel.basic_reject.assert_not_called()
        queue_obj.close.assert_called_once()

    def test_consumer_cancelled_by_broker(self):
        # Verify that server-originating cancels are handled.
        self.pika_channel.add_on_cancel_callback.assert_called_with(
            self.channel._on_consumer_cancelled_by_broker)
        # A real queue rather than a bare Mock: the cancel path reads its
        # pending deliveries to reject them before discarding the queue.
        queue_obj = mock.Mock(wraps=ClosableDeferredQueue())
        queue_obj.pending = []
        self.channel._consumers['test-consumer'] = queue_obj
        self.channel._queue_name_to_consumer_tags['testqueue'] = {
            'test-consumer'
        }
        self.channel._on_consumer_cancelled_by_broker(
            Method(1, spec.Basic.Cancel(consumer_tag='test-consumer')))
        queue_obj.close.assert_called_once()
        self.assertTrue(
            isinstance(queue_obj.close.call_args[0][0], ConsumerCancelled))
        self.assertEqual(self.channel._consumers, {})
        self.assertEqual(self.channel._queue_name_to_consumer_tags['testqueue'],
                         set())

    @pytest.mark.timeout(5)
    def test_basic_get(self):
        # Verify that the basic_get method works properly.
        d = self.channel.basic_get(queue='testqueue')
        self.pika_channel.basic_get.assert_called_once()
        kwargs = self.pika_channel.basic_get.call_args_list[0][1]
        self.assertEqual(kwargs['queue'], 'testqueue')

        def check_cb(result):
            self.assertEqual(
                result, (self.channel, 'testmethod', 'testprops', 'testbody'))

        d.addCallback(check_cb)
        # Simulate reception of a message
        kwargs['callback']('testchannel', 'testmethod', 'testprops', 'testbody')
        assert d.called

    def test_basic_get_twice(self):
        # Verify that the basic_get method raises the proper exception when
        # called twice.
        self.channel.basic_get(queue='testqueue')
        self.assertRaises(DuplicateGetOkCallback, self.channel.basic_get,
                          'testqueue')

    def test_basic_get_after_a_synchronous_failure(self):
        self.pika_channel.basic_get.side_effect = ChannelWrongStateError(
            'closing')
        d = self.channel.basic_get(queue='testqueue')
        self.assertIsNone(self.channel._basic_get_deferred)
        trapped = []
        d.addErrback(lambda f: trapped.append(f.trap(ChannelWrongStateError)))
        self.assertEqual(trapped, [ChannelWrongStateError])
        self.pika_channel.basic_get.side_effect = None
        self.channel.basic_get(queue='testqueue')
        self.assertEqual(self.pika_channel.basic_get.call_count, 2)

    @pytest.mark.timeout(5)
    def test_cancelled_basic_get_requeues_its_late_message(self):
        cases = [
            (False, True, [mock.call(7, requeue=True)]),
            (True, True, []),
            (False, False, []),
        ]
        for auto_ack, is_open, rejected in cases:
            with self.subTest(auto_ack=auto_ack, is_open=is_open):
                self.pika_channel.reset_mock()
                self.pika_channel.is_open = is_open
                d = self.channel.basic_get(queue='testqueue', auto_ack=auto_ack)
                d.cancel()
                self.assertFailure(d, defer.CancelledError)
                self.pika_channel.basic_get.call_args[1]['callback'](
                    self.pika_channel, spec.Basic.GetOk(delivery_tag=7),
                    spec.BasicProperties(), b'late')
                self.assertEqual(self.pika_channel.basic_reject.call_args_list,
                                 rejected)
                self.assertIsNone(self.channel._basic_get_deferred)

    @pytest.mark.timeout(5)
    def test_basic_get_empty(self):
        # Verify that the basic_get method works when the queue is empty.
        self.pika_channel.add_callback.assert_called_with(
            self.channel._on_getempty, [spec.Basic.GetEmpty], False)
        d = self.channel.basic_get(queue='testqueue')
        self.channel._on_getempty(mock.Mock())
        d.addCallback(self.assertIsNone)
        assert d.called

    def test_basic_nack(self):
        # Verify that basic_nack is transmitted properly.
        self.channel.basic_nack(123)
        self.pika_channel.basic_nack.assert_called_once_with(delivery_tag=123,
                                                             multiple=False,
                                                             requeue=True)

    @pytest.mark.timeout(5)
    def test_basic_publish(self):
        # Verify that basic_publish wraps properly.
        d = self.channel.basic_publish('testexch',
                                       routing_key='testrk',
                                       body=b'testbody')
        self.pika_channel.basic_publish.assert_called_once_with(
            # Args are converted to kwargs
            exchange='testexch',
            routing_key='testrk',
            body=b'testbody',
            # Defaults
            mandatory=False,
            properties=None)
        assert d.called

    def test_basic_publish_failure_returns_a_failed_deferred(self):
        self.pika_channel.basic_publish.side_effect = RuntimeError('testing')
        d = self.channel.basic_publish('', '', b'')
        self.assertFailure(d, RuntimeError)
        assert d.called

    @pytest.mark.timeout(5)
    def test_basic_publish_closed(self):
        # Verify that a Failure is returned when the channel's basic_publish
        # is called and the channel is closed.
        self.channel._on_channel_closed(mock.Mock(), RuntimeError('testing'))
        d = self.channel.basic_publish('', '', b'')
        self.pika_channel.basic_publish.assert_not_called()
        d = self.assertFailure(d, RuntimeError)
        d.addCallback(lambda e: self.assertEqual(e.args[0], 'testing'))
        assert d.called

    def _test_wrapped_func(self, func, kwargs, do_callback=False):
        func.assert_called_once()
        call_kw = {
            key: value
            for key, value in func.call_args[1].items()
            if key != 'callback'
        }
        self.assertEqual(kwargs, call_kw)
        if do_callback:
            func.call_args[1]['callback'](do_callback)

    @pytest.mark.timeout(5)
    def test_basic_qos(self):
        # Verify that basic_qos wraps properly.
        d = self.channel.basic_qos(prefetch_size=2)
        # Defaults
        kwargs = {'prefetch_size': 2, 'prefetch_count': 0, 'global_qos': False}
        self._test_wrapped_func(self.pika_channel.basic_qos, kwargs, True)
        assert d.called

    def test_basic_reject(self):
        # Verify that basic_reject is transmitted properly.
        self.channel.basic_reject(123)
        self.pika_channel.basic_reject.assert_called_once_with(delivery_tag=123,
                                                               requeue=True)

    @pytest.mark.timeout(5)
    def test_basic_recover(self):
        # Verify that basic_recover wraps properly.
        d = self.channel.basic_recover()
        self._test_wrapped_func(self.pika_channel.basic_recover,
                                {'requeue': False}, True)
        assert d.called

    def test_close(self):
        # Verify that close wraps properly.
        self.channel.close()
        self.pika_channel.close.assert_called_once_with(
            reply_code=0, reply_text='Normal shutdown')

    @pytest.mark.timeout(5)
    def test_confirm_delivery(self):
        # Verify that confirm_delivery works
        d = self.channel.confirm_delivery()
        self.pika_channel.confirm_delivery.assert_called_once()
        self.assertEqual(
            self.pika_channel.confirm_delivery.call_args[1]
            ['ack_nack_callback'], self.channel._on_delivery_confirmation)

        def send_message(_result):
            d = self.channel.basic_publish('testexch', 'testrk', b'testbody')
            frame = Method(1, spec.Basic.Ack(delivery_tag=1))
            self.channel._on_delivery_confirmation(frame)
            return d

        def check_response(frame_method):
            self.assertTrue(isinstance(frame_method, spec.Basic.Ack))

        d.addCallback(send_message)
        d.addCallback(check_response)
        # Simulate Confirm.SelectOk
        self.pika_channel.confirm_delivery.call_args[1]['callback'](None)
        assert d.called

    @pytest.mark.timeout(5)
    def test_confirm_delivery_nacked(self):
        # Verify that messages can be nacked when delivery
        # confirmation is on.
        d = self.channel.confirm_delivery()

        def send_message(_result):
            d = self.channel.basic_publish('testexch', 'testrk', b'testbody')
            frame = Method(1, spec.Basic.Nack(delivery_tag=1))
            self.channel._on_delivery_confirmation(frame)
            return d

        def check_response(error):
            self.assertIsInstance(error.value, NackError)
            self.assertEqual(len(error.value.messages), 0)

        d.addCallback(send_message)
        d.addCallbacks(self.fail, check_response)
        # Simulate Confirm.SelectOk
        self.pika_channel.confirm_delivery.call_args[1]['callback'](None)
        assert d.called

    @pytest.mark.timeout(5)
    def test_confirm_delivery_returned(self):
        # Verify handling of unroutable messages.
        d = self.channel.confirm_delivery()
        self.pika_channel.add_on_return_callback.assert_called_once()
        return_cb = self.pika_channel.add_on_return_callback.call_args[0][0]

        def send_message(_result):
            d = self.channel.basic_publish('testexch', 'testrk', b'testbody')
            # Send the Basic.Return frame
            method = spec.Basic.Return(exchange='testexch',
                                       routing_key='testrk')
            return_cb(self.channel, method, spec.BasicProperties(), b'testbody')
            # Send the Basic.Ack frame
            frame = Method(1, spec.Basic.Ack(delivery_tag=1))
            self.channel._on_delivery_confirmation(frame)
            return d

        def check_response(error):
            self.assertIsInstance(error.value, UnroutableError)
            self.assertEqual(len(error.value.messages), 1)
            msg = error.value.messages[0]
            self.assertEqual(msg.body, b'testbody')

        d.addCallbacks(send_message, self.fail)
        d.addCallbacks(self.fail, check_response)
        # Simulate Confirm.SelectOk
        self.pika_channel.confirm_delivery.call_args[1]['callback'](None)
        assert d.called

    @pytest.mark.timeout(5)
    def test_confirm_delivery_returned_nacked(self):
        # Verify that messages can be nacked when delivery
        # confirmation is on.
        d = self.channel.confirm_delivery()
        self.pika_channel.add_on_return_callback.assert_called_once()
        return_cb = self.pika_channel.add_on_return_callback.call_args[0][0]

        def send_message(_result):
            d = self.channel.basic_publish('testexch', 'testrk', b'testbody')
            # Send the Basic.Return frame
            method = spec.Basic.Return(exchange='testexch',
                                       routing_key='testrk')
            return_cb(self.channel, method, spec.BasicProperties(), b'testbody')
            # Send the Basic.Nack frame
            frame = Method(1, spec.Basic.Nack(delivery_tag=1))
            self.channel._on_delivery_confirmation(frame)
            return d

        def check_response(error):
            self.assertTrue(isinstance(error.value, NackError))
            self.assertEqual(len(error.value.messages), 1)
            msg = error.value.messages[0]
            self.assertEqual(msg.body, b'testbody')

        d.addCallback(send_message)
        d.addCallbacks(self.fail, check_response)
        self.pika_channel.confirm_delivery.call_args[1]['callback'](None)
        assert d.called

    @pytest.mark.timeout(5)
    def test_confirm_delivery_multiple(self):
        # Verify that multiple messages can be acked at once when
        # delivery confirmation is on.
        d = self.channel.confirm_delivery()

        def send_message(_result):
            d1 = self.channel.basic_publish('testexch', 'testrk', b'testbody1')
            d2 = self.channel.basic_publish('testexch', 'testrk', b'testbody2')
            frame = Method(1, spec.Basic.Ack(delivery_tag=2, multiple=True))
            self.channel._on_delivery_confirmation(frame)
            return defer.DeferredList([d1, d2])

        def check_response(results):
            self.assertTrue(len(results), 2)
            for is_ok, result in results:
                self.assertTrue(is_ok)
                self.assertTrue(isinstance(result, spec.Basic.Ack))

        d.addCallback(send_message)
        d.addCallback(check_response)
        self.pika_channel.confirm_delivery.call_args[1]['callback'](None)
        assert d.called

    @pytest.mark.timeout(5)
    def test_cancelled_call_ignores_its_late_reply_and_the_close(self):
        self.pika_channel.queue_declare.__name__ = 'queue_declare'
        d = self.channel.queue_declare(queue='testqueue')
        d.cancel()
        self.assertFailure(d, defer.CancelledError)
        self.assertEqual(self.channel._calls, set())
        # Twisted suppresses one late callback after a cancel; a second
        # firing, from the close, is what raised AlreadyCalledError.
        self.pika_channel.queue_declare.call_args[1]['callback']('late')
        self.channel._on_channel_closed(mock.Mock(), RuntimeError('testing'))
        assert self.channel.on_closed.called

    @pytest.mark.timeout(5)
    def test_cancelled_basic_consume_cancels_the_consumer(self):
        self.pika_channel.is_open = True
        d = self.channel.basic_consume(queue='testqueue')
        d.cancel()
        self.assertFailure(d, defer.CancelledError)
        kwargs = self.pika_channel.basic_consume.call_args[1]
        kwargs['callback'](Method(
            1, spec.Basic.ConsumeOk(consumer_tag='testconsumertag')))
        self.pika_channel.basic_cancel.assert_called_once_with(
            'testconsumertag')
        kwargs['on_message_callback'](self.pika_channel,
                                      spec.Basic.Deliver(delivery_tag=3), None,
                                      b'in flight')
        self.pika_channel.basic_reject.assert_called_once_with(3, requeue=True)
        self.assertEqual(self.channel._consumers, {})
        self.assertEqual(self.channel._calls, set())
        self.channel._on_channel_closed(mock.Mock(), RuntimeError('testing'))

    @pytest.mark.timeout(5)
    def test_delivery_confirmation_errback_on_close(self):
        # Verify deliveries that haven't had their callback invoked errback when
        # the channel closes.
        d = self.channel.confirm_delivery()
        # Simulate Confirm.SelectOk
        self.pika_channel.confirm_delivery.call_args[1]['callback'](None)

        def send_message_and_close_channel(_result):
            d = self.channel.basic_publish('testexch', 'testrk', b'testbody')
            self.channel._on_channel_closed(mock.Mock(),
                                            RuntimeError('testing'))
            self.assertEqual(len(self.channel._deliveries), 0)
            return d

        d.addCallback(send_message_and_close_channel)
        self.assertFailure(d, RuntimeError)
        assert d.called


class TwistedProtocolConnectionTestCase(TestCase):

    def setUp(self):
        self.conn = TwistedProtocolConnection()
        # Assert/set on self.conn_impl_mock (a Mock) rather than through
        # self.conn._impl, whose static type is the real connection.
        self.conn_impl_mock = mock.Mock()
        self.conn._impl = self.conn_impl_mock

    @pytest.mark.timeout(5)
    def test_connection(self):
        # Verify that the connection opening is properly wrapped.
        transport = mock.Mock()
        self.conn.connectionMade = mock.Mock()
        self.conn.makeConnection(transport)
        self.conn_impl_mock.connection_made.assert_called_once_with(transport)
        self.conn.connectionMade.assert_called_once()
        d = self.conn.ready
        assert d is not None
        self.conn._on_connection_ready(mock.Mock())
        assert d.called

    @pytest.mark.timeout(5)
    def test_channel(self):
        # Verify that the request for a channel works properly.
        channel = mock.Mock()
        self.conn_impl_mock.channel.side_effect = lambda n, cb: cb(channel)
        d = self.conn.channel()
        self.conn_impl_mock.channel.assert_called_once()

        def check(result):
            self.assertTrue(isinstance(result, TwistedChannel))

        d.addCallback(check)
        assert d.called

    @pytest.mark.timeout(5)
    def test_channel_errback_if_connection_closed(self):
        # Verify calls to channel() that haven't had their callback invoked
        # errback when the connection closes.
        self.conn._on_connection_ready(mock.Mock())

        d = self.conn.channel()

        self.conn._on_connection_closed(mock.Mock(), RuntimeError('testing'))

        self.assertEqual(len(self.conn._calls), 0)
        self.assertFailure(d, RuntimeError)
        assert d.called

    @pytest.mark.timeout(5)
    def test_cancelled_channel_is_closed_and_the_connection_close_fires(self):
        impl_channel = mock.Mock(is_closing=False, is_closed=False)
        self.conn_impl_mock.channel.return_value = impl_channel
        self.conn._on_connection_ready(mock.Mock())
        closed = self.conn.closed
        assert closed is not None

        d = self.conn.channel()
        d.cancel()
        self.assertFailure(d, defer.CancelledError)
        impl_channel.close.assert_called_once_with()
        self.assertEqual(len(self.conn._calls), 0)
        # A late open callback, which the real channel suppresses once closing.
        self.conn_impl_mock.channel.call_args[0][1](impl_channel)

        self.conn._on_connection_closed(mock.Mock(), RuntimeError('testing'))
        assert closed.called

    @pytest.mark.timeout(5)
    def test_connection_close_skips_a_channel_an_errback_cancelled(self):
        self.conn_impl_mock.channel.return_value = mock.Mock(is_closing=False,
                                                             is_closed=False)
        self.conn._on_connection_ready(mock.Mock())
        closed = self.conn.closed
        assert closed is not None
        first, second = self.conn.channel(), self.conn.channel()
        for d, other in ((first, second), (second, first)):
            d.addErrback(lambda _f, o=other: o.cancel())
        self.conn._on_connection_closed(mock.Mock(), RuntimeError('testing'))
        assert closed.called

    @pytest.mark.timeout(5)
    def test_channel_raises_impl_error_synchronously(self):
        self.conn_impl_mock.channel.side_effect = ValueError('already in use')
        with self.assertRaisesRegex(ValueError, 'already in use'):
            self.conn.channel(5)
        self.conn_impl_mock.channel.assert_called_once_with(5, mock.ANY)
        self.assertEqual(len(self.conn._calls), 0)

    def test_dataReceived(self):
        # Verify that the data is transmitted to the callback method.
        self.conn.dataReceived(b'testdata')
        self.conn_impl_mock.data_received.assert_called_once_with(b'testdata')

    @pytest.mark.timeout(5)
    def test_connectionLost(self):
        # Verify that the "ready" Deferred errbacks on connectionLost, and that
        # the underlying implementation callback is called.
        ready_d = self.conn.ready
        assert ready_d is not None
        error = RuntimeError('testreason')
        self.conn.connectionLost(error)
        self.conn_impl_mock.connection_lost.assert_called_with(error)
        self.assertIsNone(self.conn.ready)
        self.assertFailure(ready_d, RuntimeError)
        assert ready_d.called

    def test_connectionLost_twice(self):
        # Verify that calling connectionLost twice will not cause an
        # AlreadyCalled error on the Deferred.
        ready_d = self.conn.ready
        assert ready_d is not None
        error = RuntimeError('testreason')
        self.conn.connectionLost(error)
        self.assertTrue(ready_d.called)
        ready_d.addErrback(lambda f: None)  # silence the error
        self.assertIsNone(self.conn.ready)
        # A second call must not raise AlreadyCalled
        self.conn.connectionLost(error)

    @pytest.mark.timeout(5)
    def test_on_connection_ready(self):
        # Verify that the "ready" Deferred is resolved on _on_connection_ready.
        d = self.conn.ready
        assert d is not None
        self.conn._on_connection_ready(mock.Mock())
        self.assertTrue(d.called)
        d.addCallback(
            functools.partial(self.assertIsInstance,
                              cls=TwistedProtocolConnection))
        assert d.called

    def test_on_connection_ready_twice(self):
        # Verify that calling _on_connection_ready twice will not cause an
        # AlreadyCalled error on the Deferred.
        d = self.conn.ready
        assert d is not None
        self.conn._on_connection_ready(mock.Mock())
        self.assertTrue(d.called)
        # A second call must not raise AlreadyCalled
        self.conn._on_connection_ready(mock.Mock())

    @pytest.mark.timeout(5)
    def test_on_connection_ready_method(self):
        # Verify that the connectionReady method is called when the "ready"
        # Deferred is resolved.
        d = self.conn.ready
        assert d is not None
        self.conn.connectionReady = mock.Mock()
        self.conn._on_connection_ready(mock.Mock())
        self.conn.connectionReady.assert_called_once()
        assert d.called

    @pytest.mark.timeout(5)
    def test_on_connection_failed(self):
        # Verify that the "ready" Deferred errbacks on _on_connection_failed.
        d = self.conn.ready
        assert d is not None
        self.conn._on_connection_failed(mock.Mock())
        self.assertFailure(d, AMQPConnectionError)
        assert d.called

    def test_on_connection_failed_twice(self):
        # Verify that calling _on_connection_failed twice will not cause an
        # AlreadyCalled error on the Deferred.
        d = self.conn.ready
        assert d is not None
        self.conn._on_connection_failed(mock.Mock())
        self.assertTrue(d.called)
        d.addErrback(lambda f: None)  # silence the error
        # A second call must not raise AlreadyCalled
        self.conn._on_connection_failed(mock.Mock())

    @pytest.mark.timeout(5)
    def test_on_connection_closed(self):
        # Verify that the "closed" Deferred is resolved on
        # _on_connection_closed.
        self.conn._on_connection_ready(mock.Mock())
        d = self.conn.closed
        assert d is not None
        reason = RuntimeError('test reason')
        self.conn._on_connection_closed(mock.Mock(), reason)
        self.assertTrue(d.called)
        d.addCallback(self.assertEqual, reason)
        assert d.called

    def test_on_connection_closed_twice(self):
        # Verify that calling _on_connection_closed twice will not cause an
        # AlreadyCalled error on the Deferred.
        self.conn._on_connection_ready(mock.Mock())
        d = self.conn.closed
        assert d is not None
        reason = RuntimeError('test reason')
        self.conn._on_connection_closed(mock.Mock(), reason)
        self.assertTrue(d.called)
        # A second call must not raise AlreadyCalled
        self.conn._on_connection_closed(mock.Mock(), reason)

    @pytest.mark.timeout(5)
    def test_on_connection_closed_Failure(self):
        # Verify that the _on_connection_closed method can be called with
        # a Failure instance without triggering the errback path.
        self.conn._on_connection_ready(mock.Mock())
        error = RuntimeError()
        d = self.conn.closed
        assert d is not None
        self.conn._on_connection_closed(mock.Mock(), Failure(error))
        self.assertTrue(d.called)

        def _check_cb(result):
            self.assertEqual(result, error)

        def _check_eb(_failure):
            self.fail('The errback path should not have been triggered')

        d.addCallbacks(_check_cb, _check_eb)
        assert d.called

    def test_close(self):
        # Verify that the close method is properly wrapped.
        self.conn_impl_mock.is_closed = False
        self.conn.closed = 'TESTING'
        value = self.conn.close()
        self.assertEqual(value, 'TESTING')
        self.conn_impl_mock.close.assert_called_once_with(
            200, 'Normal shutdown')

    def test_close_twice(self):
        # Verify that the close method is only transmitted when open.
        self.conn_impl_mock.is_closed = True
        self.conn.close()
        self.conn_impl_mock.close.assert_not_called()


class _AsyncioReactorSignatureStub:
    """
    A reactor stub using `AsyncioSelectorReactor`'s parameter names.

    `AsyncioSelectorReactor.callLater(seconds, f, *args, **kwargs)` renames the parameters that
    `IReactorTime.callLater(delay, callable, *args, **kw)` declares, so only positional arguments
    work across every reactor.
    """

    def __init__(self):
        self.call_later_args = []

    def callLater(self, seconds, f, *args, **kwargs):
        self.call_later_args.append((seconds, f, args, kwargs))
        return mock.Mock()


class TwistedConnectionAdapterTestCase(TestCase):

    def setUp(self):
        self.conn = _TwistedConnectionAdapter(None, None, None, None, None)

    def tearDown(self):
        self._close_adapter(self.conn)

    @staticmethod
    def _close_adapter(conn):
        if conn._transport is None:
            conn._transport = mock.Mock()
        conn.close()

    def test_adapter_disconnect_stream(self):
        # Verify that the underlying transport is aborted.
        transport = mock.Mock()
        self.conn.connection_made(transport)
        self.conn._adapter_disconnect_stream()
        transport.loseConnection.assert_called_once()

    def test_adapter_emit_data(self):
        # Verify that the data is transmitted to the underlying transport.
        transport = mock.Mock()
        self.conn.connection_made(transport)
        self.conn._adapter_emit_data(b'testdata')
        transport.write.assert_called_with(b'testdata')

    def test_timeout(self):
        # Verify that timeouts are registered and cancelled properly.
        callback = mock.Mock()
        timer_id = self.conn._adapter_call_later(5, callback)
        self.assertIn(timer_id._handle, reactor.getDelayedCalls())
        self.conn._adapter_remove_timeout(timer_id)
        self.assertNotIn(timer_id._handle, reactor.getDelayedCalls())
        callback.assert_not_called()

    def test_timeout_passes_positional_args(self):
        # Verify that `callLater` is called positionally. The default reactor
        # names its parameters `delay` and `callable`, so a keyword call passes
        # here while crashing on `AsyncioSelectorReactor`, which names them
        # `seconds` and `f`.
        callback = mock.Mock()
        stub = _AsyncioReactorSignatureStub()
        conn = _TwistedConnectionAdapter(None, None, None, None, stub)
        self.addCleanup(self._close_adapter, conn)
        conn._adapter_call_later(5, callback)
        self.assertEqual(stub.call_later_args, [(5, callback, (), {})])

    @pytest.mark.timeout(5)
    def test_call_threadsafe(self):
        # Verify that the method is actually called using the reactor's
        # callFromThread method.
        callback = mock.Mock()
        with mock.patch.object(reactor, 'callFromThread') as call_from_thread:
            self.conn._adapter_add_callback_threadsafe(callback)
            call_from_thread.assert_called_once_with(callback)

    def test_connection_made(self):
        # Verify the connection callback
        transport = mock.Mock()
        self.conn.connection_made(transport)
        self.assertEqual(self.conn._transport, transport)
        self.assertEqual(self.conn.connection_state,
                         self.conn.CONNECTION_PROTOCOL)

    def test_connection_lost(self):
        # Verify that the correct callback is called and that the
        # attributes are reinitialized.
        self.conn._on_stream_terminated = mock.Mock()
        error = Failure(RuntimeError('testreason'))
        self.conn.connection_lost(error)
        (reason,), _ = self.conn._on_stream_terminated.call_args
        self.assertIsInstance(reason, exceptions.StreamLostError)
        self.assertIs(reason.__cause__, error.value)
        self.assertIsNone(self.conn._transport)

    def test_connection_lost_connectiondone(self):
        # When the ConnectionDone is transmitted, consider it an expected
        # disconnection.
        self.conn._on_stream_terminated = mock.Mock()
        error = Failure(twisted_error.ConnectionDone())
        self.conn.connection_lost(error)
        self.assertIsInstance(self.conn._error, exceptions.StreamLostError)
        self.assertIn('EOF', str(self.conn._error))
        self.conn._on_stream_terminated.assert_called_with(None)
        self.assertIsNone(self.conn._transport)

    def test_connection_lost_keeps_the_reason_of_a_disconnect_pika_started(
            self):
        self.conn._on_stream_terminated = mock.Mock()
        self.conn.connection_made(mock.Mock())
        reason = ConnectionClosedByBroker(320, 'forced')
        self.conn._terminate_stream(reason)
        self.conn.connection_lost(Failure(twisted_error.ConnectionDone()))
        self.assertIs(self.conn._error, reason)
        self.conn._on_stream_terminated.assert_called_with(None)

    def test_connection_lost_keeps_the_reason_when_the_teardown_is_not_clean(
            self):
        self.conn._on_stream_terminated = mock.Mock()
        self.conn.connection_made(mock.Mock())
        reason = ConnectionClosedByBroker(403, 'ACCESS_REFUSED')
        self.conn._terminate_stream(reason)
        self.conn.connection_lost(Failure(twisted_error.ConnectionLost()))
        self.assertIs(self.conn._error, reason)
        self.conn._on_stream_terminated.assert_called_with(None)

    def test_connection_lost_reports_a_peer_eof_during_a_graceful_close(self):
        # close() records ConnectionClosedByClient before CloseOk arrives, without disconnecting.
        self.conn._on_stream_terminated = mock.Mock()
        self.conn.connection_made(mock.Mock())
        self.conn._error = ConnectionClosedByClient(200, 'bye')
        self.conn.connection_lost(Failure(twisted_error.ConnectionDone()))
        self.assertIsInstance(self.conn._error, exceptions.StreamLostError)

    def test_a_lost_stream_during_the_handshake_is_reported_like_other_adapters(
            self):
        on_open_error = mock.Mock()
        for lost, state, expected in (
            (twisted_error.ConnectionDone(), self.conn.CONNECTION_START,
             exceptions.ProbableAuthenticationError),
            (twisted_error.ConnectionLost(), self.conn.CONNECTION_PROTOCOL,
             exceptions.IncompatibleProtocolError),
            (exceptions.InvalidFrameError('bad'), self.conn.CONNECTION_TUNE,
             exceptions.StreamLostError),
        ):
            with self.subTest(lost=type(lost).__name__):
                conn = _TwistedConnectionAdapter(
                    pika.ConnectionParameters(),
                    on_open_callback=mock.Mock(),
                    on_open_error_callback=on_open_error,
                    on_close_callback=mock.Mock(),
                    custom_reactor=mock.Mock())
                conn.connection_made(mock.Mock())
                conn.connection_state = state
                conn.connection_lost(Failure(lost))
                error = on_open_error.call_args[0][1]
                self.assertIsInstance(error, expected)

    def test_data_received(self):
        # Verify that the received data is forwarded to the Connection.
        data = b'test data'
        self.conn._on_data_available = mock.Mock()
        self.conn.data_received(data)
        self.conn._on_data_available.assert_called_once_with(data)


class TimerHandleTestCase(TestCase):

    def setUp(self):
        self.handle = mock.Mock()
        self.timer = _TimerHandle(self.handle)

    def test_cancel(self):
        # Verify that the cancel call is properly transmitted.
        self.timer.cancel()
        self.handle.cancel.assert_called_once()
        self.assertIsNone(self.timer._handle)

    def test_cancel_twice(self):
        # Verify that cancel() can be called twice.
        self.timer.cancel()
        self.timer.cancel()  # This must not traceback

    def test_cancel_already_called(self):
        # Verify that the timer gracefully handles AlreadyCalled errors.
        self.handle.cancel.side_effect = twisted_error.AlreadyCalled()
        self.timer.cancel()
        self.handle.cancel.assert_called_once()

    def test_cancel_already_cancelled(self):
        # Verify that the timer gracefully handles AlreadyCancelled errors.
        self.handle.cancel.side_effect = twisted_error.AlreadyCancelled()
        self.timer.cancel()
        self.handle.cancel.assert_called_once()
