"""Tests for pika.adapters.thread_safe_connection."""

import asyncio
import contextlib
import socket
import threading
import time
import traceback
import types
import unittest
import weakref
from unittest.mock import ANY, MagicMock, patch

from pika import ConnectionParameters, exceptions, frame, spec
from pika.adapters.select_connection import SelectConnection, _PollerBase
from pika.adapters.thread_safe_connection import (
    _CLOSE_HANDSHAKE_FLOOR,
    DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
    Channel,
    Connection,
    _BoundedWorkPool,
    _GateState,
    _pool_owner_gate,
    _PublishGate,
    _reraisable,
    _submit_or_terminate,
    _validate_shutdown_drain_timeout,
    _with_close_traceback,
)
from pika.callback import CallbackManager
from pika.channel import Channel as _AsyncChannel
from pika.connection import Connection as _AsyncConnection
from pika.exceptions import (
    AMQPConnectionError,
    ConnectionClosedByClient,
    ConnectionWrongStateError,
    WorkQueueFullError,
)
from tests.misc.test_utils import retry_assertion

#: Stand-in owner for pools built without a `Connection`.  Module level so the
#: pool's weak reference stays live for the test's duration.
STANDALONE = type('StandaloneOwner', (), {})()


def _wire_cancel(wrapper,
                 raw_ch,
                 consumers,
                 cancelled=None,
                 answer=True,
                 sends=True):
    """
    Make a mocked raw channel behave like a real one for a cancel sweep.

    The real `basic_cancel` records the tag in `_cancelled` before sending, and the tag leaves
    `_consumers` only when `Basic.CancelOk` arrives (`_on_cancelok` -> `_cleanup_consumer_ref`). The
    sweep reads `_consumers` to know when it is done, so a mock that does not model that waits out
    its whole budget.

    :param answer: confirm each cancel at once; pass False and call ``raw_ch.complete(tag)``.
    :param sends: pass False for a `basic_cancel` that returns without sending.
    """
    wrapper._schedule_unchecked.side_effect = lambda cb: cb()
    wrapper._ioloop_thread.is_alive.return_value = True
    wrapper._closed_reason = None
    raw_ch.is_closed = False
    raw_ch._consumers = dict(consumers)
    raw_ch._cancelled = set(cancelled or ())
    raw_ch.cancels_asked = []

    def complete(tag):
        raw_ch._consumers.pop(tag, None)
        raw_ch._cancelled.discard(tag)

    raw_ch.complete = complete

    def cancel(**kw):
        tag = kw['consumer_tag']
        raw_ch.cancels_asked.append(tag)
        if not sends:
            return
        raw_ch._cancelled.add(tag)
        if answer:
            complete(tag)

    raw_ch.basic_cancel.side_effect = cancel
    return raw_ch


def _cancel_ok(consumer_tag):
    """A Basic.CancelOk frame for *consumer_tag*, as the broker would send."""
    return frame.Method(1, spec.Basic.CancelOk(consumer_tag=consumer_tag))


def _marshal(channel_number, method, content):
    """`Connection._marshal_message` with the default body frame size."""
    stand_in = type('StandIn', (), {'_body_max_length': 131072 - 8})()
    return _AsyncConnection._marshal_message(stand_in, channel_number, method,
                                             content)


def _marshal_publish(*args):
    """The raw `Channel._marshal_publish` on channel 1 of a stand-in connection."""
    connection = type('StandIn', (), {})()
    connection._marshal_message = _marshal
    channel = type('StandIn', (), {
        'channel_number': 1,
        'connection': connection
    })()
    return _AsyncChannel._marshal_publish(channel, *args)


class SubmitOrTerminateTests(unittest.TestCase):
    """Tests for the _submit_or_terminate submit-wrapper helper."""

    def test_submits_work_to_pool(self):
        """A normal submit must forward fn and args to the pool untouched."""
        pool = MagicMock()
        connection = MagicMock()
        connection._error = None
        fn = object()
        _submit_or_terminate(pool, connection, 'dropped', fn, 'a', 'b')
        pool.submit.assert_called_once_with(fn, 'a', 'b')
        connection._terminate_stream.assert_not_called()

    def test_overflow_terminates_connection_with_the_error(self):
        """A WorkQueueFullError must tear the connection down with that error."""
        exc = WorkQueueFullError('full')
        pool = MagicMock()
        pool.submit.side_effect = exc
        connection = MagicMock()
        connection._error = None
        _submit_or_terminate(pool, connection, 'dropped', lambda: None)
        connection._terminate_stream.assert_called_once_with(exc)

    def test_runtime_error_drops_work_without_terminating(self):
        """A RuntimeError (pool shut down) must drop the work, not terminate."""
        pool = MagicMock()
        pool.submit.side_effect = RuntimeError('pool shut down')
        connection = MagicMock()
        connection._error = None
        with patch('pika.adapters.thread_safe_connection.LOGGER') as logger:
            _submit_or_terminate(pool, connection, 'dropped msg', lambda: None)
        connection._terminate_stream.assert_not_called()
        logger.debug.assert_called_once_with('dropped msg')

    def test_skips_submit_when_teardown_already_underway(self):
        """When connection._error is set, the work must be dropped without a pool submit or a repeat
        teardown.
        """
        pool = MagicMock()
        connection = MagicMock()
        connection._error = WorkQueueFullError('already tearing down')
        with patch('pika.adapters.thread_safe_connection.LOGGER') as logger:
            _submit_or_terminate(pool, connection, 'dropped msg', lambda: None)
        pool.submit.assert_not_called()
        connection._terminate_stream.assert_not_called()
        logger.debug.assert_called_once_with('dropped msg')


def _tb_depth(exc):
    """
    Count the frames in *exc*'s traceback.

    :param exc: The exception to measure.
    :returns: Number of traceback frames.
    """
    depth, tb = 0, exc.__traceback__
    while tb is not None:
        depth += 1
        tb = tb.tb_next
    return depth


def _raised(exc):
    """
    Give *exc* a traceback by raising and catching it.

    :param exc: The exception to raise.
    :returns: *exc*, now carrying a traceback.
    """
    try:
        raise exc
    except BaseException as caught:
        return caught


@contextlib.contextmanager
def _expect_raised(test, exc_type):
    """
    Assert the block raises *exc_type*, leaving the exception's traceback intact.

    :meth:`unittest.TestCase.assertRaises` calls ``with_traceback(None)`` on what it catches, which
    erases what the traceback-growth tests measure and makes them pass vacuously.

    :param test: The test case, used to fail when nothing is raised.
    :param exc_type: The exception type expected.
    :yields: A list that receives the caught exception.
    """
    caught = []
    try:
        yield caught
    except exc_type as exc:
        caught.append(exc)
    if not caught:
        test.fail(f'{exc_type.__name__} not raised')


class CloseTracebackHelperTests(unittest.TestCase):
    """Tests for the helpers that keep the shared close reason's traceback bounded."""

    def test_with_close_traceback_bounds_repeated_raises(self):
        """
        Re-raising through the helper must land at the same depth every time.

        A raise still appends its own frames, so the depth after one raise exceeds the snapshot;
        what matters is that the next raise starts from the snapshot again instead of from the grown
        traceback, which is what makes the depth stable rather than unbounded.
        """
        reason = _raised(Exception('closed'))
        close_tb = reason.__traceback__

        with _expect_raised(self, Exception):
            raise _with_close_traceback(reason, close_tb)
        after_first = _tb_depth(reason)

        for _ in range(50):
            with _expect_raised(self, Exception):
                raise _with_close_traceback(reason, close_tb)

        self.assertEqual(_tb_depth(reason), after_first)

    def test_with_close_traceback_preserves_the_recorded_frames(self):
        """The snapshot must keep the frames that show where the connection died."""

        def ioloop_crash_site():
            raise RuntimeError('ioloop died')

        try:
            ioloop_crash_site()
        except RuntimeError as exc:
            reason = exc
        close_tb = reason.__traceback__

        with _expect_raised(self, RuntimeError):
            raise _with_close_traceback(reason, close_tb)

        frames = [f.name for f in traceback.extract_tb(reason.__traceback__)]
        self.assertIn('ioloop_crash_site', frames)

    def test_reraisable_resets_only_the_shared_close_reason(self):
        """The close reason gets its snapshot back; a per-call exception is returned untouched."""
        reason = _raised(Exception('closed'))
        close_tb = reason.__traceback__

        self.assertIs(_reraisable(reason, reason, close_tb), reason)
        self.assertIs(reason.__traceback__, close_tb)

        own = _raised(ValueError('this call only'))
        own_tb = own.__traceback__
        self.assertIs(_reraisable(own, reason, close_tb), own)
        self.assertIs(own.__traceback__, own_tb)

    def test_reraisable_leaves_a_traceback_free_error_alone(self):
        """A per-call exception that never propagated must not gain the close-time frames."""
        reason = _raised(Exception('closed'))
        own = ValueError('never raised')

        self.assertIsNone(
            _reraisable(own, reason, reason.__traceback__).__traceback__)


def _admit(gate, nbytes=10, wait=True, owner=None):
    """Admit a publish; return whether it was admitted."""
    return gate.admit(nbytes, wait, owner)


def _admit_in_thread(gate, nbytes=10, owner=None):
    """Call `_admit` on a new thread; return the thread and a list that gets its result."""
    result = []
    thread = threading.Thread(
        target=lambda: result.append(_admit(gate, nbytes, owner=owner)),
        daemon=True)
    thread.start()
    return thread, result


def _wait_for_waiters(gate, count=1, timeout=5.0):
    """Wait until *count* callers are blocked in *gate*, failing after *timeout*."""
    deadline = time.monotonic() + timeout
    while sum(gate._waiters.values()) < count:
        if time.monotonic() > deadline:
            raise AssertionError(f'{count} waiter(s) never blocked')
        time.sleep(0.001)


class PublishGateTests(unittest.TestCase):
    """`_PublishGate` bounds the publishes accepted but not yet sent (#1859)."""

    def assert_admitted(self, thread, result, expected=True):
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive(), 'admit() never returned')
        self.assertEqual(result, [expected])

    def test_admits_below_the_limit_without_waiting(self):
        gate = _PublishGate(100)
        self.assertTrue(_admit(gate, 99))
        self.assertEqual(gate.pending(), (1, 99))

    def test_a_body_larger_than_the_limit_is_admitted_when_nothing_is_pending(
            self):
        gate = _PublishGate(100)
        self.assertTrue(_admit(gate, 1000))

    def test_waits_at_the_limit_until_a_publish_is_handed_over(self):
        gate = _PublishGate(100)
        gate._RECHECK_INTERVAL = 60  # only a wakeup can release the waiter in time
        _admit(gate, 100)
        thread, result = _admit_in_thread(gate)
        _wait_for_waiters(gate)
        self.assertEqual(result, [])
        gate.handed(100)
        self.assert_admitted(thread, result)
        self.assertEqual(gate.pending(), (1, 10))

    def test_a_waiter_is_woken_only_once_half_the_limit_has_drained(self):
        gate = _PublishGate(100)
        gate._RECHECK_INTERVAL = 60  # only a wakeup can release the waiter in time
        _admit(gate, 40)
        _admit(gate, 60)
        thread, result = _admit_in_thread(gate)
        _wait_for_waiters(gate)
        with patch.object(gate, '_wake', wraps=gate._wake) as wake:
            gate.handed(40)  # 60 left: above half the limit
            wake.assert_not_called()
            gate.handed(60)  # 0 left
            wake.assert_called_once_with()
        self.assert_admitted(thread, result)

    def test_waits_while_writing_is_paused_until_resumed(self):
        gate = _PublishGate(100)
        gate._RECHECK_INTERVAL = 60  # only a wakeup can release the waiter in time
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate)
        _wait_for_waiters(gate)
        gate.set_writing_paused(False)
        self.assert_admitted(thread, result)

    def test_does_not_wait_when_told_not_to(self):
        gate = _PublishGate(100)
        gate.set_writing_paused(True)
        _admit(gate, 100, wait=False)
        self.assertTrue(_admit(gate, 10, wait=False))
        self.assertEqual(gate.pending(), (2, 110))

    def test_a_waiter_leaves_no_entry_behind(self):
        gate = _PublishGate(100)
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate)
        _wait_for_waiters(gate)
        gate.set_writing_paused(False)
        self.assert_admitted(thread, result)
        self.assertEqual(dict(gate._waiters), {})

    def test_releases_a_pool_worker_while_the_ioloop_is_blocked(self):
        gate = _PublishGate(100)
        gate._RECHECK_INTERVAL = 60  # only a wakeup can release the waiter in time
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate, owner=gate)
        _wait_for_waiters(gate)
        with gate.ioloop_blocked():
            self.assert_admitted(thread, result)

    def test_releases_a_worker_while_its_own_ioloop_is_blocked(self):
        # A consumer on one connection publishing on another (#1872).
        gate, own = _PublishGate(100), _PublishGate(100)
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate, owner=own)
        _wait_for_waiters(gate)
        with own.ioloop_blocked():
            self.assert_admitted(thread, result)

    def test_never_holds_another_connections_ioloop_thread(self):
        gate = _PublishGate(100)
        gate.set_writing_paused(True)
        self.assertTrue(gate.admit(10, True, None, held=False))
        # Counted as a publisher, not on the IOLoop-only counters.
        self.assertEqual((gate._admitted_bytes, gate._ioloop_bytes), (10, 0))
        gate.start_closing()
        self.assertTrue(gate.admit(10, True, None, held=False))
        gate.reject_waiters()
        self.assertTrue(gate.admit(10, True, None, held=False))
        gate.close()
        self.assertFalse(gate.admit(10, True, None, held=False))

    def test_holds_a_worker_while_only_another_ioloop_is_blocked(self):
        gate, own = _PublishGate(100), _PublishGate(100)
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate, owner=own)
        _wait_for_waiters(gate)
        with gate.ioloop_blocked():
            thread.join(timeout=0.3)
            self.assertTrue(thread.is_alive())
        gate.set_writing_paused(False)
        self.assert_admitted(thread, result)

    def test_keeps_holding_other_threads_while_the_ioloop_is_blocked(self):
        gate = _PublishGate(100)
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate)
        _wait_for_waiters(gate)
        with gate.ioloop_blocked():
            thread.join(timeout=0.1)
            self.assertTrue(thread.is_alive())
        gate.set_writing_paused(False)
        self.assert_admitted(thread, result)

    def test_a_worker_waits_again_once_the_ioloop_is_unblocked(self):
        gate = _PublishGate(100)
        gate.set_writing_paused(True)
        with gate.ioloop_blocked():
            pass
        thread, result = _admit_in_thread(gate, owner=gate)
        _wait_for_waiters(gate)
        gate.set_writing_paused(False)
        self.assert_admitted(thread, result)

    def test_closing_refuses_new_publishes_and_admits_those_waiting(self):
        gate = _PublishGate(100)
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate)
        _wait_for_waiters(gate)
        gate.start_closing()
        self.assertFalse(_admit(gate))
        gate.set_writing_paused(False)
        self.assert_admitted(thread, result)

    def test_wait_for_waiters_returns_once_they_are_admitted(self):
        gate = _PublishGate(100)
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate)
        _wait_for_waiters(gate)
        gate.start_closing()
        resumer = threading.Timer(0.05, lambda: gate.set_writing_paused(False))
        resumer.start()
        self.addCleanup(resumer.cancel)
        gate.wait_for_waiters(time.monotonic() + 5)
        self.assert_admitted(thread, result)

    def test_waiters_still_blocked_at_the_deadline_are_refused(self):
        gate = _PublishGate(100)
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate)
        _wait_for_waiters(gate)
        gate.start_closing()
        gate.wait_for_waiters(time.monotonic() + 0.05)
        self.assert_admitted(thread, result, expected=False)
        self.assertEqual(gate.pending(), (0, 0))

    def test_reject_waiters_refuses_them_at_once(self):
        gate = _PublishGate(100)
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate)
        _wait_for_waiters(gate)
        gate.start_closing()
        gate.reject_waiters()
        self.assert_admitted(thread, result, expected=False)

    def test_ioloop_side_calls_never_block_on_the_publishers_locks(self):
        """A publisher lock left held by an interrupted thread must not stall the IOLoop (#1862)."""
        gate = _PublishGate(100)
        _admit(gate, 10)
        done = threading.Event()

        def ioloop_side():
            gate.handed(10)
            gate.set_writing_paused(True)
            gate.set_writing_paused(False)
            with gate.ioloop_blocked():
                pass
            gate.close()
            done.set()

        with gate._admit_lock, gate._cond:
            gate._waiters[0] += 1  # so the calls try to wake someone
            thread = threading.Thread(target=ioloop_side, daemon=True)
            thread.start()
            self.assertTrue(done.wait(timeout=5),
                            'an IOLoop-side call blocked on a publisher lock')
        thread.join(timeout=5)

    def test_a_waiter_proceeds_when_its_wakeup_could_not_be_delivered(self):
        gate = _PublishGate(100)
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate)
        _wait_for_waiters(gate)
        with gate._cond:
            gate.set_writing_paused(False)  # cannot notify: the lock is held
        self.assert_admitted(thread, result)

    def test_a_publish_counted_in_after_the_close_is_taken_back(self):
        """Otherwise the close's exit-path report would have missed it."""
        gate = _PublishGate(100)
        gate._state = _GateState.CLOSED  # as if the close ran between the check and the count
        self.assertFalse(gate._count_in(10))
        self.assertEqual(gate.pending(), (0, 0))

    def test_the_state_only_moves_forward(self):
        gate = _PublishGate(100)
        gate.close()
        gate.reject_waiters()
        gate.start_closing()
        self.assertFalse(_admit(gate, wait=False))

    def test_close_refuses_waiters_and_new_publishes(self):
        gate = _PublishGate(100)
        gate.set_writing_paused(True)
        thread, result = _admit_in_thread(gate)
        _wait_for_waiters(gate)
        gate.close()
        self.assert_admitted(thread, result, expected=False)
        self.assertFalse(_admit(gate, wait=False))


class BoundedWorkPoolTests(unittest.TestCase):
    """Tests for the bounded work queue backing the dispatch pools."""

    def _make_blocked_pool(self,
                           maxsize,
                           put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                           owner=STANDALONE):
        """Return (pool, release) where the pool's worker is stuck in its first work item until
        *release* is set.
        """
        pool = _BoundedWorkPool(maxsize=maxsize,
                                put_timeout=put_timeout,
                                thread_name='test-pool',
                                owner=owner)
        release = threading.Event()
        started = threading.Event()

        def block():
            started.set()
            release.wait(timeout=5)

        pool.submit(block)
        self.assertTrue(started.wait(timeout=5))
        return pool, release

    def test_submit_with_timeout_raises_when_queue_stays_full(self):
        """A submit() with put_timeout set must raise WorkQueueFullError when the queue stays
        full.
        """
        pool, release = self._make_blocked_pool(maxsize=1, put_timeout=0.05)
        try:
            pool.submit(lambda: None)  # fills the queue
            with self.assertRaises(WorkQueueFullError):
                pool.submit(lambda: None)
        finally:
            release.set()
            pool.shutdown(wait=True)

    def test_submit_blocks_until_queue_has_space(self):
        """A submit() on a full queue must block and proceed once the worker drains an item."""
        pool, release = self._make_blocked_pool(maxsize=1)
        pool.submit(lambda: None)  # fills the queue
        submitted = threading.Event()

        def blocked_submit():
            pool.submit(lambda: None)
            submitted.set()

        producer = threading.Thread(target=blocked_submit, daemon=True)
        producer.start()
        # The producer must be stuck in put() while the queue is full...
        self.assertFalse(submitted.wait(timeout=0.1))
        # ...and proceed once the worker drains an item.
        release.set()
        self.assertTrue(submitted.wait(timeout=5))
        producer.join(timeout=5)
        pool.shutdown(wait=True)

    def test_a_blocked_submit_marks_the_ioloop_blocked_for_the_publish_gate(
            self):
        """
        While submit() waits for room, a publisher on a pool worker must not wait for the IOLoop.

        That worker is what makes the room, so holding it would deadlock the two (#1859).
        """
        owner = type('GatedOwner', (), {})()
        owner._publish_gate = _PublishGate(100)
        pool, release = self._make_blocked_pool(maxsize=1, owner=owner)
        pool.submit(lambda: None)  # fills the queue
        self.assertEqual(
            owner._publish_gate._ioloop_blocked, 0,
            'a submit that did not wait marked the IOLoop blocked')
        producer = threading.Thread(target=pool.submit,
                                    args=(lambda: None,),
                                    daemon=True)
        producer.start()
        deadline = time.monotonic() + 5
        while owner._publish_gate._ioloop_blocked != 1:
            self.assertLess(time.monotonic(), deadline,
                            'the blocked submit never marked the IOLoop')
            time.sleep(0.001)
        release.set()
        producer.join(timeout=5)
        self.assertFalse(producer.is_alive())
        self.assertEqual(owner._publish_gate._ioloop_blocked, 0)
        pool.shutdown(wait=True)

    def test_shutdown_drains_pending_work(self):
        """Pool shutdown must let already-enqueued work finish before returning."""
        pool, release = self._make_blocked_pool(maxsize=10)
        done = []
        for i in range(5):
            pool.submit(done.append, i)
        release.set()
        pool.shutdown(wait=True)
        self.assertEqual(done, list(range(5)))

    def test_drain_runs_queued_work_and_leaves_the_pool_open(self):
        """Drain must run what is queued and still accept work afterwards."""
        pool, release = self._make_blocked_pool(maxsize=10)
        done = []
        for i in range(5):
            pool.submit(done.append, i)
        release.set()
        self.assertTrue(pool.drain(timeout=5))
        self.assertEqual(done, list(range(5)))
        # Still open is the point: an item rejected at submit is an item lost,
        # so a close drains before shutting down rather than instead of it.
        pool.submit(done.append, 5)
        self.assertTrue(pool.drain(timeout=5))
        self.assertEqual(done, list(range(6)))
        pool.shutdown(wait=True, timeout=5)

    def test_drain_returns_false_when_the_worker_outlasts_the_timeout(self):
        """A wedged callback must bound the drain rather than hang the caller."""
        pool, release = self._make_blocked_pool(maxsize=10)
        ran = []
        pool.submit(ran.append, 'queued')
        try:
            started = time.monotonic()
            self.assertFalse(pool.drain(timeout=0.2))
            self.assertLess(time.monotonic() - started, 2)
            self.assertEqual(
                ran, [], 'the worker was not wedged, so the timeout path '
                'was not exercised')
        finally:
            release.set()
            pool.shutdown(wait=True, timeout=5)

    def test_drain_does_not_deadlock_on_its_own_worker(self):
        """A callback draining its own pool must not wait for a marker it blocks."""
        pool = _BoundedWorkPool(maxsize=10,
                                put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                                thread_name='test-pool',
                                owner=STANDALONE)
        result = []
        elapsed = []
        finished = threading.Event()

        def from_worker():
            # The timeout is far longer than the assertion below allows, so
            # returning by waiting it out cannot pass for returning at once.
            started = time.monotonic()
            result.append(pool.drain(timeout=30))
            elapsed.append(time.monotonic() - started)
            finished.set()

        pool.submit(from_worker)
        self.assertTrue(finished.wait(timeout=10),
                        'drain() deadlocked on its own worker thread')
        self.assertEqual(result, [False])
        self.assertLess(
            elapsed[0], 1,
            f'drain() waited {elapsed[0]:.1f}s on its own worker instead of '
            f'refusing at once')
        pool.shutdown(wait=True, timeout=5)

    def test_drain_gives_up_on_a_dead_worker_with_a_full_queue(self):
        """
        The enqueue must check liveness too, not only the wait after it.

        A worker that dies frees no slot and runs no marker, so a `put` that only honours the budget
        never returns under `close(timeout=None)`.
        """
        pool = _BoundedWorkPool(maxsize=1,
                                put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                                thread_name='test-pool',
                                owner=STANDALONE)

        raised = []
        with patch('threading.excepthook',
                   lambda args: raised.append(args.exc_type),
                   create=True):
            # The worker starts on first submit. Then a malformed queue item, since
            # #1751 made a work item's own exception non-fatal: the unpack above the
            # guard is what still ends a worker.
            pool.submit(lambda: None)
            pool._queue.put(object())
            for _ in range(100):
                if pool._thread is not None and not pool._thread.is_alive():
                    break
                time.sleep(0.05)
            self.assertIsNotNone(pool._thread)
            pool._thread.join(timeout=5)
        self.assertFalse(pool._thread.is_alive())
        if hasattr(threading, 'excepthook'):  # 3.8+
            self.assertEqual(raised, [TypeError])
        pool._queue.put(('filler', ()))  # no slot will ever free
        self.assertTrue(pool._queue.full())

        answer: list = []
        drainer = threading.Thread(
            target=lambda: answer.append(pool.drain(timeout=None)), daemon=True)
        started = time.monotonic()
        drainer.start()
        drainer.join(timeout=5)
        elapsed = time.monotonic() - started

        self.assertFalse(
            drainer.is_alive(),
            f'the enqueue was still waiting for a slot after {elapsed:.1f}s on '
            f'a dead worker, so close(timeout=None) would never return')
        self.assertEqual(answer, [False])

    def test_drain_gives_up_when_the_worker_dies(self):
        """
        A drain must stop when the worker can no longer run its marker.

        A worker that exits leaves a queue nothing will drain. Waiting out the budget for it makes
        `close(timeout=None)` hang, which is the one outcome ruled out. `shutdown` has always
        checked liveness; this must too.
        """
        pool = _BoundedWorkPool(maxsize=10,
                                put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                                thread_name='test-pool',
                                owner=STANDALONE)

        raised = []
        with patch('threading.excepthook',
                   lambda args: raised.append(args.exc_type),
                   create=True):
            # The worker starts on first submit. Then a malformed queue item, since
            # #1751 made a work item's own exception non-fatal: the unpack above the
            # guard is what still ends a worker.
            pool.submit(lambda: None)
            pool._queue.put(object())
            for _ in range(100):
                if pool._thread is not None and not pool._thread.is_alive():
                    break
                time.sleep(0.05)
            self.assertIsNotNone(pool._thread)
            pool._thread.join(timeout=5)
        self.assertFalse(
            pool._thread.is_alive(),
            'the worker survived, so this test did not exercise '
            'the dead-worker path')
        if hasattr(threading, 'excepthook'):  # 3.8+
            self.assertEqual(raised, [TypeError])

        # Run it on its own thread and join with a bound: calling it inline
        # would make a regression hang this test rather than fail it, and a
        # hung suite is harder to read than a red one.
        answer: list = []
        drainer = threading.Thread(
            target=lambda: answer.append(pool.drain(timeout=None)), daemon=True)
        started = time.monotonic()
        drainer.start()
        drainer.join(timeout=5)
        elapsed = time.monotonic() - started

        self.assertFalse(
            drainer.is_alive(),
            f'drain was still waiting on a dead worker after {elapsed:.1f}s, '
            f'so close(timeout=None) would never return')
        self.assertEqual(answer, [False])

    def test_drain_is_bounded_by_its_own_timeout_when_queue_is_full(self):
        """Drain must not wait put_timeout for queue space; the close budget rules."""
        pool, release = self._make_blocked_pool(maxsize=1, put_timeout=30.0)
        pool.submit(lambda: None)  # fills the only slot
        try:
            started = time.monotonic()
            self.assertFalse(pool.drain(timeout=0.2))
            elapsed = time.monotonic() - started
            self.assertLess(
                elapsed, 5, f'drain waited {elapsed:.1f}s, so it used '
                f'put_timeout instead of its own budget')
        finally:
            release.set()
            pool.shutdown(wait=True, timeout=5)

    def test_shutdown_does_not_block_when_queue_full(self):
        """
        Shutdown() must not block when the queue is full and the worker is wedged.

        The worker holds its first item while a second fills the single queue slot, so no slot is
        free.  The shutdown flag is set unconditionally and the wakeup sentinel is enqueued with
        put_nowait, so a full queue drops the ping instead of blocking; shutdown must return
        promptly.
        """
        pool, release = self._make_blocked_pool(maxsize=1)
        pool.submit(lambda: None)  # fills the one queue slot

        returned = threading.Event()

        def do_shutdown():
            pool.shutdown(wait=False)
            returned.set()

        shutter = threading.Thread(target=do_shutdown, daemon=True)
        shutter.start()
        self.assertTrue(returned.wait(timeout=5),
                        'shutdown(wait=False) blocked on a full queue')
        shutter.join(timeout=5)

        # Releasing the worker lets it drain and exit cleanly.
        release.set()
        pool.shutdown(wait=True)

    def test_worker_idles_then_processes_later_work(self):
        """An idle worker blocked in get() must still process work submitted after it goes idle."""
        pool = _BoundedWorkPool(maxsize=10,
                                put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                                thread_name='test-pool',
                                owner=STANDALONE)

        # Signal when the worker re-enters get() with an empty queue after the
        # first item has run: that is the worker going idle, detected without
        # a fixed sleep and without reaching into queue/condition internals.
        idle = threading.Event()
        first = threading.Event()
        real_get = pool._queue.get

        def signaling_get(*args, **kwargs):
            if first.is_set() and pool._queue.empty():
                idle.set()
            return real_get(*args, **kwargs)

        with patch.object(pool._queue, 'get', side_effect=signaling_get):
            pool.submit(first.set)
            self.assertTrue(first.wait(timeout=5))
            # The worker drains the first item, then blocks in get() on the
            # empty queue; wait for that idle state deterministically.
            self.assertTrue(idle.wait(timeout=5),
                            'worker never went idle in get()')

            # Handing it more work now proves the blocking get() wakes and
            # processes work submitted after the worker went idle.
            second = threading.Event()
            pool.submit(second.set)
            self.assertTrue(second.wait(timeout=5))
        pool.shutdown(wait=True)

    def test_shutdown_timeout_returns_false_when_worker_wedged(self):
        """Shutdown(timeout) must return False and not hang when the worker will not exit."""
        pool, release = self._make_blocked_pool(maxsize=1)
        try:
            # The worker is stuck in its first item, so it cannot observe the
            # shutdown flag until released.  A short timeout must expire.
            self.assertFalse(pool.shutdown(wait=True, timeout=0.1))
            self.assertTrue(pool._thread.is_alive())
        finally:
            release.set()
            self.assertTrue(pool.shutdown(wait=True, timeout=5))

    def test_shutdown_timeout_returns_true_when_worker_exits(self):
        """Shutdown(timeout) must return True once the worker drains and exits."""
        pool, release = self._make_blocked_pool(maxsize=1)
        release.set()
        self.assertTrue(pool.shutdown(wait=True, timeout=5))
        self.assertFalse(pool._thread.is_alive())

    def test_submit_after_shutdown_raises_runtime_error(self):
        """A submit() on a shut-down pool must raise RuntimeError."""
        pool = _BoundedWorkPool(maxsize=1,
                                put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                                thread_name='test-pool',
                                owner=STANDALONE)
        pool.shutdown(wait=True)
        with self.assertRaises(RuntimeError):
            pool.submit(lambda: None)

    def test_submit_raises_when_shutdown_races_the_put(self):
        """
        A shutdown landing between the flag check and the put must reject the submit.

        Otherwise the item lands in a queue whose worker has already drained empty and exited,
        stranding the work with no exception to the caller. The put is made to flip the shutdown
        flag as a side effect, standing in for a concurrent shutdown() that ran in that exact
        window.
        """
        pool = _BoundedWorkPool(maxsize=10,
                                put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                                thread_name='test-pool',
                                owner=STANDALONE)
        real_put = pool._queue.put

        def put_then_shutdown(*args, **kwargs):
            result = real_put(*args, **kwargs)
            pool._shutdown = True
            return result

        with contextlib.ExitStack() as stack:
            stack.enter_context(
                patch.object(pool._queue, 'put', side_effect=put_then_shutdown))
            stack.enter_context(self.assertRaises(RuntimeError))
            pool.submit(lambda: None)

    def test_worker_thread_starts_lazily(self):
        """The worker thread must not start until the first submit."""
        pool = _BoundedWorkPool(maxsize=1,
                                put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                                thread_name='test-pool',
                                owner=STANDALONE)
        self.assertIsNone(pool._thread)
        pool.submit(lambda: None)
        self.assertIsNotNone(pool._thread)
        pool.shutdown(wait=True)

    def test_shutdown_is_idempotent(self):
        """Calling shutdown() multiple times must not raise."""
        pool = _BoundedWorkPool(maxsize=1,
                                put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                                thread_name='test-pool',
                                owner=STANDALONE)
        pool.submit(lambda: None)
        pool.shutdown(wait=True)
        pool.shutdown(wait=True)

    def test_shutdown_from_worker_thread_does_not_join_itself(self):
        """A work item that shuts its own pool down must not join the worker thread it runs on."""
        pool = _BoundedWorkPool(maxsize=1,
                                put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                                thread_name='test-pool',
                                owner=STANDALONE)
        result: list[bool] = []

        def self_shutdown():
            # RuntimeError('cannot join current thread') if shutdown() tried to
            # join the worker from the worker itself.
            result.append(pool.shutdown(wait=True))

        pool.submit(self_shutdown)
        pool._thread.join(timeout=5)
        self.assertFalse(pool._thread.is_alive())
        # shutdown() returned True (worker exits on its own) rather than raising.
        self.assertEqual(result, [True])

    def _drain_past(self, error):
        """
        Submit an item raising *error* followed by a healthy one and return what ran.

        Submits directly, bypassing the `_safe_dispatch` wrapper every pika call site applies, so
        the pool's own guard is what is under test. Fails rather than returning if the second item
        never runs, since every assertion below would otherwise race the worker.
        """
        pool = _BoundedWorkPool(maxsize=10,
                                put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                                thread_name='test-pool',
                                owner=STANDALONE)
        ran = []
        healthy_ran = threading.Event()

        def raiser():
            ran.append('raiser')
            raise error

        def healthy():
            ran.append('healthy')
            healthy_ran.set()

        try:
            pool.submit(raiser)
            pool.submit(healthy)
            self.assertTrue(
                healthy_ran.wait(timeout=5),
                f'the worker did not survive {type(error).__name__}, so the '
                f'queue behind it stopped draining')
            return ran
        finally:
            pool.shutdown(wait=True, timeout=5)

    def test_worker_keeps_draining_after_a_work_item_raises(self):
        """An Exception out of a work item must leave the worker running the next item."""
        self.assertEqual(self._drain_past(RuntimeError('boom')),
                         ['raiser', 'healthy'])

    def test_worker_keeps_draining_after_system_exit(self):
        """`SystemExit` must be contained: off the main thread it ends only the worker, and Python
        prints nothing for it, so it is the case that failed silently.
        """
        self.assertEqual(self._drain_past(SystemExit(1)), ['raiser', 'healthy'])

    def test_worker_keeps_draining_after_keyboard_interrupt(self):
        """`KeyboardInterrupt` reaches a worker only when user code raises it, since CPython
        delivers SIGINT to the main thread.
        """
        self.assertEqual(self._drain_past(KeyboardInterrupt()),
                         ['raiser', 'healthy'])

    def test_worker_keeps_draining_after_cancelled_error(self):
        """`asyncio.CancelledError` stopped subclassing `Exception` in 3.8, so a callback awaiting a
        cancelled future reaches the `BaseException` arm.
        """
        self.assertEqual(self._drain_past(asyncio.CancelledError()),
                         ['raiser', 'healthy'])

    def test_work_item_exception_is_logged_with_its_traceback(self):
        """The exception must reach pika's logger, with its traceback, rather than only Python's
        per-thread hook, which an application capturing logging never sees.
        """
        with self.assertLogs('pika.adapters.thread_safe_connection',
                             level='ERROR') as captured:
            self._drain_past(SystemExit('bang'))
        self.assertEqual(len(captured.records), 1)
        record = captured.records[0]
        self.assertIn('test-pool', record.getMessage())
        # exc_info is the whole point of logging this: without it the record says
        # a work item failed but not where.
        self.assertIsNotNone(record.exc_info)
        self.assertIs(record.exc_info[0], SystemExit)

    def test_connection_params_propagate_to_channel_pool(self):
        """Work-queue parameters passed to Channel must reach its pool."""
        raw_ch = MagicMock()
        wrapper = MagicMock()
        ch = Channel(raw_ch,
                     wrapper,
                     work_queue_maxsize=7,
                     work_queue_put_timeout=45.0)
        self.assertEqual(ch._consumer_work_pool._queue.maxsize, 7)
        self.assertEqual(ch._consumer_work_pool._put_timeout, 45.0)

    def test_channel_rejects_none_put_timeout(self):
        """Channel must reject a None put timeout (would block the IOLoop forever)."""
        with self.assertRaises(ValueError):
            Channel(MagicMock(), MagicMock(), work_queue_put_timeout=None)

    def test_channel_rejects_non_positive_put_timeout(self):
        """Channel must reject a zero, negative, or NaN put timeout."""
        for bad in (0, -1.0, float('nan')):
            with self.assertRaises(ValueError):
                Channel(MagicMock(), MagicMock(), work_queue_put_timeout=bad)

    def test_channel_accepts_small_positive_put_timeout(self):
        """A positive override below the default must be accepted (no floor)."""
        ch = Channel(MagicMock(), MagicMock(), work_queue_put_timeout=5.0)
        self.assertEqual(ch._consumer_work_pool._put_timeout, 5.0)

    def test_channel_accepts_default_put_timeout(self):
        """The default put timeout must satisfy its own validation."""
        ch = Channel(MagicMock(), MagicMock())
        self.assertEqual(ch._consumer_work_pool._put_timeout,
                         DEFAULT_WORK_QUEUE_PUT_TIMEOUT)

    def test_connection_rejects_invalid_put_timeout(self):
        """
        Connection must validate its put timeout before connecting.

        Validation happens ahead of SelectConnection construction, so a bad value raises without any
        connection machinery or patching.
        """
        for bad in (None, 0, -1.0, float('nan')):
            with self.assertRaises(ValueError):
                Connection(parameters='params', work_queue_put_timeout=bad)

    def test_connection_rejects_invalid_shutdown_drain_timeout(self):
        """
        `None` and a negative value are refused, and unlike a put timeout, `0` is allowed.

        Validation happens ahead of SelectConnection construction, so a bad value raises without any
        connection machinery or patching.
        """
        for bad in (None, -1.0, float('nan')):
            with self.assertRaises(ValueError):
                Connection(parameters='params', shutdown_drain_timeout=bad)
        self.assertEqual(_validate_shutdown_drain_timeout(0), 0)


class ChannelTests(unittest.TestCase):

    def _make_channel(self):
        raw_ch = MagicMock()
        raw_ch.channel_number = 1
        raw_ch._marshal_publish.side_effect = _marshal_publish
        raw_ch.is_open = True
        raw_ch.is_closed = False
        wrapper = MagicMock()
        wrapper._closed_reason = None
        # A MagicMock would auto-create this as a Mock, which with_traceback()
        # rejects; the real attribute is None until a close reason is recorded.
        wrapper._closed_reason_tb = None
        wrapper._channel_waiters_lock = threading.Lock()
        wrapper._blocking_waiters = []
        # A healthy connection has no pending error; _submit_or_terminate
        # short-circuits when _error is set, so it must be None here.
        wrapper._connection._error = None
        # A real gate, since a mock's admit() would never queue the publish.
        wrapper._publish_gate = _PublishGate(1 << 30)
        return Channel(raw_ch, wrapper), raw_ch, wrapper

    def test_invalid_callbacks_are_rejected_before_scheduling(self):
        for value in (None, 0, 'callback'):
            for method, args in (
                ('confirm_delivery', (value,)),
                ('basic_consume', ('queue', value)),
                ('add_on_cancel_callback', (value,)),
                ('add_on_return_callback', (value,)),
            ):
                with self.subTest(method=method, value=value):
                    ch, raw_ch, wrapper = self._make_channel()
                    with self.assertRaises(TypeError):
                        kwargs = {
                            'timeout': 0.01
                        } if method in ('confirm_delivery',
                                        'basic_consume') else {}
                        getattr(ch, method)(*args, **kwargs)
                    wrapper._schedule_unchecked.assert_not_called()
                    self.assertEqual(raw_ch.method_calls, [])

    def test_invalid_publish_callback_is_rejected_before_scheduling(self):
        for value in (0, 'callback'):
            with self.subTest(value=value):
                ch, raw_ch, wrapper = self._make_channel()
                with self.assertRaises(TypeError):
                    ch.basic_publish('', 'queue', b'body', on_publish=value)
                wrapper._schedule_unchecked.assert_not_called()
                raw_ch._publish_marshaled.assert_not_called()

    def test_cached_confirm_rejects_invalid_callback(self):
        ch, _raw_ch, wrapper = self._make_channel()
        ch._confirm_select_ok = object()
        with self.assertRaises(TypeError):
            ch.confirm_delivery(None)
        wrapper._schedule_unchecked.assert_not_called()

    def test_basic_publish_routes_through_schedule_unchecked(self):
        ch, _raw_ch, wrapper = self._make_channel()
        ch.basic_publish(exchange='ex', routing_key='rk', body=b'hello')
        wrapper._schedule_unchecked.assert_called_once()

    def test_basic_publish_does_not_call_raw_channel_directly(self):
        ch, raw_ch, _wrapper = self._make_channel()
        ch.basic_publish(exchange='ex', routing_key='rk', body=b'hello')
        raw_ch._publish_marshaled.assert_not_called()

    def test_basic_publish_callback_calls_raw_channel(self):
        ch, raw_ch, wrapper = self._make_channel()
        props = spec.BasicProperties(headers={'k': 'v'})
        ch.basic_publish(exchange='ex',
                         routing_key='rk',
                         body=b'msg',
                         properties=props,
                         mandatory=True)
        # Extract and invoke the scheduled callback manually
        scheduled_cb = wrapper._schedule_unchecked.call_args[0][0]
        scheduled_cb()
        raw_ch._publish_marshaled.assert_called_once_with(
            _marshal(
                1,
                spec.Basic.Publish(exchange='ex',
                                   routing_key='rk',
                                   mandatory=True), (props, b'msg')))

    def test_properties_are_encoded_when_published_not_when_sent(self):
        ch, raw_ch, wrapper = self._make_channel()
        props = spec.BasicProperties(headers={'n': 1})
        ch.basic_publish(exchange='',
                         routing_key='rk',
                         body=b'msg',
                         properties=props)
        props.headers['n'] = 2
        wrapper._schedule_unchecked.call_args[0][0]()
        sent = raw_ch._publish_marshaled.call_args[0][0]
        self.assertEqual(
            sent,
            _marshal(1, spec.Basic.Publish(exchange='', routing_key='rk'),
                     (spec.BasicProperties(headers={'n': 1}), b'msg')))

    def test_unencodable_publish_raises_at_the_call_site(self):
        cases = [
            ({
                'properties': spec.BasicProperties(headers={'k': {1}})
            }, exceptions.UnsupportedAMQPFieldException),
            ({
                'exchange': 'e' * 256
            }, exceptions.ShortStringTooLong),
        ]
        for kwargs, error in cases:
            with self.subTest(error=error.__name__):
                ch, raw_ch, wrapper = self._make_channel()
                on_publish = MagicMock()
                args = {'exchange': '', 'routing_key': 'rk', 'body': b'msg'}
                args.update(kwargs)
                with self.assertRaises(error):
                    ch.basic_publish(on_publish=on_publish, **args)
                wrapper._schedule_unchecked.assert_not_called()
                raw_ch._publish_marshaled.assert_not_called()

    def test_body_of_wrong_type_raises_at_the_call_site(self):
        ch, _raw_ch, wrapper = self._make_channel()
        with self.assertRaisesRegex(TypeError, 'body must be bytes or str'):
            ch.basic_publish(exchange='',
                             routing_key='rk',
                             body=bytearray(b'x'))
        wrapper._schedule_unchecked.assert_not_called()

    def test_str_body_is_sent_as_utf8_bytes(self):
        ch, raw_ch, wrapper = self._make_channel()
        ch.basic_publish(exchange='', routing_key='rk', body='caf\u00e9')
        wrapper._schedule_unchecked.call_args[0][0]()
        sent = raw_ch._publish_marshaled.call_args[0][0]
        self.assertEqual(sent[-1][7:-1], 'caf\u00e9'.encode('utf-8'))

    def test_basic_publish_callback_swallows_channel_wrong_state_error(self):
        """ChannelWrongStateError inside the scheduled callback must not propagate to the IOLoop,
        which would crash the IOLoop thread.
        """
        from pika.exceptions import ChannelWrongStateError
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch._publish_marshaled.side_effect = ChannelWrongStateError(
            'channel closed')
        ch.basic_publish(exchange='ex', routing_key='rk', body=b'x')
        scheduled_cb = wrapper._schedule_unchecked.call_args[0][0]
        scheduled_cb()  # must not raise
        raw_ch._publish_marshaled.assert_called_once()

    def test_on_publish_not_called_when_confirms_not_enabled(self):
        """on_publish callback is ignored when confirm_delivery has not been called
        (_next_publish_seq_no is None).
        """
        ch, raw_ch, wrapper = self._make_channel()
        on_publish = MagicMock()
        ch.basic_publish(exchange='ex',
                         routing_key='rk',
                         body=b'x',
                         on_publish=on_publish)
        scheduled_cb = wrapper._schedule_unchecked.call_args[0][0]
        scheduled_cb()
        raw_ch._publish_marshaled.assert_called_once()
        on_publish.assert_not_called()

    def test_on_publish_called_with_delivery_tag_when_confirms_enabled(self):
        """After confirms are armed, on_publish receives monotonically increasing delivery tags
        starting at 1.
        """
        ch, _raw_ch, wrapper = self._make_channel()
        ch._next_publish_seq_no = 0  # simulate confirm_delivery success
        tags = []
        ch.basic_publish(exchange='ex',
                         routing_key='rk',
                         body=b'a',
                         on_publish=lambda tag: tags.append(tag))
        wrapper._schedule_unchecked.call_args[0][0]()
        ch.basic_publish(exchange='ex',
                         routing_key='rk',
                         body=b'b',
                         on_publish=lambda tag: tags.append(tag))
        wrapper._schedule_unchecked.call_args[0][0]()
        ch.basic_publish(exchange='ex',
                         routing_key='rk',
                         body=b'c',
                         on_publish=lambda tag: tags.append(tag))
        wrapper._schedule_unchecked.call_args[0][0]()
        self.assertEqual(tags, [1, 2, 3])

    def test_on_publish_exception_is_contained(self):
        """
        An exception from on_publish is logged and swallowed.

        Regression test for #1687: on_publish used to run unguarded on the IOLoop thread, so an
        exception from user code propagated out of ``ioloop.start()`` and killed the whole
        connection. It must be contained like every other user callback (consumer, publisher
        confirm, ...), leaving the connection usable and the tag consumed.
        """
        ch, _raw_ch, wrapper = self._make_channel()
        ch._next_publish_seq_no = 0

        def boom(tag):
            raise ValueError('user bug while recording tag')

        ch.basic_publish(exchange='ex',
                         routing_key='rk',
                         body=b'x',
                         on_publish=boom)
        wrapper._schedule_unchecked.call_args[0][0]()  # must not raise
        self.assertEqual(ch._next_publish_seq_no, 1)

    def test_on_publish_not_called_when_publish_raises(self):
        """If the raw basic_publish raises, the tag is not consumed and on_publish is not
        invoked.
        """
        from pika.exceptions import ChannelWrongStateError
        ch, raw_ch, wrapper = self._make_channel()
        ch._next_publish_seq_no = 0
        raw_ch._publish_marshaled.side_effect = ChannelWrongStateError('closed')
        on_publish = MagicMock()
        ch.basic_publish(exchange='ex',
                         routing_key='rk',
                         body=b'x',
                         on_publish=on_publish)
        scheduled_cb = wrapper._schedule_unchecked.call_args[0][0]
        scheduled_cb()  # must not raise
        on_publish.assert_not_called()
        self.assertEqual(ch._next_publish_seq_no, 0)

    def test_seq_no_increments_without_on_publish_when_confirms_enabled(self):
        """
        The delivery tag counter advances on every successful publish when confirms are armed,
        regardless of whether on_publish is provided.

        This matches the RabbitMQ Java and .NET client behavior.
        """
        ch, _raw_ch, wrapper = self._make_channel()
        ch._next_publish_seq_no = 0
        ch.basic_publish(exchange='ex', routing_key='rk', body=b'x')
        wrapper._schedule_unchecked.call_args[0][0]()
        self.assertEqual(ch._next_publish_seq_no, 1)

    def test_basic_ack_callback_swallows_channel_wrong_state_error(self):
        from pika.exceptions import ChannelWrongStateError
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.basic_ack.side_effect = ChannelWrongStateError('channel closed')
        ch.basic_ack(delivery_tag=1)
        wrapper._schedule_unchecked.call_args[0][0]()  # must not raise
        raw_ch.basic_ack.assert_called_once()

    def test_basic_nack_callback_swallows_channel_wrong_state_error(self):
        from pika.exceptions import ChannelWrongStateError
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.basic_nack.side_effect = ChannelWrongStateError('channel closed')
        ch.basic_nack(delivery_tag=1)
        wrapper._schedule_unchecked.call_args[0][0]()  # must not raise
        raw_ch.basic_nack.assert_called_once()

    def test_basic_reject_callback_swallows_channel_wrong_state_error(self):
        from pika.exceptions import ChannelWrongStateError
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.basic_reject.side_effect = ChannelWrongStateError(
            'channel closed')
        ch.basic_reject(delivery_tag=1)
        wrapper._schedule_unchecked.call_args[0][0]()  # must not raise
        raw_ch.basic_reject.assert_called_once()

    def test_basic_publish_raises_when_connection_already_closed(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('closed')
        wrapper._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            ch.basic_publish(exchange='ex', routing_key='rk', body=b'x')

        self.assertIs(ctx.exception, reason)
        wrapper._schedule_unchecked.assert_not_called()

    def _gated_channel(self):
        """A channel whose wrapper has a real publish gate and a thread that is not the IOLoop."""
        ch, raw_ch, wrapper = self._make_channel()
        wrapper._publish_gate = _PublishGate(1000)
        wrapper._ioloop_thread = object()
        return ch, raw_ch, wrapper

    def test_basic_publish_counts_the_publish_until_the_ioloop_sends_it(self):
        ch, _raw_ch, wrapper = self._gated_channel()
        ch.basic_publish('ex', 'rk', b'body')
        count, nbytes = wrapper._publish_gate.pending()
        self.assertEqual(count, 1)
        self.assertGreater(nbytes, len(b'body'))
        wrapper._schedule_unchecked.call_args[0][0]()
        self.assertEqual(wrapper._publish_gate.pending(), (0, 0))

    def test_basic_publish_counts_out_a_publish_the_ioloop_fails_to_send(self):
        ch, raw_ch, wrapper = self._gated_channel()
        raw_ch._publish_marshaled.side_effect = ConnectionWrongStateError()
        ch.basic_publish('ex', 'rk', b'body')
        wrapper._schedule_unchecked.call_args[0][0]()
        self.assertEqual(wrapper._publish_gate.pending(), (0, 0))

    def test_basic_publish_raises_once_close_has_started(self):
        ch, raw_ch, wrapper = self._gated_channel()
        wrapper._publish_gate.start_closing()
        with self.assertRaises(ConnectionWrongStateError):
            ch.basic_publish('ex', 'rk', b'body')
        wrapper._schedule_unchecked.assert_not_called()
        raw_ch._publish_marshaled.assert_not_called()

    def test_basic_publish_raises_the_close_reason_once_closed(self):
        ch, _raw_ch, wrapper = self._gated_channel()
        reason = Exception('closed')
        wrapper._publish_gate.close()
        wrapper._closed_reason = reason
        with self.assertRaises(Exception) as ctx:
            ch.basic_publish('ex', 'rk', b'body')
        self.assertIs(ctx.exception, reason)

    def test_basic_publish_on_a_pool_worker_is_released_while_the_ioloop_is_blocked(
            self):
        ch, _raw_ch, wrapper = self._gated_channel()
        gate = wrapper._publish_gate
        gate.set_writing_paused(True)
        self.addCleanup(gate.close)  # releases the publisher if the test fails

        def publish_as_worker():
            # The stamp a pool puts on its worker thread.
            threading.current_thread()._pika_pool_owner = lambda: wrapper
            ch.basic_publish('ex', 'rk', b'body')

        with gate.ioloop_blocked():
            publisher = threading.Thread(target=publish_as_worker, daemon=True)
            publisher.start()
            publisher.join(timeout=5)
            self.assertFalse(publisher.is_alive(),
                             'a pool worker waited for a blocked IOLoop')
        wrapper._schedule_unchecked.assert_called_once()

    def test_basic_publish_on_another_connections_ioloop_does_not_wait(self):
        ch, _raw_ch, wrapper = self._gated_channel()
        gate = wrapper._publish_gate
        gate.set_writing_paused(True)
        self.addCleanup(gate.close)  # releases the publisher if the test fails

        def publish_as_other_ioloop():
            threading.current_thread()._pika_ioloop = True
            ch.basic_publish('ex', 'rk', b'body')

        publisher = threading.Thread(target=publish_as_other_ioloop,
                                     daemon=True)
        publisher.start()
        publisher.join(timeout=5)
        self.assertFalse(publisher.is_alive(),
                         "another connection's IOLoop waited at the gate")
        wrapper._schedule_unchecked.assert_called_once()

    def test_basic_publish_on_another_connections_worker_follows_that_ioloop(
            self):
        ch, _raw_ch, wrapper = self._gated_channel()
        gate = wrapper._publish_gate
        gate.set_writing_paused(True)
        self.addCleanup(gate.close)  # releases the publisher if the test fails
        own = MagicMock(_publish_gate=_PublishGate(1000))

        def publish_as_other_worker():
            threading.current_thread()._pika_pool_owner = lambda: own
            ch.basic_publish('ex', 'rk', b'body')

        with own._publish_gate.ioloop_blocked():
            publisher = threading.Thread(target=publish_as_other_worker,
                                         daemon=True)
            publisher.start()
            publisher.join(timeout=5)
            self.assertFalse(
                publisher.is_alive(),
                'a worker waited while its own IOLoop was blocked')
        wrapper._schedule_unchecked.assert_called_once()

    def test_basic_publish_counts_out_once_when_queued_but_the_wakeup_fails(
            self):
        ch, _raw_ch, wrapper = self._gated_channel()
        queued = []

        def queue_then_fail(callback):
            queued.append(callback)
            raise OSError('wakeup failed')

        wrapper._schedule_unchecked.side_effect = queue_then_fail
        with self.assertRaises(OSError):
            ch.basic_publish('ex', 'rk', b'body')
        queued[0]()  # the IOLoop still runs what was queued
        self.assertEqual(wrapper._publish_gate.pending(), (0, 0))

    def test_basic_publish_does_not_wait_on_the_ioloop_thread(self):
        ch, _raw_ch, wrapper = self._gated_channel()
        wrapper._ioloop_thread = threading.current_thread()
        wrapper._publish_gate.set_writing_paused(True)
        ch.basic_publish('ex', 'rk', b'body')
        wrapper._schedule_unchecked.assert_called_once()

    def test_basic_publish_waits_while_writing_is_paused(self):
        ch, _raw_ch, wrapper = self._gated_channel()
        gate = wrapper._publish_gate
        gate.set_writing_paused(True)
        publisher = threading.Thread(target=ch.basic_publish,
                                     args=('ex', 'rk', b'body'),
                                     daemon=True)
        publisher.start()
        _wait_for_waiters(gate)
        wrapper._schedule_unchecked.assert_not_called()
        gate.set_writing_paused(False)
        publisher.join(timeout=5)
        self.assertFalse(publisher.is_alive())
        wrapper._schedule_unchecked.assert_called_once()

    def test_basic_publish_does_not_grow_close_reason_traceback(self):
        """
        Publishing into a closed connection must not accumulate frames on the shared close reason.

        The reason stays reachable from ``_closed_reason`` for the life of the connection, so each
        appended frame is permanent and pins that call's ``body``.
        """
        ch, _raw_ch, wrapper = self._make_channel()
        reason = _raised(Exception('closed'))
        wrapper._closed_reason = reason
        wrapper._closed_reason_tb = reason.__traceback__

        with _expect_raised(self, Exception):
            ch.basic_publish(exchange='ex', routing_key='rk', body=b'x')
        after_first = _tb_depth(reason)

        for _ in range(50):
            with _expect_raised(self, Exception):
                ch.basic_publish(exchange='ex', routing_key='rk', body=b'x')

        self.assertEqual(_tb_depth(reason), after_first)

    def test_blocking_method_does_not_grow_close_reason_traceback(self):
        """
        A waiter woken by the close reason must not append frames to it either.

        ``queue_declare`` gets the shared instance through ``error[0]``, so raising it directly
        would grow it once per blocked caller.  Only the first call takes that path; once the reason
        is recorded, later calls are rejected by the pre-registration guard instead, so the depth is
        sampled after both paths have run once.
        """
        ch, _raw_ch, wrapper = self._make_channel()
        reason = _raised(Exception('connection lost'))

        def close_while_waiting(_cb):
            with wrapper._channel_waiters_lock:
                if wrapper._closed_reason is None:
                    # _record_closed_reason snapshots the traceback once, at
                    # close time; re-snapshotting here would capture a grown
                    # one and mask the growth this test looks for.
                    wrapper._closed_reason = reason
                    wrapper._closed_reason_tb = reason.__traceback__
                for evt, err in wrapper._blocking_waiters:
                    err[0] = reason
                    evt.set()
                wrapper._blocking_waiters.clear()

        wrapper._schedule_unchecked.side_effect = close_while_waiting

        # First call: woken by the close reason through error[0].
        with _expect_raised(self, Exception) as caught:
            ch.queue_declare(queue='q')
        self.assertIs(caught[0], reason)
        # Second call: rejected up front, now that the reason is recorded.
        with _expect_raised(self, Exception):
            ch.queue_declare(queue='q')
        settled = _tb_depth(reason)

        for _ in range(50):
            with _expect_raised(self, Exception):
                ch.queue_declare(queue='q')

        self.assertEqual(_tb_depth(reason), settled)

    def test_basic_ack_raises_when_connection_already_closed(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('closed')
        wrapper._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            ch.basic_ack(delivery_tag=1)

        self.assertIs(ctx.exception, reason)
        wrapper._schedule_unchecked.assert_not_called()

    def test_basic_nack_raises_when_connection_already_closed(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('closed')
        wrapper._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            ch.basic_nack(delivery_tag=1)

        self.assertIs(ctx.exception, reason)
        wrapper._schedule_unchecked.assert_not_called()

    def test_basic_reject_raises_when_connection_already_closed(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('closed')
        wrapper._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            ch.basic_reject(delivery_tag=1)

        self.assertIs(ctx.exception, reason)
        wrapper._schedule_unchecked.assert_not_called()

    def test_basic_ack_routes_through_schedule_unchecked(self):
        ch, raw_ch, wrapper = self._make_channel()
        ch.basic_ack(delivery_tag=42, multiple=True)
        wrapper._schedule_unchecked.assert_called_once()
        raw_ch.basic_ack.assert_not_called()

    def test_basic_ack_callback_calls_raw_channel(self):
        ch, raw_ch, wrapper = self._make_channel()
        ch.basic_ack(delivery_tag=42, multiple=True)
        scheduled_cb = wrapper._schedule_unchecked.call_args[0][0]
        scheduled_cb()
        raw_ch.basic_ack.assert_called_once_with(delivery_tag=42, multiple=True)

    def test_basic_nack_routes_through_schedule_unchecked(self):
        ch, raw_ch, wrapper = self._make_channel()
        ch.basic_nack(delivery_tag=7, multiple=False, requeue=False)
        wrapper._schedule_unchecked.assert_called_once()
        raw_ch.basic_nack.assert_not_called()

    def test_basic_nack_callback_calls_raw_channel(self):
        ch, raw_ch, wrapper = self._make_channel()
        ch.basic_nack(delivery_tag=7, multiple=False, requeue=False)
        scheduled_cb = wrapper._schedule_unchecked.call_args[0][0]
        scheduled_cb()
        raw_ch.basic_nack.assert_called_once_with(delivery_tag=7,
                                                  multiple=False,
                                                  requeue=False)

    def test_basic_reject_routes_through_schedule_unchecked(self):
        ch, raw_ch, wrapper = self._make_channel()
        ch.basic_reject(delivery_tag=3, requeue=False)
        wrapper._schedule_unchecked.assert_called_once()
        raw_ch.basic_reject.assert_not_called()

    def test_basic_reject_callback_calls_raw_channel(self):
        ch, raw_ch, wrapper = self._make_channel()
        ch.basic_reject(delivery_tag=3, requeue=False)
        scheduled_cb = wrapper._schedule_unchecked.call_args[0][0]
        scheduled_cb()
        raw_ch.basic_reject.assert_called_once_with(delivery_tag=3,
                                                    requeue=False)

    def test_queue_declare_blocks_and_returns_result(self):
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()

        def execute_and_fire(cb):

            def fake_queue_declare(queue, passive, durable, exclusive,
                                   auto_delete, arguments, callback):
                callback(mock_frame)

            raw_ch.queue_declare.side_effect = fake_queue_declare
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        result = ch.queue_declare(queue='my_queue', durable=True)

        self.assertIs(result, mock_frame)
        raw_ch.queue_declare.assert_called_once_with(
            queue='my_queue',
            passive=False,
            durable=True,
            exclusive=False,
            auto_delete=False,
            arguments=None,
            callback=ANY,
        )

    def test_queue_declare_raises_when_connection_already_closed(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('connection closed')
        wrapper._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            ch.queue_declare(queue='my_queue')

        self.assertIs(ctx.exception, reason)
        wrapper._schedule_unchecked.assert_not_called()

    def test_queue_declare_raises_when_connection_closes_while_waiting(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('connection lost')

        def close_while_waiting(cb):
            # Simulate the connection closing instead of Queue.DeclareOk arriving
            with wrapper._channel_waiters_lock:
                wrapper._closed_reason = reason
                for evt, err in wrapper._blocking_waiters:
                    err[0] = reason
                    evt.set()
                wrapper._blocking_waiters.clear()

        wrapper._schedule_unchecked.side_effect = close_while_waiting

        with self.assertRaises(Exception) as ctx:
            ch.queue_declare(queue='my_queue')

        self.assertIs(ctx.exception, reason)

    def test_basic_qos_blocks_and_returns_result(self):
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()

        def execute_and_fire(cb):

            def fake_qos(prefetch_size, prefetch_count, global_qos, callback):
                callback(mock_frame)

            raw_ch.basic_qos.side_effect = fake_qos
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        result = ch.basic_qos(prefetch_count=10)

        self.assertIs(result, mock_frame)
        raw_ch.basic_qos.assert_called_once_with(
            prefetch_size=0,
            prefetch_count=10,
            global_qos=False,
            callback=ANY,
        )

    def test_basic_qos_raises_when_connection_already_closed(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('closed')
        wrapper._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            ch.basic_qos()

        self.assertIs(ctx.exception, reason)

    def test_basic_consume_blocks_and_returns_consumer_tag(self):
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()
        mock_frame.method.consumer_tag = 'ctag1'

        def execute_and_fire(cb):

            def fake_consume(queue, on_message_callback, auto_ack, exclusive,
                             consumer_tag, arguments, callback):
                callback(mock_frame)

            raw_ch.basic_consume.side_effect = fake_consume
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        tag = ch.basic_consume(queue='q', on_message_callback=MagicMock())

        self.assertEqual(tag, 'ctag1')

    def test_basic_consume_wraps_callback_with_thread_safe_channel(self):
        """on_message_callback must receive the Channel, not the raw channel."""
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()
        mock_frame.method.consumer_tag = 'ctag1'
        received = []

        def my_callback(channel, method, properties, body):
            received.append(channel)

        def execute_and_fire(cb):

            def fake_consume(queue, on_message_callback, auto_ack, exclusive,
                             consumer_tag, arguments, callback):
                on_message_callback(raw_ch, 'method', 'props', b'body')
                callback(mock_frame)

            raw_ch.basic_consume.side_effect = fake_consume
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        ch.basic_consume(queue='q', on_message_callback=my_callback)

        # Wait for the worker pool to drain so the assertion is deterministic.
        ch._consumer_work_pool.shutdown(wait=True)

        self.assertEqual(len(received), 1)
        self.assertIsInstance(received[0], Channel)
        self.assertIs(received[0], ch)

    def test_basic_consume_raises_when_connection_already_closed(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('closed')
        wrapper._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            ch.basic_consume(queue='q', on_message_callback=MagicMock())

        self.assertIs(ctx.exception, reason)

    def test_basic_cancel_blocks_and_returns_result(self):
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()

        def execute_and_fire(cb):

            def fake_cancel(consumer_tag, callback):
                callback(mock_frame)

            raw_ch.basic_cancel.side_effect = fake_cancel
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        result = ch.basic_cancel('ctag1')

        self.assertIs(result, mock_frame)
        raw_ch.basic_cancel.assert_called_once_with(
            consumer_tag='ctag1',
            callback=ANY,
        )

    def test_basic_cancel_raises_when_connection_already_closed(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('closed')
        wrapper._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            ch.basic_cancel('ctag1')

        self.assertIs(ctx.exception, reason)

    def test_channel_close_blocks_until_closed(self):
        from pika.exceptions import ChannelClosedByClient
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.is_closed = False
        raw_ch.is_closing = False

        def execute_and_fire(cb):
            close_callbacks = []
            raw_ch.add_on_close_callback.side_effect = close_callbacks.append
            raw_ch.close.side_effect = lambda reply_code, reply_text: close_callbacks[
                0](raw_ch, ChannelClosedByClient(reply_code, reply_text))
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        ch.close()  # must not raise

        raw_ch.close.assert_called_once_with(reply_code=0,
                                             reply_text='Normal shutdown')

    def test_channel_close_raises_when_connection_already_closed(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('connection closed')
        wrapper._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            ch.close()

        self.assertIs(ctx.exception, reason)

    def test_channel_close_is_noop_when_channel_already_closed(self):
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.is_closed = True

        def execute_immediately(cb):
            cb()

        wrapper._schedule_unchecked.side_effect = execute_immediately

        ch.close()  # must not raise; channel is already closed

        raw_ch.close.assert_not_called()

    def test_channel_abort_swallows_close_errors(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('connection already closed')
        wrapper._closed_reason = reason

        # close() would raise; abort() must swallow.
        ch.abort()

    def test_channel_abort_calls_close(self):
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.is_closed = True  # make close() a noop

        def execute_immediately(cb):
            cb()

        wrapper._schedule_unchecked.side_effect = execute_immediately

        ch.abort(reply_code=320, reply_text='shutting down', timeout=5)
        # Verify the close path ran (work pool was shut down via close())
        self.assertTrue(ch._pool_shutdown)

    def test_channel_close_honors_timeout_when_consumer_wedged(self):
        """Close() must return within its timeout even if a delivery callback is wedged."""
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.is_closed = True  # make the close handshake an immediate no-op

        def execute_immediately(cb):
            cb()

        wrapper._schedule_unchecked.side_effect = execute_immediately

        # Wedge the consumer worker in a never-releasing callback so the pool
        # cannot drain and exit.
        release = threading.Event()
        started = threading.Event()

        def block():
            started.set()
            release.wait(timeout=5)

        try:
            ch._consumer_work_pool.submit(block)
            self.assertTrue(started.wait(timeout=5))

            done = threading.Event()

            def do_close():
                ch.close(timeout=0.1)
                done.set()

            closer = threading.Thread(target=do_close, daemon=True)
            closer.start()
            self.assertTrue(done.wait(timeout=5),
                            'close() hung on a wedged consumer worker')
            closer.join(timeout=5)
            self.assertTrue(ch._pool_shutdown)
        finally:
            release.set()
            ch._consumer_work_pool.shutdown(wait=True, timeout=5)

    def test_channel_close_with_none_timeout_drains_unbounded(self):
        """Close(timeout=None) must drain the pool with no bound (the None-budget branch)."""
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.is_closed = True  # immediate no-op handshake

        def execute_immediately(cb):
            cb()

        wrapper._schedule_unchecked.side_effect = execute_immediately

        ch.close(timeout=None)
        self.assertTrue(ch._pool_shutdown)

    def test_properties_follow_the_raw_channel_on_a_healthy_connection(self):
        ch, raw_ch, _wrapper = self._make_channel()
        self.assertEqual(ch.channel_number, raw_ch.channel_number)
        self.assertEqual(ch.is_open, raw_ch.is_open)
        self.assertEqual(ch.is_closed, raw_ch.is_closed)

    def test_is_open_is_false_when_only_this_channel_closed(self):
        ch, raw_ch, _wrapper = self._make_channel()
        raw_ch.is_open = False
        self.assertIsNone(_wrapper._closed_reason)
        self.assertFalse(ch.is_open)

    def test_is_open_is_false_once_the_connection_records_a_close_reason(self):
        ch, raw_ch, wrapper = self._make_channel()
        # A crashed IOLoop leaves the raw channel's own state untouched, so
        # delegating to it alone would report a usable channel (#1743).
        wrapper._closed_reason = RuntimeError('from a callback')
        self.assertTrue(raw_ch.is_open)
        self.assertFalse(ch.is_open)

    def test_is_closed_is_true_once_the_connection_records_a_close_reason(self):
        ch, raw_ch, wrapper = self._make_channel()
        wrapper._closed_reason = RuntimeError('from a callback')
        self.assertFalse(raw_ch.is_closed)
        self.assertTrue(ch.is_closed)

    def test_is_closed_is_true_when_only_this_channel_closed(self):
        ch, raw_ch, _wrapper = self._make_channel()
        raw_ch.is_closed = True
        self.assertIsNone(_wrapper._closed_reason)
        self.assertTrue(ch.is_closed)

    def test_concurrent_publishes_all_scheduled(self):
        """All publishes from N threads must each schedule exactly one callback."""
        ch, _raw_ch, wrapper = self._make_channel()
        n = 20

        # Count scheduled callbacks via a lock-guarded list rather than
        # ``Mock.call_count``: the mock's internal bookkeeping is not
        # thread-safe, so concurrent calls can lose an increment and make
        # this assertion spuriously fail.
        scheduled = []
        scheduled_lock = threading.Lock()

        def record(cb):
            with scheduled_lock:
                scheduled.append(cb)

        wrapper._schedule_unchecked.side_effect = record

        barrier = threading.Barrier(n)

        def publish():
            barrier.wait()
            ch.basic_publish(exchange='', routing_key='q', body=b'x')

        threads = [threading.Thread(target=publish) for _ in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(len(scheduled), n)


class ConsumerWorkPoolTests(unittest.TestCase):
    """Tests for the per-channel consumer dispatch pool."""

    def _make_channel(self):
        raw_ch = MagicMock()
        raw_ch.channel_number = 1
        raw_ch._marshal_publish.side_effect = _marshal_publish
        raw_ch.is_open = True
        raw_ch.is_closed = False
        wrapper = MagicMock()
        wrapper._closed_reason = None
        # A MagicMock would auto-create this as a Mock, which with_traceback()
        # rejects; the real attribute is None until a close reason is recorded.
        wrapper._closed_reason_tb = None
        wrapper._channel_waiters_lock = threading.Lock()
        wrapper._blocking_waiters = []
        # A healthy connection has no pending error; _submit_or_terminate
        # short-circuits when _error is set, so it must be None here.
        wrapper._connection._error = None
        wrapper._publish_gate = _PublishGate(1 << 30)
        return Channel(raw_ch, wrapper), raw_ch, wrapper

    def test_callback_runs_on_worker_thread_not_ioloop(self):
        """on_message_callback must execute on the pool thread, not the thread that invoked the
        wrapped callback (which is the IOLoop thread).
        """
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()
        mock_frame.method.consumer_tag = 'ctag1'
        callback_thread = []

        def my_callback(channel, method, properties, body):
            callback_thread.append(threading.current_thread())

        def execute_and_fire(cb):

            def fake_consume(queue, on_message_callback, auto_ack, exclusive,
                             consumer_tag, arguments, callback):
                on_message_callback(raw_ch, 'method', 'props', b'body')
                callback(mock_frame)

            raw_ch.basic_consume.side_effect = fake_consume
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        ch.basic_consume(queue='q', on_message_callback=my_callback)
        ch._consumer_work_pool.shutdown(wait=True)

        self.assertEqual(len(callback_thread), 1)
        self.assertIsNot(callback_thread[0], threading.current_thread())
        self.assertIn('pika-consumer', callback_thread[0].name)

    def test_callbacks_execute_in_order(self):
        """Multiple deliveries must be dispatched in FIFO order."""
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()
        mock_frame.method.consumer_tag = 'ctag1'
        order = []

        def my_callback(channel, method, properties, body):
            order.append(body)

        def execute_and_fire(cb):

            def fake_consume(queue, on_message_callback, auto_ack, exclusive,
                             consumer_tag, arguments, callback):
                for i in range(10):
                    on_message_callback(raw_ch, 'method', 'props', i)
                callback(mock_frame)

            raw_ch.basic_consume.side_effect = fake_consume
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        ch.basic_consume(queue='q', on_message_callback=my_callback)
        ch._consumer_work_pool.shutdown(wait=True)

        self.assertEqual(order, list(range(10)))

    def test_callback_exception_does_not_kill_pool(self):
        """An exception in a delivery callback must not prevent subsequent deliveries from being
        processed.
        """
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()
        mock_frame.method.consumer_tag = 'ctag1'
        delivered = []

        def my_callback(channel, method, properties, body):
            delivered.append(body)
            if body == 'explode':
                raise RuntimeError('boom')

        def execute_and_fire(cb):

            def fake_consume(queue, on_message_callback, auto_ack, exclusive,
                             consumer_tag, arguments, callback):
                on_message_callback(raw_ch, 'method', 'props', 'explode')
                on_message_callback(raw_ch, 'method', 'props', 'after')
                callback(mock_frame)

            raw_ch.basic_consume.side_effect = fake_consume
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        ch.basic_consume(queue='q', on_message_callback=my_callback)
        ch._consumer_work_pool.shutdown(wait=True)

        self.assertEqual(delivered, ['explode', 'after'])

    def test_channel_close_waits_for_pending_callbacks(self):
        """Close() must wait for in-flight callbacks to complete before returning."""
        import time

        from pika.exceptions import ChannelClosedByClient

        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.is_closed = False
        raw_ch.is_closing = False
        mock_frame = MagicMock()
        mock_frame.method.consumer_tag = 'ctag1'
        completed = threading.Event()

        def slow_callback(channel, method, properties, body):
            time.sleep(0.05)
            completed.set()

        call_count = [0]

        def execute_and_fire(cb):
            call_count[0] += 1
            if call_count[0] == 1:
                # First call: basic_consume setup
                def fake_consume(queue, on_message_callback, auto_ack,
                                 exclusive, consumer_tag, arguments, callback):
                    on_message_callback(raw_ch, 'method', 'props', b'body')
                    callback(mock_frame)

                raw_ch.basic_consume.side_effect = fake_consume
                cb()
            else:
                # Second call: channel close
                close_callbacks = []
                raw_ch.add_on_close_callback.side_effect = close_callbacks.append
                raw_ch.close.side_effect = lambda reply_code, reply_text: close_callbacks[
                    -1](raw_ch, ChannelClosedByClient(reply_code, reply_text))
                cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        ch.basic_consume(queue='q', on_message_callback=slow_callback)
        ch.close()

        self.assertTrue(completed.is_set())

    def test_pool_uses_single_worker(self):
        """The pool must use exactly one worker thread (for ordering)."""
        ch, _, _ = self._make_channel()
        pool = ch._consumer_work_pool
        threads = []
        for _ in range(5):
            pool.submit(lambda: threads.append(threading.current_thread()))
        pool.shutdown(wait=True)
        self.assertEqual(len(set(threads)), 1)

    def test_callback_exception_is_logged(self):
        """Exceptions in delivery callbacks must be logged, not swallowed silently."""
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()
        mock_frame.method.consumer_tag = 'ctag1'

        def exploding_callback(channel, method, properties, body):
            raise ValueError('test error')

        def execute_and_fire(cb):

            def fake_consume(queue, on_message_callback, auto_ack, exclusive,
                             consumer_tag, arguments, callback):
                on_message_callback(raw_ch, 'method', 'props', b'body')
                callback(mock_frame)

            raw_ch.basic_consume.side_effect = fake_consume
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        with patch(
                'pika.adapters.thread_safe_connection.LOGGER') as mock_logger:
            ch.basic_consume(queue='q', on_message_callback=exploding_callback)
            ch._consumer_work_pool.shutdown(wait=True)
            mock_logger.exception.assert_called_once()
            self.assertIn('Unhandled exception',
                          mock_logger.exception.call_args[0][0])

    def test_submit_after_pool_shutdown_does_not_raise(self):
        """Delivery arriving after pool shutdown must not crash the IOLoop."""
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()
        mock_frame.method.consumer_tag = 'ctag1'
        wrapped_cb_holder = []

        def execute_and_fire(cb):

            def fake_consume(queue, on_message_callback, auto_ack, exclusive,
                             consumer_tag, arguments, callback):
                wrapped_cb_holder.append(on_message_callback)
                callback(mock_frame)

            raw_ch.basic_consume.side_effect = fake_consume
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        ch.basic_consume(queue='q', on_message_callback=MagicMock())

        # Shut down the pool, then simulate a late delivery
        ch._shutdown_pool()
        # Must not raise RuntimeError
        wrapped_cb_holder[0](raw_ch, 'method', 'props', b'late')

    def test_shutdown_pool_is_idempotent(self):
        """Calling _shutdown_pool() multiple times must not raise."""
        ch, _, _ = self._make_channel()
        ch._shutdown_pool()
        ch._shutdown_pool()  # second call must be a no-op

    def test_add_on_return_callback_routes_through_schedule_unchecked(self):
        ch, raw_ch, wrapper = self._make_channel()
        ch.add_on_return_callback(MagicMock())
        wrapper._schedule_unchecked.assert_called_once()
        raw_ch.add_on_return_callback.assert_not_called()

    def test_add_on_return_callback_registers_on_raw_channel(self):
        ch, raw_ch, wrapper = self._make_channel()

        def execute_immediately(cb):
            cb()

        wrapper._schedule_unchecked.side_effect = execute_immediately

        ch.add_on_return_callback(MagicMock())
        raw_ch.add_on_return_callback.assert_called_once()

    def test_add_on_return_callback_dispatches_on_worker_thread(self):
        """Returned messages must run on the per-channel worker, not IOLoop."""
        ch, raw_ch, wrapper = self._make_channel()
        callback_thread = []
        received = []

        def user_cb(channel, method, properties, body):
            callback_thread.append(threading.current_thread())
            received.append((channel, method, properties, body))

        def execute_and_fire(cb):
            cb()
            # Capture the wrapped callback the wrapper handed to raw_ch
            wrapped = raw_ch.add_on_return_callback.call_args[0][0]
            # Simulate the broker returning a message
            wrapped(raw_ch, 'method', 'props', b'returned-body')

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        ch.add_on_return_callback(user_cb)
        ch._consumer_work_pool.shutdown(wait=True)

        self.assertEqual(len(received), 1)
        # First arg must be the Channel, not the raw channel
        self.assertIs(received[0][0], ch)
        self.assertEqual(received[0][1:], ('method', 'props', b'returned-body'))
        self.assertIsNot(callback_thread[0], threading.current_thread())
        self.assertIn('pika-consumer', callback_thread[0].name)

    def test_add_on_return_callback_after_pool_shutdown_logs_and_drops(self):
        """A returned message arriving after pool shutdown must not raise."""
        ch, raw_ch, wrapper = self._make_channel()
        wrapped_holder = []

        def execute_and_fire(cb):
            cb()
            wrapped_holder.append(raw_ch.add_on_return_callback.call_args[0][0])

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        ch.add_on_return_callback(MagicMock())
        ch._shutdown_pool()
        # Late return must be silently dropped
        wrapped_holder[0](raw_ch, 'method', 'props', b'late')

    def test_add_on_return_callback_raises_when_connection_closed(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('closed')
        wrapper._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            ch.add_on_return_callback(MagicMock())

        self.assertIs(ctx.exception, reason)
        wrapper._schedule_unchecked.assert_not_called()

    def test_add_on_cancel_callback_routes_through_schedule_unchecked(self):
        ch, raw_ch, wrapper = self._make_channel()
        ch.add_on_cancel_callback(MagicMock())
        wrapper._schedule_unchecked.assert_called_once()
        raw_ch.add_on_cancel_callback.assert_not_called()

    def test_add_on_cancel_callback_registers_on_raw_channel(self):
        ch, raw_ch, wrapper = self._make_channel()

        def execute_immediately(cb):
            cb()

        wrapper._schedule_unchecked.side_effect = execute_immediately

        ch.add_on_cancel_callback(MagicMock())
        raw_ch.add_on_cancel_callback.assert_called_once()

    def test_add_on_cancel_callback_dispatches_on_worker_thread(self):
        """Server-initiated cancel must run on the per-channel worker."""
        ch, raw_ch, wrapper = self._make_channel()
        callback_thread = []
        received = []

        def user_cb(method_frame):
            callback_thread.append(threading.current_thread())
            received.append(method_frame)

        def execute_and_fire(cb):
            cb()
            wrapped = raw_ch.add_on_cancel_callback.call_args[0][0]
            wrapped('cancel-frame')

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        ch.add_on_cancel_callback(user_cb)
        ch._consumer_work_pool.shutdown(wait=True)

        self.assertEqual(received, ['cancel-frame'])
        self.assertIsNot(callback_thread[0], threading.current_thread())
        self.assertIn('pika-consumer', callback_thread[0].name)

    def test_add_on_cancel_callback_after_pool_shutdown_logs_and_drops(self):
        ch, raw_ch, wrapper = self._make_channel()
        wrapped_holder = []

        def execute_and_fire(cb):
            cb()
            wrapped_holder.append(raw_ch.add_on_cancel_callback.call_args[0][0])

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        ch.add_on_cancel_callback(MagicMock())
        ch._shutdown_pool()
        wrapped_holder[0]('late-cancel')  # must not raise

    def test_add_on_cancel_callback_raises_when_connection_closed(self):
        ch, _raw_ch, wrapper = self._make_channel()
        reason = Exception('closed')
        wrapper._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            ch.add_on_cancel_callback(MagicMock())

        self.assertIs(ctx.exception, reason)
        wrapper._schedule_unchecked.assert_not_called()

    def test_return_listener_exception_is_logged_not_lost(self):
        """An exception raised inside a return listener must be logged (not silently dropped on an
        unobserved Future).
        """
        ch, raw_ch, wrapper = self._make_channel()

        def boom(channel, method, properties, body):
            raise RuntimeError('return-listener boom')

        def execute_and_fire(cb):
            cb()
            wrapped = raw_ch.add_on_return_callback.call_args[0][0]
            wrapped(raw_ch, 'method', 'props', b'body')

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        with self.assertLogs('pika.adapters.thread_safe_connection',
                             level='ERROR') as cm:
            ch.add_on_return_callback(boom)
            ch._consumer_work_pool.shutdown(wait=True)

        self.assertTrue(
            any('return listener' in msg for msg in cm.output),
            msg=f'Expected "return listener" in logs, got: {cm.output}')

    def test_cancel_listener_exception_is_logged_not_lost(self):
        ch, raw_ch, wrapper = self._make_channel()

        def boom(method_frame):
            raise RuntimeError('cancel-listener boom')

        def execute_and_fire(cb):
            cb()
            wrapped = raw_ch.add_on_cancel_callback.call_args[0][0]
            wrapped('cancel-frame')

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        with self.assertLogs('pika.adapters.thread_safe_connection',
                             level='ERROR') as cm:
            ch.add_on_cancel_callback(boom)
            ch._consumer_work_pool.shutdown(wait=True)

        self.assertTrue(
            any('cancel listener' in msg for msg in cm.output),
            msg=f'Expected "cancel listener" in logs, got: {cm.output}')

    def test_publisher_confirm_callback_exception_is_logged_not_lost(self):
        ch, raw_ch, wrapper = self._make_channel()
        ok_frame = MagicMock()

        def boom(method_frame):
            raise RuntimeError('confirm boom')

        def execute_and_fire(cb):

            def fake_confirm(ack_nack_callback, callback):
                ack_nack_callback('ack-frame')  # fire user cb via wrapper
                callback(ok_frame)

            raw_ch.confirm_delivery.side_effect = fake_confirm
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        with self.assertLogs('pika.adapters.thread_safe_connection',
                             level='ERROR') as cm:
            ch.confirm_delivery(boom)
            ch._consumer_work_pool.shutdown(wait=True)

        self.assertTrue(
            any('publisher confirm callback' in msg for msg in cm.output),
            msg=
            f'Expected "publisher confirm callback" in logs, got: {cm.output}')

    def test_confirm_delivery_arms_publish_seq_no_counter(self):
        """After confirm_delivery succeeds, _next_publish_seq_no is 0 (armed) so subsequent
        publishes will track tags.
        """
        ch, raw_ch, wrapper = self._make_channel()
        self.assertIsNone(ch._next_publish_seq_no)
        ok_frame = MagicMock()

        def execute_and_fire(cb):

            def fake_confirm(ack_nack_callback, callback):
                callback(ok_frame)

            raw_ch.confirm_delivery.side_effect = fake_confirm
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire
        ch.confirm_delivery(MagicMock())
        self.assertEqual(ch._next_publish_seq_no, 0)

    def test_confirm_delivery_is_idempotent(self):
        """Calling confirm_delivery a second time returns the cached Confirm.SelectOk without
        sending a frame or resetting the counter.
        """
        ch, raw_ch, wrapper = self._make_channel()
        ok_frame = MagicMock()

        def execute_and_fire(cb):

            def fake_confirm(ack_nack_callback, callback):
                callback(ok_frame)

            raw_ch.confirm_delivery.side_effect = fake_confirm
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        result1 = ch.confirm_delivery(MagicMock())
        self.assertIs(result1, ok_frame)

        # Advance the counter to prove it is not reset on the second call
        ch._next_publish_seq_no = 5

        result2 = ch.confirm_delivery(MagicMock())
        self.assertIs(result2, ok_frame)
        self.assertEqual(ch._next_publish_seq_no, 5)
        # Only one RPC should have been sent.  Count the frames handed to the
        # raw channel rather than the callbacks scheduled on the IOLoop: a
        # single RPC also schedules its own callback cleanup.
        self.assertEqual(raw_ch.confirm_delivery.call_count, 1)

    def test_confirm_delivery_arms_the_counter_before_the_response(self):
        """
        The counter must be armed when Confirm.Select is written, not when Confirm.SelectOk comes
        back.

        The broker numbers from the first publish it processes after Confirm.Select, so a publish
        issued during the round trip is numbered by the broker.  Arming on the calling thread once
        the RPC returned left every one of those uncounted and the tags permanently behind.
        """
        ch, raw_ch, wrapper = self._make_channel()
        pending_select_ok = []
        armed_during_round_trip = []

        def fake_confirm(ack_nack_callback, callback):
            # Confirm.Select is on the wire; SelectOk is still in flight.
            pending_select_ok.append(callback)

        raw_ch.confirm_delivery.side_effect = fake_confirm

        def execute(cb):
            cb()
            if pending_select_ok:
                # Still mid round trip: a publish running now gets tag 1.
                armed_during_round_trip.append(ch._next_publish_seq_no)
                pending_select_ok.pop()('Confirm.SelectOk')

        wrapper._schedule_unchecked.side_effect = execute

        ch.confirm_delivery(MagicMock())
        self.assertEqual(armed_during_round_trip, [0])

    def test_confirm_delivery_holds_its_lock_across_the_rpc(self):
        """
        The guard is only meaningful if a second caller cannot pass it mid round trip.

        Checked from inside the raw call, which runs while the lock is held, rather than by racing
        two threads and hoping to catch the window.
        """
        ch, raw_ch, wrapper = self._make_channel()
        locked_during_rpc = []

        def fake_confirm(ack_nack_callback, callback):
            locked_during_rpc.append(ch._confirm_lock.locked())
            callback('Confirm.SelectOk')

        raw_ch.confirm_delivery.side_effect = fake_confirm
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        ch.confirm_delivery(MagicMock())
        self.assertEqual(locked_during_rpc, [True])

    def test_confirm_delivery_retry_does_not_rearm_the_counter(self):
        """A retry after a timeout must not reset a counter the broker never reset."""
        ch, raw_ch, wrapper = self._make_channel()

        def fake_confirm(ack_nack_callback, callback):
            callback('Confirm.SelectOk')

        raw_ch.confirm_delivery.side_effect = fake_confirm
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        ch.confirm_delivery(MagicMock())
        # Publishes have advanced the counter since confirms were enabled.
        ch._next_publish_seq_no = 7
        # Simulate the first attempt having failed, so the cached frame is gone
        # and the guard lets a second Confirm.Select through.
        ch._confirm_select_ok = None

        ch.confirm_delivery(MagicMock())
        self.assertEqual(ch._next_publish_seq_no, 7)

    def test_next_publish_seq_no_property_none_before_confirms(self):
        """next_publish_seq_no returns None when confirms are not enabled."""
        ch, _raw_ch, _wrapper = self._make_channel()
        self.assertIsNone(ch.next_publish_seq_no)

    def test_next_publish_seq_no_property_starts_at_one(self):
        """next_publish_seq_no returns 1 immediately after confirm_delivery."""
        ch, _raw_ch, _wrapper = self._make_channel()
        ch._next_publish_seq_no = 0
        self.assertEqual(ch.next_publish_seq_no, 1)

    def test_next_publish_seq_no_property_advances_after_publish(self):
        """next_publish_seq_no reflects the next tag to be assigned."""
        ch, _raw_ch, wrapper = self._make_channel()
        ch._next_publish_seq_no = 0
        ch.basic_publish(exchange='ex', routing_key='rk', body=b'x')
        wrapper._schedule_unchecked.call_args[0][0]()
        self.assertEqual(ch.next_publish_seq_no, 2)


class BlockingMethodTimeoutTests(unittest.TestCase):
    """Tests for timeout behavior on blocking methods."""

    def _make_channel(self):
        raw_ch = MagicMock()
        raw_ch.channel_number = 1
        raw_ch._marshal_publish.side_effect = _marshal_publish
        raw_ch.is_open = True
        raw_ch.is_closed = False
        wrapper = MagicMock()
        wrapper._closed_reason = None
        # A MagicMock would auto-create this as a Mock, which with_traceback()
        # rejects; the real attribute is None until a close reason is recorded.
        wrapper._closed_reason_tb = None
        wrapper._channel_waiters_lock = threading.Lock()
        wrapper._blocking_waiters = []
        # A healthy connection has no pending error; _submit_or_terminate
        # short-circuits when _error is set, so it must be None here.
        wrapper._connection._error = None
        wrapper._publish_gate = _PublishGate(1 << 30)
        return Channel(raw_ch, wrapper), raw_ch, wrapper

    def test_queue_declare_raises_timeout_error(self):
        ch, raw_ch, wrapper = self._make_channel()

        def never_respond(cb):
            # Schedule the callback but the mock never fires _on_declare
            raw_ch.add_on_close_callback = MagicMock()
            raw_ch.queue_declare = MagicMock()
            cb()

        wrapper._schedule_unchecked.side_effect = never_respond

        with self.assertRaises(TimeoutError) as ctx:
            ch.queue_declare(queue='q', timeout=0.05)

        self.assertIn('queue_declare', str(ctx.exception))

    def test_basic_qos_raises_timeout_error(self):
        ch, raw_ch, wrapper = self._make_channel()

        def never_respond(cb):
            raw_ch.add_on_close_callback = MagicMock()
            raw_ch.basic_qos = MagicMock()
            cb()

        wrapper._schedule_unchecked.side_effect = never_respond

        with self.assertRaises(TimeoutError) as ctx:
            ch.basic_qos(prefetch_count=1, timeout=0.05)

        self.assertIn('basic_qos', str(ctx.exception))

    def test_basic_consume_raises_timeout_error(self):
        ch, raw_ch, wrapper = self._make_channel()

        def never_respond(cb):
            raw_ch.add_on_close_callback = MagicMock()
            raw_ch.basic_consume = MagicMock()
            cb()

        wrapper._schedule_unchecked.side_effect = never_respond

        with self.assertRaises(TimeoutError) as ctx:
            ch.basic_consume(queue='q',
                             on_message_callback=MagicMock(),
                             timeout=0.05)

        self.assertIn('basic_consume', str(ctx.exception))

    def test_basic_cancel_raises_timeout_error(self):
        ch, raw_ch, wrapper = self._make_channel()

        def never_respond(cb):
            raw_ch.add_on_close_callback = MagicMock()
            raw_ch.basic_cancel = MagicMock()
            cb()

        wrapper._schedule_unchecked.side_effect = never_respond

        with self.assertRaises(TimeoutError) as ctx:
            ch.basic_cancel('ctag1', timeout=0.05)

        self.assertIn('basic_cancel', str(ctx.exception))

    def test_channel_close_does_not_raise_on_timeout(self):
        """Close() should log and continue, not raise TimeoutError."""
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.is_closed = False
        raw_ch.is_closing = False

        def never_respond(cb):
            raw_ch.add_on_close_callback = MagicMock()
            raw_ch.close = MagicMock()
            cb()

        wrapper._schedule_unchecked.side_effect = never_respond

        # Must not raise - close() treats timeout as "channel is dead"
        ch.close(timeout=0.05)

    def test_default_timeout_succeeds_when_response_is_immediate(self):
        """RPC methods succeed normally when the response arrives before timeout."""
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()

        def execute_and_fire(cb):

            def fake_qos(prefetch_size, prefetch_count, global_qos, callback):
                callback(mock_frame)

            raw_ch.basic_qos.side_effect = fake_qos
            cb()

        wrapper._schedule_unchecked.side_effect = execute_and_fire

        result = ch.basic_qos(prefetch_count=1)
        self.assertIs(result, mock_frame)

    def test_timeout_unregisters_waiter(self):
        """A timed-out RPC must not leave a stale entry in _blocking_waiters."""
        ch, raw_ch, wrapper = self._make_channel()

        def never_respond(cb):
            raw_ch.add_on_close_callback = MagicMock()
            raw_ch.queue_declare = MagicMock()
            cb()

        wrapper._schedule_unchecked.side_effect = never_respond

        with self.assertRaises(TimeoutError):
            ch.queue_declare(queue='q', timeout=0.05)

        self.assertEqual(wrapper._blocking_waiters, [])

    def test_basic_get_timeout_unregisters_waiter(self):
        """basic_get timeout must not leak a waiter."""
        ch, raw_ch, wrapper = self._make_channel()

        def never_respond(cb):
            raw_ch.add_on_close_callback = MagicMock()
            raw_ch.add_callback = MagicMock()
            raw_ch.basic_get = MagicMock()
            cb()

        wrapper._schedule_unchecked.side_effect = never_respond

        with self.assertRaises(TimeoutError):
            ch.basic_get(queue='q', timeout=0.05)

        self.assertEqual(wrapper._blocking_waiters, [])

    def test_close_timeout_unregisters_waiter(self):
        """Close() timeout must not leak a waiter."""
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.is_closed = False
        raw_ch.is_closing = False

        def never_respond(cb):
            raw_ch.add_on_close_callback = MagicMock()
            raw_ch.close = MagicMock()
            cb()

        wrapper._schedule_unchecked.side_effect = never_respond

        ch.close(timeout=0.05)
        self.assertEqual(wrapper._blocking_waiters, [])


class BlockingRPCPassthroughTests(unittest.TestCase):
    """
    Cover the eight thin RPC method wrappers that delegate to _blocking_rpc.

    Each method's only logic is to forward arguments to the raw channel via self._blocking_rpc and
    return its result.  These tests verify the success path of each wrapper end-to-end.
    """

    def _make_channel(self):
        raw_ch = MagicMock()
        raw_ch.channel_number = 1
        raw_ch._marshal_publish.side_effect = _marshal_publish
        raw_ch.is_open = True
        raw_ch.is_closed = False
        wrapper = MagicMock()
        wrapper._closed_reason = None
        # A MagicMock would auto-create this as a Mock, which with_traceback()
        # rejects; the real attribute is None until a close reason is recorded.
        wrapper._closed_reason_tb = None
        wrapper._channel_waiters_lock = threading.Lock()
        wrapper._blocking_waiters = []
        # A healthy connection has no pending error; _submit_or_terminate
        # short-circuits when _error is set, so it must be None here.
        wrapper._connection._error = None
        wrapper._publish_gate = _PublishGate(1 << 30)
        return Channel(raw_ch, wrapper), raw_ch, wrapper

    def _run_immediate_rpc(self, raw_method, *call_args, **call_kwargs):
        """Wire up wrapper/raw_method so the callback fires immediately."""
        ch, raw_ch, wrapper = self._make_channel()
        mock_frame = MagicMock()

        def execute(cb):
            cb()

        def fake_method(*args, **kwargs):
            kwargs['callback'](mock_frame)

        getattr(raw_ch, raw_method).side_effect = fake_method
        wrapper._schedule_unchecked.side_effect = execute
        return ch, raw_ch, wrapper, mock_frame

    def test_exchange_declare_returns_method_frame(self):
        ch, raw_ch, _w, frame = self._run_immediate_rpc('exchange_declare')
        result = ch.exchange_declare(exchange='ex', exchange_type='topic')
        self.assertIs(result, frame)
        raw_ch.exchange_declare.assert_called_once()
        kwargs = raw_ch.exchange_declare.call_args[1]
        self.assertEqual(kwargs['exchange'], 'ex')
        self.assertEqual(kwargs['exchange_type'], 'topic')

    def test_queue_bind_returns_method_frame(self):
        ch, raw_ch, _w, frame = self._run_immediate_rpc('queue_bind')
        result = ch.queue_bind(queue='q', exchange='ex', routing_key='rk')
        self.assertIs(result, frame)
        kwargs = raw_ch.queue_bind.call_args[1]
        self.assertEqual(kwargs['queue'], 'q')
        self.assertEqual(kwargs['exchange'], 'ex')
        self.assertEqual(kwargs['routing_key'], 'rk')

    def test_queue_unbind_returns_method_frame(self):
        ch, raw_ch, _w, frame = self._run_immediate_rpc('queue_unbind')
        result = ch.queue_unbind(queue='q', exchange='ex', routing_key='rk')
        self.assertIs(result, frame)
        kwargs = raw_ch.queue_unbind.call_args[1]
        self.assertEqual(kwargs['queue'], 'q')

    def test_queue_delete_returns_method_frame(self):
        ch, raw_ch, _w, frame = self._run_immediate_rpc('queue_delete')
        result = ch.queue_delete(queue='q', if_unused=True, if_empty=True)
        self.assertIs(result, frame)
        kwargs = raw_ch.queue_delete.call_args[1]
        self.assertTrue(kwargs['if_unused'])
        self.assertTrue(kwargs['if_empty'])

    def test_queue_purge_returns_method_frame(self):
        ch, raw_ch, _w, frame = self._run_immediate_rpc('queue_purge')
        result = ch.queue_purge(queue='q')
        self.assertIs(result, frame)
        self.assertEqual(raw_ch.queue_purge.call_args[1]['queue'], 'q')

    def test_exchange_bind_returns_method_frame(self):
        ch, raw_ch, _w, frame = self._run_immediate_rpc('exchange_bind')
        result = ch.exchange_bind(destination='d', source='s', routing_key='rk')
        self.assertIs(result, frame)
        kwargs = raw_ch.exchange_bind.call_args[1]
        self.assertEqual(kwargs['destination'], 'd')
        self.assertEqual(kwargs['source'], 's')

    def test_exchange_unbind_returns_method_frame(self):
        ch, _raw_ch, _w, frame = self._run_immediate_rpc('exchange_unbind')
        result = ch.exchange_unbind(destination='d',
                                    source='s',
                                    routing_key='rk')
        self.assertIs(result, frame)

    def test_exchange_delete_returns_method_frame(self):
        ch, raw_ch, _w, frame = self._run_immediate_rpc('exchange_delete')
        result = ch.exchange_delete(exchange='ex', if_unused=True)
        self.assertIs(result, frame)
        self.assertTrue(raw_ch.exchange_delete.call_args[1]['if_unused'])


class BlockingRPCErrorPathTests(unittest.TestCase):
    """
    Cover the two error paths inside Channel._blocking_rpc:

    * channel_method itself raises during _invoke (connection already
      torn down on the IOLoop thread).
    * channel close fires while the RPC is in flight, before the
      method's callback arrives.
    """

    def _make_channel(self):
        raw_ch = MagicMock()
        raw_ch.channel_number = 1
        raw_ch._marshal_publish.side_effect = _marshal_publish
        raw_ch.is_open = True
        raw_ch.is_closed = False
        wrapper = MagicMock()
        wrapper._closed_reason = None
        # A MagicMock would auto-create this as a Mock, which with_traceback()
        # rejects; the real attribute is None until a close reason is recorded.
        wrapper._closed_reason_tb = None
        wrapper._channel_waiters_lock = threading.Lock()
        wrapper._blocking_waiters = []
        # A healthy connection has no pending error; _submit_or_terminate
        # short-circuits when _error is set, so it must be None here.
        wrapper._connection._error = None
        wrapper._publish_gate = _PublishGate(1 << 30)
        return Channel(raw_ch, wrapper), raw_ch, wrapper

    def test_method_raise_propagates_to_caller(self):
        ch, raw_ch, wrapper = self._make_channel()
        boom = RuntimeError('connection torn down')
        raw_ch.queue_declare.side_effect = boom
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        with self.assertRaises(RuntimeError) as ctx:
            ch.queue_declare(queue='q', timeout=0.5)
        self.assertIs(ctx.exception, boom)

    def test_channel_close_during_rpc_propagates_reason(self):
        """Channel-close callback firing before _on_ok must surface the close reason to the blocked
        caller.
        """
        ch, raw_ch, wrapper = self._make_channel()
        reason = Exception('channel closed by broker')
        captured_close_cb = {}

        def capture_close_cb(cb):
            captured_close_cb['cb'] = cb

        raw_ch.add_on_close_callback.side_effect = capture_close_cb

        # queue_declare never fires its own callback; instead we fire the
        # close callback that was registered first.
        def fire_close(*_args, **_kwargs):
            captured_close_cb['cb'](raw_ch, reason)

        raw_ch.queue_declare.side_effect = fire_close
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        with self.assertRaises(Exception) as ctx:
            ch.queue_declare(queue='q', timeout=0.5)
        self.assertIs(ctx.exception, reason)

    def test_on_sent_error_does_not_mask_delivered_response(self):
        """An on_sent hook raising after channel_method already delivered its response must not turn
        a successful RPC into a raised error.
        """
        ch, raw_ch, wrapper = self._make_channel()
        ok = object()

        def deliver(*_args, callback, **_kwargs):
            callback(ok)  # broker response delivered synchronously

        raw_ch.queue_declare.side_effect = deliver
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        def boom():
            raise RuntimeError('hook failed after send')

        result = ch._blocking_rpc(
            'queue_declare',
            lambda callback: raw_ch.queue_declare(queue='q', callback=callback),
            0.5,
            on_sent=boom)
        self.assertIs(result, ok)

    def test_on_sent_error_surfaces_when_response_outstanding(self):
        """If on_sent raises before the response arrives, the error surfaces: the post-send state
        the caller needed was not established.
        """
        ch, raw_ch, wrapper = self._make_channel()

        def no_response(*_args, callback, **_kwargs):
            pass  # broker has not responded yet

        raw_ch.queue_declare.side_effect = no_response
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        boom = RuntimeError('hook failed before response')

        def raise_boom():
            raise boom

        with self.assertRaises(RuntimeError) as ctx:
            ch._blocking_rpc('queue_declare',
                             lambda callback: raw_ch.queue_declare(
                                 queue='q', callback=callback),
                             0.5,
                             on_sent=raise_boom)
        self.assertIs(ctx.exception, boom)


class BasicGetTests(unittest.TestCase):
    """Cover Channel.basic_get success, empty, error and channel-close paths."""

    def _make_channel(self):
        raw_ch = MagicMock()
        raw_ch.channel_number = 1
        raw_ch._marshal_publish.side_effect = _marshal_publish
        raw_ch.is_open = True
        raw_ch.is_closed = False
        wrapper = MagicMock()
        wrapper._closed_reason = None
        # A MagicMock would auto-create this as a Mock, which with_traceback()
        # rejects; the real attribute is None until a close reason is recorded.
        wrapper._closed_reason_tb = None
        wrapper._channel_waiters_lock = threading.Lock()
        wrapper._blocking_waiters = []
        # A healthy connection has no pending error; _submit_or_terminate
        # short-circuits when _error is set, so it must be None here.
        wrapper._connection._error = None
        wrapper._publish_gate = _PublishGate(1 << 30)
        return Channel(raw_ch, wrapper), raw_ch, wrapper

    def test_basic_get_returns_message_tuple(self):
        ch, raw_ch, wrapper = self._make_channel()

        def fire_get_ok(*_args, **kwargs):
            kwargs['callback'](raw_ch, 'method', 'props', b'body')

        raw_ch.basic_get.side_effect = fire_get_ok
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        method, properties, body = ch.basic_get(queue='q', timeout=0.5)
        self.assertEqual(method, 'method')
        self.assertEqual(properties, 'props')
        self.assertEqual(body, b'body')

    def test_basic_get_returns_none_tuple_on_empty(self):
        ch, raw_ch, wrapper = self._make_channel()
        captured_empty_cb = {}

        def capture_empty(empty_cb, replies, one_shot):
            captured_empty_cb['cb'] = empty_cb

        raw_ch.add_callback.side_effect = capture_empty

        # basic_get registers callbacks but Basic.GetEmpty fires instead of
        # the GetOk callback.
        def fire_empty(*_args, **_kwargs):
            captured_empty_cb['cb']('empty-frame')

        raw_ch.basic_get.side_effect = fire_empty
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        result = ch.basic_get(queue='q', timeout=0.5)
        self.assertEqual(result, (None, None, None))

    def test_basic_get_method_raise_propagates(self):
        ch, raw_ch, wrapper = self._make_channel()
        boom = RuntimeError('basic_get raised')
        raw_ch.basic_get.side_effect = boom
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        with self.assertRaises(RuntimeError) as ctx:
            ch.basic_get(queue='q', timeout=0.5)
        self.assertIs(ctx.exception, boom)

    def test_basic_get_channel_close_propagates_reason(self):
        ch, raw_ch, wrapper = self._make_channel()
        reason = Exception('channel closed mid-get')
        captured_close_cb = {}

        def capture_close_cb(cb):
            captured_close_cb['cb'] = cb

        raw_ch.add_on_close_callback.side_effect = capture_close_cb

        def fire_close(*_args, **_kwargs):
            captured_close_cb['cb'](raw_ch, reason)

        raw_ch.basic_get.side_effect = fire_close
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        with self.assertRaises(Exception) as ctx:
            ch.basic_get(queue='q', timeout=0.5)
        self.assertIs(ctx.exception, reason)


class PerRPCCallbackReleaseTests(unittest.TestCase):
    """
    Cover the release of the per-RPC channel callbacks.

    ``add_on_close_callback`` registers with ``one_shot=False`` and every RPC passes a distinct
    closure, so any callback left behind accumulates for the life of the channel and slows every
    later registration down.  A finished RPC has to take its own callbacks back out.
    """

    def _make_channel(self):
        raw_ch = MagicMock()
        raw_ch.channel_number = 1
        raw_ch._marshal_publish.side_effect = _marshal_publish
        raw_ch.is_open = True
        raw_ch.is_closed = False
        wrapper = MagicMock()
        wrapper._closed_reason = None
        # A MagicMock would auto-create this as a Mock, which with_traceback()
        # rejects; the real attribute is None until a close reason is recorded.
        wrapper._closed_reason_tb = None
        wrapper._channel_waiters_lock = threading.Lock()
        wrapper._blocking_waiters = []
        # A healthy connection has no pending error; _submit_or_terminate
        # short-circuits when _error is set, so it must be None here.
        wrapper._connection._error = None
        wrapper._publish_gate = _PublishGate(1 << 30)
        return Channel(raw_ch, wrapper), raw_ch, wrapper

    def test_blocking_rpc_removes_the_close_callback_it_registered(self):
        """A completed RPC must remove the exact close callback it added."""
        ch, raw_ch, wrapper = self._make_channel()

        def fire_ok(*_args, **kwargs):
            kwargs['callback']('Queue.DeclareOk')

        raw_ch.queue_declare.side_effect = fire_ok
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        ch.queue_declare(queue='q', timeout=0.5)

        registered = raw_ch.add_on_close_callback.call_args[0][0]
        raw_ch.remove_on_close_callback.assert_called_once_with(registered)

    def test_blocking_rpc_removes_the_close_callback_after_a_timeout(self):
        """A timed-out RPC must clean up too, or a flaky broker leaks one per call."""
        ch, raw_ch, wrapper = self._make_channel()
        # Never fire the ok callback, so the wait times out.
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        with self.assertRaises(TimeoutError):
            ch.queue_declare(queue='q', timeout=0.01)

        registered = raw_ch.add_on_close_callback.call_args[0][0]
        raw_ch.remove_on_close_callback.assert_called_once_with(registered)

    def test_basic_get_removes_both_of_its_callbacks(self):
        """
        basic_get must drop its close callback and its Basic.GetEmpty one-shot.

        A one-shot is only consumed if it fires, so a get that returns a message leaves its
        Basic.GetEmpty callback registered unless it is removed explicitly.
        """
        ch, raw_ch, wrapper = self._make_channel()

        def fire_get_ok(*_args, **kwargs):
            kwargs['callback'](raw_ch, 'method', 'props', b'body')

        raw_ch.basic_get.side_effect = fire_get_ok
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        ch.basic_get(queue='q', timeout=0.5)

        registered_close = raw_ch.add_on_close_callback.call_args[0][0]
        raw_ch.remove_on_close_callback.assert_called_once_with(
            registered_close)
        registered_empty = raw_ch.add_callback.call_args[0][0]
        raw_ch.remove_callback.assert_called_once_with(registered_empty,
                                                       [spec.Basic.GetEmpty])

    def test_release_is_scheduled_rather_than_run_inline(self):
        """Removal must go through the IOLoop, which owns the channel's callback stack."""
        ch, raw_ch, wrapper = self._make_channel()
        scheduled = []

        def fire_ok(*_args, **kwargs):
            kwargs['callback']('Queue.DeclareOk')

        raw_ch.queue_declare.side_effect = fire_ok

        def capture(cb):
            scheduled.append(cb)
            # Only run the RPC itself; leave the cleanup queued.
            if len(scheduled) == 1:
                cb()

        wrapper._schedule_unchecked.side_effect = capture

        ch.queue_declare(queue='q', timeout=0.5)

        # The cleanup was handed to the IOLoop, not executed on this thread.
        self.assertEqual(len(scheduled), 2)
        raw_ch.remove_on_close_callback.assert_not_called()
        scheduled[1]()
        raw_ch.remove_on_close_callback.assert_called_once()


class ChannelCloseErrorPathTests(unittest.TestCase):
    """Cover error branches inside Channel.close()."""

    def _make_channel(self):
        raw_ch = MagicMock()
        raw_ch.channel_number = 1
        raw_ch._marshal_publish.side_effect = _marshal_publish
        raw_ch.is_open = True
        raw_ch.is_closed = False
        raw_ch.is_closing = False
        wrapper = MagicMock()
        wrapper._closed_reason = None
        # A MagicMock would auto-create this as a Mock, which with_traceback()
        # rejects; the real attribute is None until a close reason is recorded.
        wrapper._closed_reason_tb = None
        wrapper._channel_waiters_lock = threading.Lock()
        wrapper._blocking_waiters = []
        # A healthy connection has no pending error; _submit_or_terminate
        # short-circuits when _error is set, so it must be None here.
        wrapper._connection._error = None
        wrapper._publish_gate = _PublishGate(1 << 30)
        return Channel(raw_ch, wrapper), raw_ch, wrapper

    def test_close_propagates_broker_initiated_close_reason(self):
        ch, raw_ch, wrapper = self._make_channel()
        reason = Exception('broker closed channel during our close')
        captured_close_cb = {}

        def capture_close_cb(cb):
            captured_close_cb['cb'] = cb

        raw_ch.add_on_close_callback.side_effect = capture_close_cb

        def fire_close(*_args, **_kwargs):
            captured_close_cb['cb'](raw_ch, reason)

        raw_ch.close.side_effect = fire_close
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        with self.assertRaises(Exception) as ctx:
            ch.close(timeout=0.5)
        self.assertIs(ctx.exception, reason)

    def test_close_method_raise_propagates(self):
        ch, raw_ch, wrapper = self._make_channel()
        boom = RuntimeError('close raised')
        raw_ch.close.side_effect = boom
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()

        with self.assertRaises(RuntimeError) as ctx:
            ch.close(timeout=0.5)
        self.assertIs(ctx.exception, boom)

    def test_close_cancels_the_consumers_the_channel_reports(self):
        """
        Every live consumer must be cancelled, before the close is sent.

        Without this the broker keeps dispatching while the pool drains, so the drain cannot be
        complete and `auto_ack` deliveries arriving behind it are lost (#1763). The tags come from
        the underlying channel rather than a registry of our own, so a consumer the broker already
        cancelled is gone from them and is not cancelled again.
        """
        from pika.exceptions import ChannelClosedByClient
        ch, raw_ch, wrapper = self._make_channel()
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()
        raw_ch._consumers = {'ctag-a': None, 'ctag-b': None}
        raw_ch._cancelled = set()
        order = []

        def answer_cancel(**kw):
            order.append(('cancel', kw['consumer_tag']))
            # A real basic_cancel records the tag before sending the frame, and
            # the wrapper checks that to tell a sent cancel from a no-op one.
            raw_ch._cancelled.add(kw['consumer_tag'])
            # And drops it from _consumers on Basic.CancelOk, which close() waits for.
            raw_ch._consumers.pop(kw['consumer_tag'])
            kw['callback'](_cancel_ok(kw['consumer_tag']))

        raw_ch.basic_cancel.side_effect = answer_cancel
        captured = {}
        raw_ch.add_on_close_callback.side_effect = lambda cb: captured.update(
            cb=cb)

        def on_close(**_kw):
            order.append(('close', None))
            captured['cb'](raw_ch, ChannelClosedByClient(200, 'ok'))

        raw_ch.close.side_effect = on_close

        # Record what had happened when the close asked the pool to drain. A
        # queued callback cannot show it: the worker may run it before close().
        drain = ch._consumer_work_pool.drain

        def recording_drain(*args, **kwargs):
            order.append(('drained', raw_ch.basic_cancel.called))
            return drain(*args, **kwargs)

        ch._consumer_work_pool.drain = recording_drain

        ch.close(timeout=5)

        self.assertEqual(
            order, [('cancel', 'ctag-a'), ('cancel', 'ctag-b'),
                    ('drained', True), ('close', None)],
            'the phases did not run in the order cancel, drain, close')

    def test_close_skips_consumers_that_are_already_cancelling(self):
        """
        A cancel already in flight must not be reissued.

        A tag still in `_cancelled` may be a nowait cancel's retained one, which no reply removes
        from `_consumers`, so the sweep would wait on it until its budget ran out.
        """
        ch, raw_ch, wrapper = self._make_channel()
        _wire_cancel(wrapper,
                     raw_ch, {
                         'live': None,
                         'already-cancelling': None
                     },
                     cancelled={'already-cancelling'})

        ch._cancel_consumers(deadline=time.monotonic() + 10)

        self.assertEqual(
            raw_ch.cancels_asked, ['live'],
            'a consumer that was already cancelling was cancelled again')

    def test_cancel_waits_for_the_reply_within_the_budget(self):
        """
        Cancelling waits for the confirmation, and is not capped below the broker's pace.

        The reply cannot arrive until the IOLoop has submitted the backlog, which takes as long as
        the worker needs to consume it, so any cap short enough to catch a lost reply also abandons
        a live cancel, and abandoning one leaves the broker dispatching into a pool about to close.
        """
        ch, raw_ch, wrapper = self._make_channel()
        _wire_cancel(wrapper, raw_ch, {'ctag': None}, answer=False)
        threading.Timer(0.4, lambda: raw_ch.complete('ctag')).start()

        started = time.monotonic()
        ch._cancel_consumers(deadline=time.monotonic() + 30)
        elapsed = time.monotonic() - started

        self.assertGreater(
            elapsed, 0.3,
            'the cancel returned before its confirmation, so the broker may '
            'still be dispatching when the drain starts')
        self.assertLess(
            elapsed, 5,
            f'the cancel took {elapsed:.1f}s after its reply arrived at 0.4s')

    def test_a_foreign_cancel_ok_does_not_end_the_wait(self):
        """
        Another consumer's confirmation must not satisfy this sweep.

        Completion is read from the channel's own consumer map, which only this sweep's tags can
        clear.
        """
        ch, raw_ch, wrapper = self._make_channel()
        _wire_cancel(wrapper, raw_ch, {'mine': None}, answer=False)

        def answer():
            # A user cancel on another thread completes first.
            raw_ch.complete('someone-elses')
            time.sleep(0.3)
            raw_ch.complete('mine')

        threading.Timer(0.1, answer).start()
        started = time.monotonic()
        ch._cancel_consumers(deadline=time.monotonic() + 10)
        elapsed = time.monotonic() - started

        self.assertGreater(
            elapsed, 0.35,
            f"the wait ended after {elapsed:.2f}s, on another consumer's "
            f"confirmation rather than its own")
        self.assertLess(
            elapsed, 5,
            f'the wait took {elapsed:.1f}s though its own confirmation '
            f'arrived at 0.4s, so it is not reading completion correctly')

    def test_cancel_gives_up_when_the_ioloop_thread_dies(self):
        """
        A cancel must stop waiting once nothing can deliver its confirmation.

        The confirmations are processed on the IOLoop thread, so a `BaseException` that kills it
        leaves a wait the budget alone would never end under `close(timeout=None)`.
        """
        ch, raw_ch, wrapper = self._make_channel()
        _wire_cancel(wrapper, raw_ch, {'ctag': None}, answer=False)
        wrapper._ioloop_thread.is_alive.return_value = False

        finished = threading.Event()
        threading.Thread(target=lambda:
                         (ch._cancel_consumers(deadline=None), finished.set()),
                         daemon=True).start()
        started = time.monotonic()
        returned = finished.wait(timeout=10)

        self.assertTrue(
            returned,
            f'still waiting after {time.monotonic() - started:.1f}s for a '
            f'confirmation from a dead IOLoop thread, so close(timeout=None) '
            f'hangs')

    def test_cancel_that_sends_no_frame_is_not_waited_for(self):
        """A cancel the channel returns from without sending must not be waited on."""
        ch, raw_ch, wrapper = self._make_channel()
        _wire_cancel(wrapper, raw_ch, {'ctag': None}, sends=False)

        started = time.monotonic()
        ch._cancel_consumers(deadline=time.monotonic() + 30)
        elapsed = time.monotonic() - started

        self.assertLess(
            elapsed, 2,
            f'waited {elapsed:.1f}s on a cancel that was never sent, so '
            f'close(timeout=None) would hang')

    def test_close_does_not_spend_the_budget_twice_on_the_pool(self):
        """
        The pool shutdown gets what is left, not a fresh *timeout*.

        A wedged delivery callback is what makes the difference visible: with its own budget the
        shutdown waits again after the close has already used the caller's.
        """
        ch, raw_ch, wrapper = self._make_channel()
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()
        raw_ch._cancelled = set()
        release = threading.Event()
        self.addCleanup(release.set)
        started_cb = threading.Event()

        def wedged():
            started_cb.set()
            release.wait(timeout=10)

        ch._consumer_work_pool.submit(wedged)
        self.assertTrue(started_cb.wait(timeout=5))

        started = time.monotonic()
        ch.close(timeout=1)
        elapsed = time.monotonic() - started

        self.assertLess(
            elapsed, 1.0 + _CLOSE_HANDSHAKE_FLOOR + 0.5,
            f'close(timeout=1) took {elapsed:.2f}s, so the pool shutdown was '
            f'handed a second full budget')

    def test_close_shares_one_budget_across_its_phases(self):
        """
        A close must return within its timeout even when the quiesce consumes most of it.

        The phases each take what the previous one left; handing any of them the full *timeout*
        again makes the call wait a multiple of what the caller asked for.
        """
        ch, _raw_ch, wrapper = self._make_channel()
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()
        original = ch._quiesce

        def slow_quiesce(deadline):
            time.sleep(0.6)
            original(deadline)

        ch._quiesce = slow_quiesce
        # raw_ch.close never fires its close callback, so the wait for
        # Channel.CloseOk runs until the budget is gone.
        started = time.monotonic()
        ch.close(timeout=1)
        elapsed = time.monotonic() - started

        # The budget plus the close handshake's floor, and no more: handing a
        # phase the full timeout again would double it.
        self.assertLess(
            elapsed, 1.0 + _CLOSE_HANDSHAKE_FLOOR + 0.5,
            f'close(timeout=1) took {elapsed:.2f}s, so a phase was handed the '
            f'full timeout instead of the remaining budget')

    def test_close_runs_queued_callbacks_while_the_channel_is_still_open(self):
        """
        A queued delivery callback must run before the channel close is sent.

        The acknowledgement a delivery callback issues needs a live channel, so draining after the
        close is what #1763 measured: the callbacks run, the acks are refused and the broker
        redelivers work that was already done.  Asserting what each callback *observed* rather than
        that a drain happened first is what makes this catch a reordering.
        """
        from pika.exceptions import ChannelClosedByClient
        ch, raw_ch, wrapper = self._make_channel()
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()
        captured = {}
        raw_ch.add_on_close_callback.side_effect = lambda cb: captured.update(
            cb=cb)
        # Complete the close rather than letting the call wait out its budget.
        raw_ch.close.side_effect = lambda **_kw: captured['cb'](
            raw_ch, ChannelClosedByClient(200, 'ok'))
        observed = []

        def queued_callback():
            observed.append(raw_ch.close.called)

        for _ in range(3):
            ch._consumer_work_pool.submit(queued_callback)

        ch.close(timeout=5)

        self.assertEqual(
            len(observed), 3,
            'the queued callbacks never ran, so this test did '
            'not exercise the drain at all')
        self.assertEqual(
            observed, [False, False, False],
            'a queued callback ran after Channel.Close was sent, so its '
            'acknowledgement could not have reached the broker')


class CallbackRegistrationFailureTests(unittest.TestCase):
    """Cover the LOGGER.warning branches when raw-channel registration methods raise."""

    def _make_channel(self):
        raw_ch = MagicMock()
        raw_ch.channel_number = 1
        raw_ch._marshal_publish.side_effect = _marshal_publish
        raw_ch.is_open = True
        raw_ch.is_closed = False
        wrapper = MagicMock()
        wrapper._closed_reason = None
        # A MagicMock would auto-create this as a Mock, which with_traceback()
        # rejects; the real attribute is None until a close reason is recorded.
        wrapper._closed_reason_tb = None
        wrapper._channel_waiters_lock = threading.Lock()
        wrapper._blocking_waiters = []
        # A healthy connection has no pending error; _submit_or_terminate
        # short-circuits when _error is set, so it must be None here.
        wrapper._connection._error = None
        wrapper._publish_gate = _PublishGate(1 << 30)
        return Channel(raw_ch, wrapper), raw_ch, wrapper

    def test_add_on_cancel_callback_logs_when_raw_register_raises(self):
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.add_on_cancel_callback.side_effect = RuntimeError('boom')
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()
        with patch(
                'pika.adapters.thread_safe_connection.LOGGER') as mock_logger:
            ch.add_on_cancel_callback(MagicMock())
        mock_logger.warning.assert_called_once()
        self.assertIn('add_on_cancel_callback failed',
                      mock_logger.warning.call_args[0][0])

    def test_add_on_return_callback_logs_when_raw_register_raises(self):
        ch, raw_ch, wrapper = self._make_channel()
        raw_ch.add_on_return_callback.side_effect = RuntimeError('boom')
        wrapper._schedule_unchecked.side_effect = lambda cb: cb()
        with patch(
                'pika.adapters.thread_safe_connection.LOGGER') as mock_logger:
            ch.add_on_return_callback(MagicMock())
        mock_logger.warning.assert_called_once()
        self.assertIn('add_on_return_callback failed',
                      mock_logger.warning.call_args[0][0])

    def test_publisher_confirm_drops_when_pool_shut_down(self):
        """The wrapped ack/nack callback logs and drops if the consumer pool has been shut down by
        the time the broker delivers the confirm.
        """
        ch, raw_ch, _wrapper = self._make_channel()
        # Capture the wrapped callback by short-circuiting _blocking_rpc.
        captured = {}

        def fake_blocking_rpc(method_name, send, timeout, **kwargs):
            send(MagicMock())
            captured['wrapped'] = raw_ch.confirm_delivery.call_args[1][
                'ack_nack_callback']
            return MagicMock()

        with patch.object(ch, '_blocking_rpc', side_effect=fake_blocking_rpc):
            ch.confirm_delivery(MagicMock())

        # Force the work pool to RuntimeError on submit.
        ch._consumer_work_pool = MagicMock()
        ch._consumer_work_pool.submit.side_effect = RuntimeError(
            'pool shut down')

        with patch(
                'pika.adapters.thread_safe_connection.LOGGER') as mock_logger:
            captured['wrapped'](MagicMock())
        mock_logger.debug.assert_called_once()
        self.assertIn('Publisher confirm dropped',
                      mock_logger.debug.call_args[0][0])


class _ConnectionHarness:
    """
    Builds a `Connection` over a mocked `SelectConnection`, two ways.

    The difference is whether the IOLoop thread is still inside `start()`, which decides whether the
    connection has pools that accept work. Five near-copies of this used to disagree about that, and
    a reader could not tell which one a test inherited (#1765).
    """

    def _make_connection(self,
                         on_open_error_callback=None,
                         on_close_callback=None):
        """
        Construct a Connection with a mocked SelectConnection.

        The mock fires on_open_callback at once so ``__init__`` unblocks, then holds
        ``ioloop.start()`` open so the connection stays open: an IOLoop thread that has returned
        from ``start()`` has already run the tail that shuts every pool down. Cleanup releases it.
        """
        running = threading.Event()
        with patch('pika.adapters.thread_safe_connection.SelectConnection'
                  ) as MockSelectConn:
            mock_conn = MagicMock()
            mock_ioloop = MagicMock()
            mock_conn.ioloop = mock_ioloop
            mock_conn.is_open = True
            mock_conn.is_closed = False
            mock_conn.is_closing = False
            # A healthy connection has no pending error; _submit_or_terminate
            # short-circuits when _error is set, so it must be None here.
            mock_conn._error = None

            # Capture the on_open_callback passed to SelectConnection
            # and call it immediately so _connected_event gets set.
            def fake_init(parameters, on_open_callback, on_open_error_callback,
                          on_close_callback):
                on_open_callback(mock_conn)
                return mock_conn

            MockSelectConn.side_effect = fake_init
            MockSelectConn.return_value = mock_conn
            mock_ioloop.start.side_effect = (lambda: running.wait(timeout=30))

            conn = Connection(
                parameters='params',
                on_open_error_callback=on_open_error_callback,
                on_close_callback=on_close_callback,
            )
        # The loop is held open rather than allowed to return at once: a
        # connection whose IOLoop thread has exited has had its pools shut
        # down by `_run_ioloop`'s tail, so tests cannot submit to the pools
        # the connection actually built.
        ioloop_thread = conn._ioloop_thread

        def _release_ioloop():
            # Bound the join here: the tail joins pools with `timeout=None`, so
            # a worker a test leaves wedged would leak and fail whichever later
            # test scans for stray IOLoop threads instead of this one.
            with conn._channel_waiters_lock:
                # `getattr`, because a test may put a stub in `_channels` that
                # carries only the attributes that test needs.
                pools = [
                    pool for pool in (getattr(ch, '_consumer_work_pool', None)
                                      for ch in conn._channels)
                    if pool is not None
                ]
            pools.append(conn._connection_work_pool)
            for pool in pools:
                pool.shutdown(wait=False)
            for pool in pools:
                pool.shutdown(wait=True, timeout=5)
            running.set()
            ioloop_thread.join(timeout=10)
            self.assertFalse(
                ioloop_thread.is_alive(),
                f'{ioloop_thread.name} outlived its test; a later test that '
                f'scans for stray IOLoop threads would be blamed for it')

        self.addCleanup(_release_ioloop)
        return conn, mock_conn, mock_ioloop

    def _make_exited_connection(self):
        """
        A connection whose IOLoop thread has already returned from `start()`.

        `_run_ioloop`'s tail has therefore shut every pool down, so this one cannot accept submitted
        work. Use `_make_connection` when the test needs a usable pool (#1765).
        """
        with patch('pika.adapters.thread_safe_connection.SelectConnection'
                  ) as MockSelectConn:
            mock_conn = MagicMock()
            mock_ioloop = MagicMock()
            mock_conn.ioloop = mock_ioloop
            mock_conn.is_open = True
            mock_conn.is_closed = False
            mock_conn.is_closing = False
            # A healthy connection has no pending error; _submit_or_terminate
            # short-circuits when _error is set, so it must be None here.
            mock_conn._error = None

            def fake_init(parameters, on_open_callback, on_open_error_callback,
                          on_close_callback):
                on_open_callback(mock_conn)
                return mock_conn

            MockSelectConn.side_effect = fake_init
            MockSelectConn.return_value = mock_conn

            conn = Connection(parameters='params')
            conn._ioloop_thread.join(timeout=1)
        return conn, mock_conn, mock_ioloop


class ConsumerPoolConnectionIntegrationTests(_ConnectionHarness,
                                             unittest.TestCase):
    """Tests for connection-level consumer pool lifecycle management."""

    def test_connection_tracks_channels(self):
        conn, mock_conn, mock_ioloop = self._make_exited_connection()

        def execute_scheduled(cb):
            mock_raw_ch = MagicMock()
            mock_conn.channel.side_effect = lambda on_open_callback: on_open_callback(
                mock_raw_ch)
            cb()

        mock_ioloop.add_callback_threadsafe.side_effect = execute_scheduled

        ch = conn.channel()
        self.assertIn(ch, conn._channels)

    def test_channel_close_drops_it_from_connection_tracking(self):
        """
        A closed channel must not stay on _channels.

        The list exists only so the shutdown sweep can reach every live pool, and a channel whose
        pool is shut down has nothing left to drain.  Left append-only, a connection with channel
        churn retains every Channel it ever opened, along with that channel's work pool, raw channel
        and per-RPC callbacks.
        """
        conn, mock_conn, mock_ioloop = self._make_exited_connection()

        def execute_scheduled(cb):
            mock_raw_ch = MagicMock()
            mock_conn.channel.side_effect = lambda on_open_callback: on_open_callback(
                mock_raw_ch)
            cb()

        mock_ioloop.add_callback_threadsafe.side_effect = execute_scheduled

        for _ in range(5):
            ch = conn.channel()
            self.assertIn(ch, conn._channels)
            ch.close()
            self.assertNotIn(ch, conn._channels)
        self.assertEqual(conn._channels, [])

    def test_shutdown_sweep_drops_every_channel_from_tracking(self):
        """
        The connection-wide sweep leaves the tracking list empty.

        Mutating the list from _shutdown_pool is safe during the sweep because
        _shutdown_all_consumer_pools snapshots it under the lock before iterating.
        """
        conn, _mock_conn, _mock_ioloop = self._make_exited_connection()

        channels = [Channel(MagicMock(), conn) for _ in range(3)]
        with conn._channel_waiters_lock:
            conn._channels.extend(channels)

        conn._shutdown_all_consumer_pools()

        self.assertTrue(all(ch._pool_shutdown for ch in channels))
        self.assertEqual(conn._channels, [])

    def test_channel_open_registers_broker_close_hook(self):
        """
        Opening a channel registers the broker-close hook on the raw channel.

        The hook is what drops a broker-closed channel from tracking, so a channel that opened
        without it would leak until connection teardown.
        """
        conn, mock_conn, mock_ioloop = self._make_exited_connection()

        def execute_scheduled(cb):
            mock_raw_ch = MagicMock()
            mock_conn.channel.side_effect = lambda on_open_callback: on_open_callback(
                mock_raw_ch)
            cb()

        mock_ioloop.add_callback_threadsafe.side_effect = execute_scheduled

        ch = conn.channel()
        ch._channel.add_on_close_callback.assert_called_once_with(
            ch._on_broker_close)

    def test_broker_close_drops_channel_without_joining(self):
        """
        A broker-initiated close drops the channel from tracking and signals the pool to drain
        without joining.

        The hook runs on the IOLoop thread, where joining a worker that is mid delivery-callback
        would deadlock, so it must use shutdown(wait=False) rather than _shutdown_pool's join.
        """
        from pika.exceptions import ChannelClosedByBroker
        conn, _mock_conn, _mock_ioloop = self._make_exited_connection()
        ch = Channel(MagicMock(), conn)
        ch._consumer_work_pool = MagicMock()
        with conn._channel_waiters_lock:
            conn._channels.append(ch)

        ch._on_broker_close(ch._channel,
                            ChannelClosedByBroker(320, 'connection closed'))

        self.assertNotIn(ch, conn._channels)
        self.assertTrue(ch._pool_shutdown)
        ch._consumer_work_pool.shutdown.assert_called_once_with(wait=False)

    def test_client_close_reason_left_to_shutdown_pool(self):
        """
        A client-initiated close is ignored by the hook.

        close() drives the removal and the worker join itself via _shutdown_pool, so the hook must
        not pre-empt it: the channel stays tracked and the pool untouched until then.
        """
        from pika.exceptions import ChannelClosedByClient
        conn, _mock_conn, _mock_ioloop = self._make_exited_connection()
        ch = Channel(MagicMock(), conn)
        ch._consumer_work_pool = MagicMock()
        with conn._channel_waiters_lock:
            conn._channels.append(ch)

        ch._on_broker_close(ch._channel,
                            ChannelClosedByClient(200, 'Normal shutdown'))

        self.assertIn(ch, conn._channels)
        self.assertFalse(ch._pool_shutdown)
        ch._consumer_work_pool.shutdown.assert_not_called()

    def test_connection_close_shuts_down_channel_pools(self):
        """Pool shutdown happens after ioloop.start() returns, not inside _on_connection_closed
        (which runs on the IOLoop thread).
        """
        conn, mock_conn, mock_ioloop = self._make_exited_connection()

        def execute_scheduled(cb):
            mock_raw_ch = MagicMock()
            mock_conn.channel.side_effect = lambda on_open_callback: on_open_callback(
                mock_raw_ch)
            cb()

        mock_ioloop.add_callback_threadsafe.side_effect = execute_scheduled

        ch = conn.channel()

        # _on_connection_closed wakes waiters but does NOT shut down pools
        conn._on_connection_closed(mock_conn, Exception('gone'))
        self.assertFalse(ch._pool_shutdown)

        # Pool shutdown happens when _run_ioloop calls it after ioloop.start()
        # returns. Simulate that by calling it directly.
        conn._shutdown_all_consumer_pools()
        self.assertTrue(ch._pool_shutdown)

    def test_bounded_sweep_signals_all_pools_before_joining_any(self):
        """
        The bounded sweep must signal every pool before it blocks joining the first.

        Otherwise a wedged early channel's blocking join runs while later
        channels have not been told to drain, so their workers only start
        draining after the budget is already spent.  The invariant checked here
        is order-based and deterministic: when the first (wedged) channel's
        blocking join begins, every other channel's pool flag is already set.
        """
        conn, _mock_conn, _mock_ioloop = self._make_exited_connection()

        wedged = Channel(MagicMock(), conn)
        healthy = Channel(MagicMock(), conn)
        with conn._channel_waiters_lock:
            conn._channels.extend([wedged, healthy])

        release = threading.Event()
        started = threading.Event()
        self.addCleanup(release.set)

        def block():
            started.set()
            release.wait(timeout=5)

        # Wedge the first channel's worker so its blocking join stalls.
        wedged._consumer_work_pool.submit(block)
        self.assertTrue(started.wait(timeout=5))

        # Record the healthy pool's flag state at the moment the wedged pool's
        # blocking join (wait=True) begins.  With the up-front signal sweep it
        # is already set; without it the healthy pool is still unsignalled.
        real_shutdown = wedged._consumer_work_pool.shutdown
        healthy_flag_at_wedged_join = []

        def recording_shutdown(*args, **kwargs):
            if kwargs.get('wait'):
                healthy_flag_at_wedged_join.append(
                    healthy._consumer_work_pool._shutdown)
            return real_shutdown(*args, **kwargs)

        with patch.object(wedged._consumer_work_pool,
                          'shutdown',
                          side_effect=recording_shutdown):
            conn._shutdown_all_consumer_pools(timeout=0.2)

        self.assertEqual(healthy_flag_at_wedged_join, [True])
        self.assertTrue(healthy._pool_shutdown)
        self.assertTrue(wedged._pool_shutdown)

    def test_concurrent_channel_close_runs_shutdown_once(self):
        """Two concurrent close() calls must not both run the pool join."""
        conn, _mock_conn, _mock_ioloop = self._make_exited_connection()
        ch = Channel(MagicMock(), conn)

        calls = []
        real_shutdown = ch._consumer_work_pool.shutdown

        def counting_shutdown(*args, **kwargs):
            calls.append(1)
            return real_shutdown(*args, **kwargs)

        with patch.object(ch._consumer_work_pool,
                          'shutdown',
                          side_effect=counting_shutdown):
            barrier = threading.Barrier(2)

            def do_shutdown():
                barrier.wait(timeout=5)
                ch._shutdown_pool()

            threads = [
                threading.Thread(target=do_shutdown, daemon=True)
                for _ in range(2)
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=5)

        self.assertTrue(ch._pool_shutdown)
        self.assertEqual(len(calls), 1)

    def test_ioloop_crash_shuts_down_channel_pools(self):
        """If the IOLoop crashes, all channel pools must be shut down."""
        crash = RuntimeError('IOLoop crash')
        gate = threading.Event()

        with patch('pika.adapters.thread_safe_connection.SelectConnection'
                  ) as MockSelectConn:
            mock_conn = MagicMock()
            mock_ioloop = MagicMock()
            mock_conn.ioloop = mock_ioloop
            mock_conn.is_open = True
            mock_conn.is_closed = False

            def fake_init(parameters, on_open_callback, on_open_error_callback,
                          on_close_callback):
                on_open_callback(mock_conn)
                return mock_conn

            MockSelectConn.side_effect = fake_init
            MockSelectConn.return_value = mock_conn

            def ioloop_start():
                gate.wait(timeout=5)
                raise crash

            mock_ioloop.start.side_effect = ioloop_start
            conn = Connection(parameters='params')

        # Manually add a channel to the tracking list
        ch = Channel(MagicMock(), conn)
        with conn._channel_waiters_lock:
            conn._channels.append(ch)

        # Trigger the IOLoop crash
        gate.set()
        conn._ioloop_thread.join(timeout=2)

        self.assertTrue(ch._pool_shutdown)

    def test_force_stop_shuts_down_channel_pools(self):
        """Force-stop path in close() must shut down channel pools."""
        conn, _mock_conn, _mock_ioloop = self._make_exited_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = True

        ch = Channel(MagicMock(), conn)
        with conn._channel_waiters_lock:
            conn._channels.append(ch)

        conn.close(timeout=0.1)

        self.assertTrue(ch._pool_shutdown)

    def test_force_stop_with_none_timeout_shuts_down_pools(self):
        """Force-stop path with timeout=None must drain pools with an unbounded budget."""
        conn, _mock_conn, mock_ioloop = self._make_exited_connection()
        # Run scheduled callbacks inline: the close asks the IOLoop thread which
        # consumers are live, and a mock that silently drops that would make the
        # test wait out the whole answer timeout instead.
        mock_ioloop.add_callback_threadsafe.side_effect = lambda cb: cb()
        # First join returns with the thread still alive to enter the force
        # path; after force-stop the second join sees it exited.
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.side_effect = [True, False]

        ch = Channel(MagicMock(), conn)
        with conn._channel_waiters_lock:
            conn._channels.append(ch)

        conn.close(timeout=None)

        self.assertTrue(ch._pool_shutdown)
        self.assertTrue(conn._connection_pool_shutdown)

    def test_shutdown_connection_pool_warns_when_worker_wedged(self):
        """A wedged connection-event worker must be abandoned (not hang) with a warning logged."""
        conn, _mock_conn, _mock_ioloop = self._make_exited_connection()
        # _make_exited_connection runs the IOLoop tail, which already shut the
        # connection pool down.  Replace it with a fresh pool wedged in a
        # never-releasing callback and reset the guard so the shutdown runs.
        release = threading.Event()
        started = threading.Event()

        def block():
            started.set()
            release.wait(timeout=5)

        pool = _BoundedWorkPool(maxsize=10,
                                put_timeout=DEFAULT_WORK_QUEUE_PUT_TIMEOUT,
                                thread_name='test-conn-pool',
                                owner=conn)
        conn._connection_work_pool = pool
        conn._connection_pool_shutdown = False

        try:
            pool.submit(block)
            self.assertTrue(started.wait(timeout=5))

            done = threading.Event()

            def do_shutdown():
                with patch('pika.adapters.thread_safe_connection.LOGGER'
                          ) as mock_logger:
                    conn._shutdown_connection_pool(timeout=0.1)
                    self.warned = mock_logger.warning.called
                done.set()

            shutter = threading.Thread(target=do_shutdown, daemon=True)
            shutter.start()
            self.assertTrue(
                done.wait(timeout=5),
                '_shutdown_connection_pool hung on a wedged worker')
            shutter.join(timeout=5)
            self.assertTrue(conn._connection_pool_shutdown)
            self.assertTrue(self.warned,
                            'expected a warning when abandoning the worker')
        finally:
            release.set()
            pool.shutdown(wait=True, timeout=5)

    def test_init_raises_timeout_error(self):
        """Constructor must raise TimeoutError if connection is not established within the specified
        timeout.
        """
        with patch('pika.adapters.thread_safe_connection.SelectConnection'
                  ) as MockSelectConn:
            mock_conn = MagicMock()
            mock_ioloop = MagicMock()
            mock_conn.ioloop = mock_ioloop

            def fake_init(parameters, on_open_callback, on_open_error_callback,
                          on_close_callback):
                # Never call on_open_callback - simulates stalled handshake
                return mock_conn

            MockSelectConn.side_effect = fake_init
            MockSelectConn.return_value = mock_conn
            mock_ioloop.start = MagicMock()  # IOLoop does nothing

            with self.assertRaises(TimeoutError) as ctx:
                Connection(parameters='params', timeout=0.05)

            self.assertIn('timed out', str(ctx.exception))
            mock_ioloop.add_callback_threadsafe.assert_called()

    def test_init_failure_shuts_down_connection_pool(self):
        """
        If SelectConnection construction raises, the connection-event pool must be shut down before
        __init__ propagates the exception.

        Otherwise its worker thread leaks for the lifetime of the process.
        """
        boom = RuntimeError('boom')
        with patch('pika.adapters.thread_safe_connection.SelectConnection',
                   side_effect=boom):
            captured = []

            # Capture the pool reference before __init__ raises so we can
            # assert it shut down.  We patch _BoundedWorkPool to record
            # the instance that __init__ created.
            def capturing_pool(*a, **kw):
                inst = _BoundedWorkPool(*a, **kw)
                captured.append(inst)
                return inst

            with patch('pika.adapters.thread_safe_connection._BoundedWorkPool',
                       side_effect=capturing_pool), self.assertRaises(
                           RuntimeError) as ctx:
                Connection(parameters='params')
            self.assertIs(ctx.exception, boom)
            self.assertEqual(len(captured), 1)
            # The captured pool must be shut down.  shutdown(wait=True)
            # will be a no-op if already shut down, but submit() raises
            # RuntimeError on a shut-down pool; use that as the probe.
            with self.assertRaises(RuntimeError):
                captured[0].submit(lambda: None)

    def test_init_timeout_joins_ioloop_thread(self):
        """When __init__ raises TimeoutError it must wait for the IOLoop thread to exit so
        consumer/connection pools are shut down.
        """
        with patch('pika.adapters.thread_safe_connection.SelectConnection'
                  ) as MockSelectConn:
            mock_conn = MagicMock()
            mock_ioloop = MagicMock()
            mock_conn.ioloop = mock_ioloop
            stop_event = threading.Event()
            created = []

            def slow_start():
                # Block until __init__'s post-timeout stop callback signals us,
                # then exit so _run_ioloop's cleanup tail runs.
                stop_event.wait(timeout=10)

            def stop_signal(_cb):
                # The post-timeout add_callback_threadsafe(stop) lands here.
                stop_event.set()

            mock_ioloop.start = slow_start
            mock_ioloop.add_callback_threadsafe.side_effect = stop_signal

            def fake_init(parameters, on_open_callback, on_open_error_callback,
                          on_close_callback):
                # The connect wait expires at once, so the join gets the full
                # 10 s rather than the 0.05 s it raced on CI (#1869).
                conn = on_open_callback.__self__
                conn._connected_event = MagicMock()
                conn._connected_event.wait.return_value = False
                conn._connected_event.is_set.return_value = False
                created.append(conn)
                return mock_conn

            MockSelectConn.side_effect = fake_init
            MockSelectConn.return_value = mock_conn

            drain = Connection._drain_pools_after_ioloop

            def slow_drain(conn):
                # Slower than a short fixed join, so only one bounded by
                # `timeout` sees the thread exit.
                time.sleep(0.2)
                drain(conn)

            with patch.object(
                    Connection, '_drain_pools_after_ioloop',
                    slow_drain), self.assertRaises(TimeoutError) as ctx:
                Connection(parameters='params', timeout=10)
            conn = created[0]
            conn._connected_event.wait.assert_called_once_with(timeout=10)
            self.assertFalse(conn._ioloop_thread.is_alive())
            with self.assertRaises(RuntimeError):
                conn._connection_work_pool.submit(lambda: None)
            self.assertIn('timed out', str(ctx.exception))

    def test_init_keyboard_interrupt_stops_and_joins_ioloop(self):
        self._assert_interrupted_init(KeyboardInterrupt(), timeout=10)

    def test_init_signal_error_stops_and_joins_even_if_opened(self):

        class SignalError(Exception):
            pass

        self._assert_interrupted_init(SignalError(), timeout=None, opened=True)

    def _assert_interrupted_init(self, error, timeout, opened=False):
        stopped = threading.Event()
        mock_conn = MagicMock(_transport=None)
        ioloop = mock_conn.ioloop
        ioloop.start.side_effect = lambda: stopped.wait(timeout=5)
        ioloop.stop.side_effect = stopped.set
        ioloop.add_callback_threadsafe.side_effect = lambda cb: cb()
        conn = None

        def interrupt(timeout):
            thread = conn._ioloop_thread
            self.addCleanup(thread.join, timeout=5)
            self.addCleanup(stopped.set)
            thread.join = MagicMock(wraps=thread.join)
            if opened:
                conn._on_connection_open(mock_conn)
            raise error

        def fake_init(on_open_callback, **kwargs):
            nonlocal conn
            conn = on_open_callback.__self__
            conn._connected_event.wait = MagicMock(side_effect=interrupt)
            return mock_conn

        with patch('pika.adapters.thread_safe_connection.SelectConnection',
                   side_effect=fake_init), self.assertRaises(
                       type(error)) as ctx:
            Connection(parameters='params', timeout=timeout)

        self.assertIs(ctx.exception, error)
        conn._connected_event.wait.assert_called_once_with(timeout=timeout)
        ioloop.add_callback_threadsafe.assert_called_once_with(ioloop.stop)
        ioloop.stop.assert_called_once_with()
        conn._ioloop_thread.join.assert_called_once_with(timeout=timeout)
        self.assertFalse(conn._ioloop_thread.is_alive())
        with self.assertRaises(RuntimeError):
            conn._connection_work_pool.submit(lambda: None)

    def test_interrupted_handshake_stops_the_real_ioloop(self):
        listener = socket.socket()
        self.addCleanup(listener.close)
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        listener.settimeout(5)
        conn = None
        pair = []

        def clean_up():
            if conn._ioloop_thread.is_alive():
                ioloop = conn._connection.ioloop
                ioloop.add_callback_threadsafe(ioloop.stop)
                conn._ioloop_thread.join(timeout=5)
            # Closing the IOLoop leaves the transport socket open (#1936).
            if conn._connection._transport is not None:
                conn._connection._transport._close_and_finalize()

        def interrupt(timeout):
            peer, _ = listener.accept()
            self.addCleanup(peer.close)
            self.addCleanup(clean_up)
            peer.settimeout(5)
            # Keep the peer open without answering the AMQP protocol header.
            self.assertEqual(peer.recv(1), b'A')
            poller = conn._connection.ioloop._poller
            pair.extend((poller._r_interrupt, poller._w_interrupt))
            raise KeyboardInterrupt

        def connect(**kwargs):
            nonlocal conn
            conn = kwargs['on_open_callback'].__self__
            conn._connected_event.wait = interrupt
            return SelectConnection(**kwargs)

        with patch('pika.adapters.thread_safe_connection.SelectConnection',
                   side_effect=connect), self.assertRaises(KeyboardInterrupt):
            Connection(ConnectionParameters(*listener.getsockname()))

        self.assertFalse(conn._ioloop_thread.is_alive())
        with self.assertRaises(RuntimeError):
            conn._connection_work_pool.submit(lambda: None)
        self.assertEqual([sock.fileno() for sock in pair], [-1, -1])

    def test_channel_raises_timeout_error(self):
        """Channel() must raise TimeoutError if Channel.OpenOk never arrives."""
        conn, mock_conn, mock_ioloop = self._make_exited_connection()

        def never_respond(cb):
            # Schedule the callback but Channel.OpenOk never fires
            mock_conn.channel = MagicMock()
            cb()

        mock_ioloop.add_callback_threadsafe.side_effect = never_respond

        with self.assertRaises(TimeoutError) as ctx:
            conn.channel(timeout=0.05)

        self.assertIn('channel open', str(ctx.exception))

    def test_channel_timeout_unregisters_waiter(self):
        """Channel() timeout must not leak a waiter."""
        conn, mock_conn, mock_ioloop = self._make_exited_connection()

        def never_respond(cb):
            mock_conn.channel = MagicMock()
            cb()

        mock_ioloop.add_callback_threadsafe.side_effect = never_respond

        with self.assertRaises(TimeoutError):
            conn.channel(timeout=0.05)

        self.assertEqual(conn._blocking_waiters, [])

    def test_channel_raises_if_connection_closes_during_open(self):
        """
        Channel() must raise (not return a leaked channel) if the connection closes between
        Channel.OpenOk and the caller waking.

        Without the race guard, a Channel would be appended to _channels after
        _shutdown_all_consumer_pools() had already run, leaking the per-channel consumer pool.
        """
        conn, mock_conn, mock_ioloop = self._make_exited_connection()
        mock_raw_ch = MagicMock(is_closing=False, is_closed=False)
        reason = Exception('connection lost')

        def execute_and_close(cb):

            def fake_channel(on_open_callback):
                # Channel.OpenOk fires...
                on_open_callback(mock_raw_ch)
                # ...and then the connection closes before the caller wakes.
                conn._closed_reason = reason
                return mock_raw_ch

            mock_conn.channel.side_effect = fake_channel
            cb()

        mock_ioloop.add_callback_threadsafe.side_effect = execute_and_close

        with self.assertRaises(Exception) as ctx:
            conn.channel()

        self.assertIs(ctx.exception, reason)
        # Channel must NOT have been appended to _channels.
        self.assertEqual(conn._channels, [])
        mock_raw_ch.close.assert_called_once_with(
            reply_text='channel open abandoned')


class ConnectionTests(_ConnectionHarness, unittest.TestCase):

    def _pose_as_pool_worker(self, conn):
        """
        Stamp this thread as one of *conn*'s pool workers, the way a real pool does (#1761).

        Assigning a pool's `_thread` no longer answers `_is_pool_worker_thread`, which reads the
        stamp instead. The stamp outlives the test, since it lands on the test runner's own thread,
        so it is removed on cleanup rather than left for the next test to read.
        """
        current = threading.current_thread()
        current._pika_pool_owner = weakref.ref(conn)
        self.addCleanup(lambda: delattr(current, '_pika_pool_owner')
                        if hasattr(current, '_pika_pool_owner') else None)

    def _call_on_pool_worker(self, pool, fn):
        """
        Run *fn* on one of *pool*'s real worker threads and return its result.

        Submitted through `_BoundedWorkPool.submit` rather than stamping a thread by hand, so the
        production stamping is part of what these tests cover.  Hand-stamping left ``owner=`` free
        to be mutated to ``None`` with every test still passing.

        :param pool: The `_BoundedWorkPool` whose worker should run *fn*.
        :param fn: Zero-argument callable.
        :returns: Whatever *fn* returned.
        """
        box = {}
        done = threading.Event()

        def body():
            try:
                box['value'] = fn()
            except BaseException as exc:  # re-raised on the calling thread
                box['error'] = exc
            finally:
                done.set()

        pool.submit(body)
        self.assertTrue(done.wait(timeout=5),
                        'the pool worker never ran the call')
        if 'error' in box:
            raise box['error']
        return box.get('value')

    def test_ioloop_thread_is_started(self):
        _conn, _, mock_ioloop = self._make_connection()
        mock_ioloop.start.assert_called_once()

    def _make_connection_with_crashed_ioloop(self, exc, start=None, join=True):
        """
        Construct a Connection whose IOLoop thread exits on *exc*, or by running *start*.

        ``ioloop.start`` raising is what an exception escaping a callback on the IOLoop thread looks
        like to ``_run_ioloop``.  ``on_open_callback`` fires while ``SelectConnection`` is
        constructed, before the thread starts, so ``__init__`` still completes and the crash happens
        afterwards.  *start*, if given, replaces *exc* as ``ioloop.start``; with *join* false the
        caller joins the IOLoop thread.
        """
        with patch('pika.adapters.thread_safe_connection.SelectConnection'
                  ) as MockSelectConn:
            mock_conn = MagicMock()
            mock_ioloop = MagicMock()
            mock_conn.ioloop = mock_ioloop
            # The underlying connection's own state never moves on a crash,
            # which is the whole point of #1743.
            mock_conn.is_open = True
            mock_conn.is_closed = False
            mock_conn.is_closing = False
            mock_conn._error = None
            mock_ioloop.start.side_effect = start or exc

            def fake_init(parameters, on_open_callback, on_open_error_callback,
                          on_close_callback):
                on_open_callback(mock_conn)
                return mock_conn

            MockSelectConn.side_effect = fake_init
            MockSelectConn.return_value = mock_conn

            conn = Connection(parameters='params')
            if join:
                conn._ioloop_thread.join(timeout=5)
                self.assertFalse(conn._ioloop_thread.is_alive())

        return conn, mock_conn

    def test_is_open_is_true_while_no_close_reason_is_recorded(self):
        conn, mock_conn, _ = self._make_connection()
        mock_conn.is_open = True
        mock_conn.is_closed = False
        self.assertIsNone(conn._closed_reason)
        self.assertTrue(conn.is_open)
        self.assertFalse(conn.is_closed)

    def test_is_closed_is_true_once_the_inner_connection_closes(self):
        conn, mock_conn, _ = self._make_connection()
        mock_conn.is_closed = True
        self.assertIsNone(conn._closed_reason)
        self.assertTrue(conn.is_closed)

    def test_is_open_is_false_once_the_inner_connection_is_not_open(self):
        conn, mock_conn, _ = self._make_connection()
        mock_conn.is_open = False
        self.assertIsNone(conn._closed_reason)
        self.assertFalse(conn.is_open)

    def test_is_open_is_false_after_the_ioloop_thread_crashes(self):
        conn, mock_conn = self._make_connection_with_crashed_ioloop(
            RuntimeError('from a callback'))
        # The inner connection still claims to be open, so delegating to it
        # alone would report a usable connection with no IOLoop behind it.
        self.assertTrue(mock_conn.is_open)
        self.assertFalse(conn.is_open)

    def test_is_closed_is_true_after_the_ioloop_thread_crashes(self):
        conn, mock_conn = self._make_connection_with_crashed_ioloop(
            RuntimeError('from a callback'))
        self.assertFalse(mock_conn.is_closed)
        self.assertTrue(conn.is_closed)

    def test_the_crash_reason_is_the_exception_the_callback_raised(self):
        exc = RuntimeError('from a callback')
        conn, _mock_conn = self._make_connection_with_crashed_ioloop(exc)
        self.assertIs(conn._closed_reason, exc)

    def test_a_waiter_is_woken_when_system_exit_ends_the_ioloop_thread(self):
        go = threading.Event()

        def start():
            go.wait(timeout=5)
            raise SystemExit(3)

        raised = []
        # The thread still ends on SystemExit; record it instead of reporting it.
        with patch('threading.excepthook',
                   lambda args: raised.append(args.exc_type),
                   create=True):
            conn, _mock_conn = self._make_connection_with_crashed_ioloop(
                None, start=start, join=False)
            woken, err = threading.Event(), [None]
            with conn._channel_waiters_lock:
                conn._blocking_waiters.append((woken, err))
            go.set()

            self.assertTrue(woken.wait(timeout=5), 'the waiter was never woken')
            conn._ioloop_thread.join(timeout=5)
        if hasattr(threading, 'excepthook'):  # 3.8+; 3.7 drops SystemExit
            self.assertEqual(raised, [SystemExit])
        self.assertIsInstance(err[0], AMQPConnectionError)
        self.assertIsInstance(err[0].__cause__, SystemExit)
        self.assertTrue(conn.is_closed)
        with self.assertRaises(RuntimeError):
            conn._connection_work_pool.submit(lambda: None)

    def test_a_failed_cleanup_after_system_exit_keeps_the_system_exit(self):
        go = threading.Event()

        def start():
            go.wait(timeout=5)
            raise SystemExit(3)

        raised = []
        with patch('threading.excepthook',
                   lambda args: raised.append(args.exc_type),
                   create=True):
            conn, _mock_conn = self._make_connection_with_crashed_ioloop(
                None, start=start, join=False)
            with contextlib.ExitStack() as stack:
                stack.enter_context(
                    patch.object(conn,
                                 '_drain_pools_after_ioloop',
                                 side_effect=RuntimeError('drain failed')))
                logs = stack.enter_context(
                    self.assertLogs('pika.adapters.thread_safe_connection',
                                    'ERROR'))
                go.set()
                conn._ioloop_thread.join(timeout=5)
        self.assertFalse(conn._ioloop_thread.is_alive())
        self.assertIn('Failed to drain the pools after the IOLoop thread ended',
                      logs.output[-1])
        if hasattr(threading, 'excepthook'):  # 3.8+; 3.7 drops SystemExit
            self.assertEqual(raised, [SystemExit])

    def test_system_exit_before_the_open_ends_init_with_a_connection_error(
            self):
        with patch('pika.adapters.thread_safe_connection.SelectConnection'
                  ) as MockSelectConn, patch('threading.excepthook',
                                             lambda args: None,
                                             create=True):
            mock_conn = MagicMock()
            mock_conn.ioloop.start.side_effect = SystemExit(3)
            MockSelectConn.return_value = mock_conn
            started = time.monotonic()
            with self.assertRaises(AMQPConnectionError) as raised:
                Connection(parameters='params', timeout=10)
        self.assertLess(time.monotonic() - started, 5)
        self.assertIsInstance(raised.exception.__cause__, SystemExit)

    def test_add_callback_threadsafe_delegates(self):
        conn, _mock_conn, mock_ioloop = self._make_connection()
        cb = MagicMock()
        conn.add_callback_threadsafe(cb)
        mock_ioloop.add_callback_threadsafe.assert_called_once_with(cb)

    def test_schedule_unchecked_bypasses_closed_connection_guard(self):
        """
        ``_schedule_unchecked`` must hand the callback straight to the IOLoop even when closed.

        Channel methods register a waiter and then schedule through this method, unregistering in a
        ``finally``.  If it applied the closed-connection guard, the raise would jump over that
        cleanup and leak the waiter, so the guard belongs only on the public
        ``add_callback_threadsafe``.
        """
        conn, mock_conn, mock_ioloop = self._make_connection()
        conn._on_connection_closed(mock_conn,
                                   ConnectionClosedByClient(200, 'shutdown'))
        mock_ioloop.add_callback_threadsafe.reset_mock()
        cb = MagicMock()

        conn._schedule_unchecked(cb)

        mock_ioloop.add_callback_threadsafe.assert_called_once_with(cb)

    def test_add_callback_threadsafe_raises_after_connection_closed(self):
        """
        Scheduling on a closed connection raises the close reason.

        The IOLoop thread is gone once the connection closes, so a callback accepted here would
        never run.  The caller must be told instead of being left to assume it was scheduled.  The
        reported exception is ``_closed_reason`` itself, the same exception every other method on
        the connection raises once closed.
        """
        conn, mock_conn, mock_ioloop = self._make_connection()
        reason = ConnectionClosedByClient(200, 'Normal shutdown')
        conn._on_connection_closed(mock_conn, reason)
        mock_ioloop.add_callback_threadsafe.reset_mock()
        cb = MagicMock()

        with self.assertRaises(ConnectionClosedByClient) as ctx:
            conn.add_callback_threadsafe(cb)

        self.assertIs(ctx.exception, reason)
        mock_ioloop.add_callback_threadsafe.assert_not_called()
        cb.assert_not_called()

    def test_add_callback_threadsafe_does_not_grow_close_reason_traceback(self):
        """
        Repeated rejections must not accumulate tracebacks on the close reason.

        ``add_callback_threadsafe`` re-raises the shared ``_closed_reason`` like every other method
        here, so bounding its depth depends on restoring the close-time traceback rather than on
        raising something fresh.  Without that, each rejection would append a frame to the shared
        instance and keep that call's arguments alive.
        """
        conn, mock_conn, _mock_ioloop = self._make_connection()
        reason = ConnectionClosedByClient(200, 'Normal shutdown')
        conn._on_connection_closed(mock_conn, reason)

        with _expect_raised(self, ConnectionClosedByClient) as caught:
            conn.add_callback_threadsafe(MagicMock())
        self.assertIs(caught[0], reason)
        after_first = _tb_depth(reason)

        for _ in range(50):
            with _expect_raised(self, ConnectionClosedByClient):
                conn.add_callback_threadsafe(MagicMock())

        self.assertEqual(_tb_depth(reason), after_first)

    def test_channel_does_not_grow_close_reason_traceback(self):
        """
        ``channel()`` on a closed connection re-raises the close reason, so it must not grow it.

        Like every method here, this path raises ``_closed_reason`` itself.  Bounding it depends on
        restoring the traceback captured at close time rather than on raising something fresh.
        """
        conn, mock_conn, _mock_ioloop = self._make_connection()
        reason = ConnectionClosedByClient(200, 'Normal shutdown')
        conn._on_connection_closed(mock_conn, reason)

        with _expect_raised(self, ConnectionClosedByClient) as caught:
            conn.channel()
        self.assertIs(caught[0], reason)
        after_first = _tb_depth(reason)

        for _ in range(50):
            with _expect_raised(self, ConnectionClosedByClient):
                conn.channel()

        self.assertEqual(_tb_depth(reason), after_first)

    def test_add_callback_threadsafe_raises_wrong_state_without_close_reason(
            self):
        """
        Closed connection with no recorded reason must still raise.

        Covers the window between the underlying connection reaching the closed state and
        ``_on_connection_closed`` setting ``_closed_reason``.
        """
        conn, mock_conn, mock_ioloop = self._make_connection()
        mock_conn.is_closed = True
        self.assertIsNone(conn._closed_reason)

        with self.assertRaises(ConnectionWrongStateError) as ctx:
            conn.add_callback_threadsafe(MagicMock())

        self.assertIn('add_callback_threadsafe', str(ctx.exception))
        mock_ioloop.add_callback_threadsafe.assert_not_called()

    def test_add_callback_threadsafe_from_ioloop_thread_is_exempt(self):
        """
        A callback scheduled from the IOLoop thread on a closed connection must be accepted.

        ``_on_connection_closed`` records the reason and then runs the user close callback on the
        IOLoop thread; scheduling follow-up work from there is the natural idiom.  Raising would
        propagate out through ``CallbackManager.process`` and abort the rest of teardown, so the
        IOLoop thread is exempt even though the callback most likely will not run.
        """
        conn, mock_conn, mock_ioloop = self._make_connection()
        reason = ConnectionClosedByClient(200, 'Normal shutdown')
        conn._on_connection_closed(mock_conn, reason)
        mock_ioloop.add_callback_threadsafe.reset_mock()
        # Make current_thread() is self._ioloop_thread true.
        conn._ioloop_thread = threading.current_thread()
        cb = MagicMock()

        with patch(
                'pika.adapters.thread_safe_connection.LOGGER') as mock_logger:
            conn.add_callback_threadsafe(cb)

        mock_ioloop.add_callback_threadsafe.assert_called_once_with(cb)
        mock_logger.debug.assert_called_once()

    def test_channel_schedules_open_via_add_callback_threadsafe(self):
        conn, mock_conn, mock_ioloop = self._make_connection()

        # Simulate the IOLoop executing the scheduled callback synchronously
        def execute_scheduled(cb):
            # The callback calls connection.channel(on_open_callback=...)
            # We intercept that and immediately fire on_open_callback.
            mock_raw_ch = MagicMock()

            def fake_channel(on_open_callback):
                on_open_callback(mock_raw_ch)

            mock_conn.channel.side_effect = fake_channel
            cb()

        mock_ioloop.add_callback_threadsafe.side_effect = execute_scheduled

        ch = conn.channel()
        self.assertIsInstance(ch, Channel)

    def test_channel_wraps_self_not_inner_connection(self):
        conn, mock_conn, mock_ioloop = self._make_connection()

        def execute_scheduled(cb):
            mock_raw_ch = MagicMock()

            def fake_channel(on_open_callback):
                on_open_callback(mock_raw_ch)

            mock_conn.channel.side_effect = fake_channel
            cb()

        mock_ioloop.add_callback_threadsafe.side_effect = execute_scheduled

        ch = conn.channel()
        self.assertIs(ch._wrapper, conn)

    def test_channel_raises_when_connection_already_closed(self):
        conn, _mock_conn, _ = self._make_connection()
        reason = Exception('already closed')
        conn._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            conn.channel()

        self.assertIs(ctx.exception, reason)

    def test_channel_raises_when_connection_closes_while_waiting(self):
        conn, mock_conn, _ = self._make_connection()
        reason = Exception('connection lost')

        def close_while_waiting(cb):
            # Simulate the connection closing instead of the channel opening
            conn._on_connection_closed(mock_conn, reason)

        mock_conn.ioloop.add_callback_threadsafe.side_effect = close_while_waiting

        with self.assertRaises(Exception) as ctx:
            conn.channel()

        self.assertIs(ctx.exception, reason)

    def test_ioloop_crash_wakes_blocked_channel_waiter(self):
        """A thread blocked in channel() must be unblocked if the IOLoop crashes."""
        crash = RuntimeError('simulated IOLoop crash')
        gate = threading.Event()

        with patch('pika.adapters.thread_safe_connection.SelectConnection'
                  ) as MockSelectConn:
            mock_conn = MagicMock()
            mock_ioloop = MagicMock()
            mock_conn.ioloop = mock_ioloop
            mock_conn.is_open = True
            mock_conn.is_closed = False
            mock_conn.is_closing = False
            # A healthy connection has no pending error; _submit_or_terminate
            # short-circuits when _error is set, so it must be None here.
            mock_conn._error = None

            def fake_init(parameters, on_open_callback, on_open_error_callback,
                          on_close_callback):
                on_open_callback(mock_conn)
                return mock_conn

            MockSelectConn.side_effect = fake_init
            MockSelectConn.return_value = mock_conn

            # ioloop.start() blocks until gate is set, then crashes.
            def ioloop_start():
                gate.wait(timeout=5)
                raise crash

            mock_ioloop.start.side_effect = ioloop_start

            conn = Connection(parameters='params')

        exc_holder = [None]

        def try_channel():
            try:
                conn.channel()
            except Exception as exc:
                exc_holder[0] = exc

        t = threading.Thread(target=try_channel)
        t.start()
        # Give the thread time to enter channel() and register its waiter.
        import time
        time.sleep(0.05)
        gate.set()
        t.join(timeout=2)

        self.assertFalse(t.is_alive(),
                         'channel() thread must not hang after IOLoop crash')
        self.assertIs(exc_holder[0], crash)

    def test_on_connection_open_error_sets_event_and_stops_ioloop(self):
        error = Exception('refused')
        captured = {}

        with patch('pika.adapters.thread_safe_connection.SelectConnection'
                  ) as MockSelectConn:
            mock_conn = MagicMock()
            mock_ioloop = MagicMock()
            mock_conn.ioloop = mock_ioloop

            def fake_init(parameters, on_open_callback, on_open_error_callback,
                          on_close_callback):
                captured['on_open_error_callback'] = on_open_error_callback
                return mock_conn

            MockSelectConn.side_effect = fake_init
            MockSelectConn.return_value = mock_conn

            # Fire the error callback from within ioloop.start() so that
            # self._connection is already assigned when the callback runs.
            def ioloop_start():
                captured['on_open_error_callback'](mock_conn, error)

            mock_ioloop.start.side_effect = ioloop_start

            with self.assertRaises(Exception) as ctx:
                Connection(parameters='params')

        self.assertIs(ctx.exception, error)
        mock_ioloop.stop.assert_called_once()

    def test_on_connection_closed_stops_ioloop(self):
        conn, mock_conn, mock_ioloop = self._make_connection()
        conn._on_connection_closed(mock_conn, 'reason')
        mock_ioloop.stop.assert_called_once()

    def test_on_connection_closed_calls_user_callback(self):
        user_cb = MagicMock()
        conn, mock_conn, _ = self._make_connection(on_close_callback=user_cb)
        conn._on_connection_closed(mock_conn, 'reason')
        user_cb.assert_called_once_with(mock_conn, 'reason')

    def test_every_channel_is_cancelled_before_any_is_drained(self):
        """
        A sweep must stop every channel's deliveries before draining any of them.

        Draining channel by channel leaves later channels still consuming throughout, so their
        queues grow during the earlier drains and the sweep cannot finish what it set out to run.
        `_shutdown_all_consumer_pools` avoids the same starvation by signalling every pool first.
        """
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        order = []

        class Phase:

            def __init__(self, name):
                self.name = name

            def _cancel_consumers(self, _deadline):
                order.append(('cancel', self.name))

            def _drain_pool(self, _deadline):
                order.append(('drain', self.name))

            def _signal_pool_shutdown(self):
                pass

            def _shutdown_pool(self, timeout=None):
                pass

        with conn._channel_waiters_lock:
            conn._channels.extend([Phase('a'), Phase('b')])

        conn._quiesce_all_pools(deadline=None)

        self.assertEqual(
            order, [('cancel', 'a'), ('cancel', 'b'), ('drain', 'a'),
                    ('drain', 'b')],
            'a channel was drained while another was still consuming')

    def test_close_runs_queued_callbacks_before_scheduling_the_close(self):
        """
        Queued event callbacks must run before the connection close is scheduled.

        Same requirement as the channel-level case in #1763, for the connection's own event pool: a
        callback that runs after the connection is gone cannot complete anything that needs it.
        """
        conn, _mock_conn, mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = False
        observed = []

        def queued_callback():
            observed.append(mock_ioloop.add_callback_threadsafe.called)

        for _ in range(3):
            conn._connection_work_pool.submit(queued_callback)

        conn.close()

        self.assertEqual(
            len(observed), 3,
            'the queued callbacks never ran, so this test did '
            'not exercise the drain at all')
        self.assertEqual(observed, [False, False, False],
                         'a queued callback ran after the close was scheduled')

    def _block_a_publisher(self, conn):
        """Pause writing and block a publisher at the gate; return its thread and result."""
        conn._publish_gate.set_writing_paused(True)
        thread, result = _admit_in_thread(conn._publish_gate)
        _wait_for_waiters(conn._publish_gate)
        return thread, result

    def test_close_sends_blocked_publishers_ahead_of_the_close(self):
        """Publishers already waiting when close() starts go out before Connection.Close (#1859)."""
        conn, _mock_conn, mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = False
        thread, result = self._block_a_publisher(conn)
        closer = threading.Thread(target=conn.close, daemon=True)
        closer.start()
        closer.join(timeout=0.1)
        self.assertTrue(closer.is_alive(),
                        'close() did not wait for the blocked publisher')
        mock_ioloop.add_callback_threadsafe.assert_not_called()
        conn._publish_gate.set_writing_paused(False)
        closer.join(timeout=5)
        self.assertFalse(closer.is_alive())
        thread.join(timeout=5)
        self.assertEqual(result, [True])
        mock_ioloop.add_callback_threadsafe.assert_called_once()
        self.assertFalse(_admit(conn._publish_gate),
                         'a publish after close() started was admitted')

    def test_the_ioloop_thread_is_marked_for_the_gate(self):
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        self.assertIs(conn._ioloop_thread._pika_ioloop, True)

    def test_a_pool_worker_publishes_with_its_own_connections_gate(self):
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        seen = []
        conn._connection_work_pool.submit(
            lambda: seen.append(_pool_owner_gate()))
        conn._connection_work_pool.drain(timeout=5)
        self.assertEqual(seen, [conn._publish_gate])
        self.assertIsNone(_pool_owner_gate())

    def test_close_lets_its_queued_callbacks_publish(self):
        """The callbacks close() runs first may still publish, as they could before #1859."""
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = False
        admitted = []
        conn._connection_work_pool.submit(lambda: admitted.append(
            _admit(conn._publish_gate, owner=conn._publish_gate)))
        conn.close()
        self.assertEqual(admitted, [True])

    def test_close_refuses_blocked_publishers_still_waiting_at_its_deadline(
            self):
        conn, _mock_conn, mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = False
        thread, result = self._block_a_publisher(conn)
        conn.close(timeout=0.05)
        thread.join(timeout=5)
        self.assertEqual(result, [False])
        mock_ioloop.add_callback_threadsafe.assert_called()

    def test_close_from_the_ioloop_thread_refuses_blocked_publishers(self):
        conn, mock_conn, _mock_ioloop = self._make_connection()
        thread, result = self._block_a_publisher(conn)
        real_ioloop_thread = conn._ioloop_thread
        conn._ioloop_thread = threading.current_thread()
        try:
            conn.close()
        finally:
            conn._ioloop_thread = real_ioloop_thread
        thread.join(timeout=5)
        self.assertEqual(result, [False])
        mock_conn.close.assert_called_once()

    def test_close_from_a_pool_worker_refuses_blocked_publishers(self):
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        thread, result = self._block_a_publisher(conn)
        closed = threading.Event()

        def close_from_worker():
            conn.close()
            closed.set()

        conn._connection_work_pool.submit(close_from_worker)
        self.assertTrue(closed.wait(timeout=5))
        thread.join(timeout=5)
        self.assertEqual(result, [False])

    def test_a_recorded_close_reason_releases_blocked_publishers(self):
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        thread, result = self._block_a_publisher(conn)
        with conn._channel_waiters_lock:
            conn._record_closed_reason(Exception('closed'))
        thread.join(timeout=5)
        self.assertEqual(result, [False])

    def test_forced_close_warns_about_the_publishes_it_drops(self):
        conn, mock_conn, _mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = True
        _admit(conn._publish_gate, wait=False)
        mock_conn._transport.get_write_buffer_size.return_value = 7
        with self.assertLogs('pika.adapters.thread_safe_connection',
                             'WARNING') as logs:
            conn.close(timeout=0.01)
        self.assertTrue(
            any('without sending 1 accepted publishes and 7 buffered bytes' in
                line for line in logs.output), logs.output)

    @staticmethod
    def _run_ioloop_body_again(conn, mock_ioloop, start_effect=None):
        """Re-run the IOLoop thread's body with a start() that returns or raises at once."""
        mock_ioloop.start.side_effect = start_effect
        return conn._ioloop_thread._target()

    def test_ioloop_exit_reports_the_publishes_it_drops(self):
        """Every close path ends with the IOLoop exiting, so that is where a drop is reported."""
        conn, mock_conn, mock_ioloop = self._make_connection()
        mock_conn._transport.get_write_buffer_size.return_value = 7
        _admit(conn._publish_gate, wait=False)
        with self.assertLogs('pika.adapters.thread_safe_connection',
                             'WARNING') as logs:
            self._run_ioloop_body_again(conn, mock_ioloop)
        self.assertTrue(
            any('without sending 1 accepted publishes and 7 buffered bytes' in
                line for line in logs.output), logs.output)
        self.assertFalse(_admit(conn._publish_gate, wait=False),
                         'the gate stayed open after the IOLoop exited')

    def test_ioloop_death_by_base_exception_reports_the_publishes_it_drops(
            self):
        conn, mock_conn, mock_ioloop = self._make_connection()
        mock_conn._transport = None
        _admit(conn._publish_gate, wait=False)
        with contextlib.ExitStack() as stack:
            logs = stack.enter_context(
                self.assertLogs('pika.adapters.thread_safe_connection',
                                'WARNING'))
            stack.enter_context(self.assertRaises(SystemExit))
            self._run_ioloop_body_again(conn, mock_ioloop, SystemExit(3))
        self.assertTrue(
            any('without sending 1 accepted publishes' in line
                for line in logs.output), logs.output)

    def test_dropped_publishes_are_reported_once(self):
        """An abandoned IOLoop that later exits must not report the same publishes again."""
        conn, mock_conn, mock_ioloop = self._make_connection()
        mock_conn._transport = None
        _admit(conn._publish_gate, wait=False)
        with patch('pika.adapters.thread_safe_connection.LOGGER') as logger:
            conn._warn_unsent_publishes(final=False)
            self._run_ioloop_body_again(conn, mock_ioloop)
        reports = [
            c for c in logger.warning.call_args_list
            if 'accepted publishes' in c[0][0]
        ]
        self.assertEqual(len(reports), 1, reports)
        self.assertEqual(reports[0][0][-1], 'may be dropped')

    def test_ioloop_exit_with_nothing_dropped_does_not_warn(self):
        conn, mock_conn, mock_ioloop = self._make_connection()
        mock_conn._transport = None  # as after a clean close
        with patch('pika.adapters.thread_safe_connection.LOGGER') as logger:
            self._run_ioloop_body_again(conn, mock_ioloop)
        self.assertFalse(
            [c for c in logger.warning.call_args_list if 'dropped' in c[0][0]])

    def test_close_does_not_wait_for_a_publisher_on_its_own_thread(self):
        """A signal handler that calls close() runs on the thread it interrupted, maybe a
        publisher.
        """
        conn, _mock_conn, mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = False
        gate = conn._publish_gate
        self.addCleanup(gate.close)  # releases close() if the test fails

        def close_as_if_interrupting_a_publish():
            # As if this thread were suspended inside admit() when the handler ran.
            with gate._cond:
                gate._waiters[threading.get_ident()] += 1
            conn.close(timeout=None)

        closer = threading.Thread(target=close_as_if_interrupting_a_publish,
                                  daemon=True)
        closer.start()
        closer.join(timeout=5)
        self.assertFalse(closer.is_alive(), 'close() waited for its own thread')
        mock_ioloop.add_callback_threadsafe.assert_called_once()

    def test_ioloop_thread_may_publish_while_close_is_in_progress(self):
        """A callback on the IOLoop thread still publishes ahead of the close it precedes."""
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        conn._publish_gate.start_closing()
        self.assertTrue(_admit(conn._publish_gate, wait=False))
        conn._publish_gate.reject_waiters()
        self.assertTrue(_admit(conn._publish_gate, wait=False))
        conn._publish_gate.close()
        self.assertFalse(_admit(conn._publish_gate, wait=False))

    def test_a_dead_ioloop_releases_blocked_publishers(self):
        """An IOLoop killed by a BaseException still opens the gate."""
        conn, _mock_conn, mock_ioloop = self._make_connection()
        thread, result = self._block_a_publisher(conn)
        with self.assertRaises(SystemExit):
            # Dies the way sys.exit() in an IOLoop callback would.
            self._run_ioloop_body_again(conn, mock_ioloop, SystemExit(3))
        thread.join(timeout=5)
        self.assertEqual(result, [False])

    def test_the_dead_ioloop_records_the_reason_before_releasing_publishers(
            self):
        # A publisher the gate releases checks for the reason at once, so the
        # reason has to be set by the time the gate first closes.
        conn, _mock_conn, mock_ioloop = self._make_connection()
        gate = conn._publish_gate
        close = gate.close
        reasons_at_close = []

        def recording_close():
            reasons_at_close.append(conn._closed_reason)
            close()

        with patch.object(gate, 'close',
                          recording_close), self.assertRaises(SystemExit):
            self._run_ioloop_body_again(conn, mock_ioloop, SystemExit(3))
        self.assertIsInstance(reasons_at_close[0], AMQPConnectionError)

    def _finished_and_pending_waiters(self, conn):
        own_error = ValueError('encode failed')
        finished = (threading.Event(), [None])
        failed = (threading.Event(), [own_error])
        pending = (threading.Event(), [None])
        for event, _error in (finished, failed):
            event.set()
        with conn._channel_waiters_lock:
            conn._blocking_waiters.extend([finished, failed, pending])
        return finished, failed, own_error, pending

    def test_a_call_failing_after_the_close_woke_it_raises_the_close_reason(
            self):
        # The close wakes the waiter in the same IOLoop turn that then runs the queued call.
        reason = Exception('gone')
        late = exceptions.ChannelWrongStateError('Channel is closed.')

        def close_then_run(conn, run):
            with conn._channel_waiters_lock:
                for event, error in conn._blocking_waiters:
                    error[0] = reason
                    event.set()
            run()

        ch, raw_ch, wrapper = BlockingMethodTimeoutTests._make_channel(self)
        wrapper._schedule_unchecked.side_effect = (
            lambda run: close_then_run(wrapper, run))
        raw_ch.queue_declare.side_effect = late
        raw_ch.basic_get.side_effect = late
        conn, mock_conn, mock_ioloop = self._make_connection()
        mock_ioloop.add_callback_threadsafe.side_effect = (
            lambda run: close_then_run(conn, run))
        mock_conn.channel.side_effect = exceptions.ConnectionWrongStateError(
            'closed')
        for name, call in (('queue_declare', lambda: ch.queue_declare('q')),
                           ('basic_get', lambda: ch.basic_get('q')),
                           ('channel', conn.channel)):
            with self.subTest(name):
                with self.assertRaises(Exception) as raised:
                    call()
                self.assertIs(raised.exception, reason)

    def test_the_close_after_a_forced_close_keeps_the_forced_reason(self):
        conn, mock_conn, _mock_ioloop = self._make_connection()
        conn._record_forced_close('stuck')
        forced = conn._closed_reason
        pending = (threading.Event(), [None])
        with conn._channel_waiters_lock:
            conn._blocking_waiters.append(pending)
        conn._on_connection_closed(
            mock_conn,
            exceptions.ConnectionClosedByClient(200, 'Normal shutdown'))
        self.assertIs(conn._closed_reason, forced)
        self.assertIs(pending[1][0], forced)

    def test_every_close_path_leaves_a_finished_wait_its_outcome(self):
        # An RPC's reply and Connection.Close can be processed in one IOLoop turn, before the
        # caller wakes and unregisters (#1913).
        reason = Exception('gone')

        def connection_closed(conn, mock_conn, _mock_ioloop):
            conn._on_connection_closed(mock_conn, reason)

        def forced_close(conn, _mock_conn, _mock_ioloop):
            conn._record_forced_close('stuck')

        def ioloop_crash(conn, _mock_conn, mock_ioloop):
            with patch.object(conn, '_drain_pools_after_ioloop'):
                self._run_ioloop_body_again(conn, mock_ioloop,
                                            RuntimeError('crash'))

        for close in (connection_closed, forced_close, ioloop_crash):
            with self.subTest(close=close.__name__):
                conn, mock_conn, mock_ioloop = self._make_connection()
                finished, failed, own_error, pending = (
                    self._finished_and_pending_waiters(conn))
                close(conn, mock_conn, mock_ioloop)
                self.assertIsNone(finished[1][0])
                self.assertIs(failed[1][0], own_error)
                self.assertTrue(pending[0].is_set())
                self.assertIs(pending[1][0], conn._closed_reason)

    def test_a_failure_recording_the_reason_still_releases_every_caller(self):
        conn, _mock_conn, mock_ioloop = self._make_connection()
        thread, result = self._block_a_publisher(conn)
        woken, err = threading.Event(), [None]
        with conn._channel_waiters_lock:
            conn._blocking_waiters.append((woken, err))
        with contextlib.ExitStack() as stack:
            stack.enter_context(
                patch.object(conn,
                             '_record_closed_reason',
                             side_effect=RuntimeError('recording failed')))
            drain = stack.enter_context(
                patch.object(conn, '_drain_pools_after_ioloop'))
            stack.enter_context(
                self.assertLogs('pika.adapters.thread_safe_connection',
                                'ERROR'))
            stack.enter_context(self.assertRaises(SystemExit))
            self._run_ioloop_body_again(conn, mock_ioloop, SystemExit(3))
        thread.join(timeout=5)
        self.assertEqual(result, [False])
        self.assertTrue(woken.is_set())
        self.assertIsInstance(err[0], AMQPConnectionError)
        drain.assert_called_once_with()

    def test_a_failing_log_handler_still_records_the_reason_and_wakes_callers(
            self):
        for failing in ('IOLoop thread crashed', None):
            with self.subTest(failing=failing or 'every log call'):
                conn, _mock_conn, mock_ioloop = self._make_connection()
                woken, err = threading.Event(), [None]
                with conn._channel_waiters_lock:
                    conn._blocking_waiters.append((woken, err))

                def log(message, *args, failing=failing, **kwargs):
                    if failing in (None, message):
                        raise RuntimeError('handler failed')

                with patch(
                        'pika.adapters.thread_safe_connection.LOGGER.exception',
                        side_effect=log), patch.object(
                            conn, '_drain_pools_after_ioloop'):
                    self._run_ioloop_body_again(conn, mock_ioloop,
                                                RuntimeError('crash'))
                self.assertIsNotNone(conn._closed_reason)
                self.assertTrue(woken.is_set())
                self.assertIs(err[0], conn._closed_reason)

    def test_a_failed_warning_on_a_normal_exit_still_drains_the_pools(self):
        conn, _mock_conn, mock_ioloop = self._make_connection()
        with contextlib.ExitStack() as stack:
            stack.enter_context(
                patch.object(conn,
                             '_warn_unsent_publishes',
                             side_effect=RuntimeError('warning failed')))
            drain = stack.enter_context(
                patch.object(conn, '_drain_pools_after_ioloop'))
            stack.enter_context(self.assertRaises(RuntimeError))
            self._run_ioloop_body_again(conn, mock_ioloop)
        drain.assert_called_once_with()

    def test_a_failed_warning_after_a_base_exception_still_drains_the_pools(
            self):
        conn, _mock_conn, mock_ioloop = self._make_connection()
        with contextlib.ExitStack() as stack:
            stack.enter_context(
                patch.object(conn,
                             '_warn_unsent_publishes',
                             side_effect=RuntimeError('warning failed')))
            drain = stack.enter_context(
                patch.object(conn, '_drain_pools_after_ioloop'))
            stack.enter_context(
                self.assertLogs('pika.adapters.thread_safe_connection',
                                'ERROR'))
            stack.enter_context(self.assertRaises(SystemExit))
            self._run_ioloop_body_again(conn, mock_ioloop, SystemExit(3))
        drain.assert_called_once_with()

    def test_the_ioloop_is_closed_however_its_thread_ends(self):
        for ending in (None, RuntimeError('crashed'), SystemExit(3)):
            with self.subTest(ending=ending):
                conn, _mock_conn, mock_ioloop = self._make_connection()
                with contextlib.ExitStack() as stack:
                    if isinstance(ending, SystemExit):
                        stack.enter_context(self.assertRaises(SystemExit))
                    self._run_ioloop_body_again(conn, mock_ioloop, ending)
                mock_ioloop.close.assert_called_once_with()

    def test_close_schedules_close_and_joins_thread(self):
        conn, mock_conn, mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = False
        original = conn._quiesce_all_pools

        def slow_quiesce(deadline):
            time.sleep(0.1)
            original(deadline)

        conn._quiesce_all_pools = slow_quiesce
        conn.close()
        mock_ioloop.add_callback_threadsafe.assert_called_once()
        # The scheduled callback must delegate to the inner connection's close.
        mock_ioloop.add_callback_threadsafe.call_args[0][0]()
        mock_conn.close.assert_called_once()
        # The join gets what the quiesce left of the caller's budget, not the
        # full timeout. Sleeping a measurable slice first makes the two
        # distinguishable: passing `timeout` through would still read 10.
        conn._ioloop_thread.join.assert_called_once()
        joined_with = conn._ioloop_thread.join.call_args[1]['timeout']
        self.assertLess(
            joined_with, 10 - 0.05,
            f'the join got {joined_with}, so it was handed the full timeout '
            f'rather than the remaining budget')
        self.assertGreater(joined_with, 0)

    def test_close_force_stops_ioloop_after_timeout(self):
        conn, mock_conn, mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = True
        conn.close(timeout=0.1)
        self.assertEqual(mock_ioloop.add_callback_threadsafe.call_count, 2)
        # First call: graceful close wrapper
        mock_ioloop.add_callback_threadsafe.call_args_list[0][0][0]()
        mock_conn.close.assert_called_once()
        # Second call: force-stop the IOLoop
        self.assertIs(
            mock_ioloop.add_callback_threadsafe.call_args_list[1][0][0],
            mock_ioloop.stop)
        self.assertEqual(conn._ioloop_thread.join.call_count, 2)
        # Force-stop must set _closed_reason so subsequent callers do not hang.
        self.assertIsNotNone(conn._closed_reason)

    def test_close_force_stop_wakes_blocked_waiters(self):
        """Threads blocked when the IOLoop is force-stopped must be woken."""
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = True

        waiter_event = threading.Event()
        waiter_error: list[BaseException | None] = [None]
        conn._blocking_waiters.append((waiter_event, waiter_error))

        conn.close(timeout=0.1)

        self.assertTrue(waiter_event.is_set())
        self.assertIsNotNone(waiter_error[0])
        self.assertIsNotNone(conn._closed_reason)
        self.assertEqual(conn._blocking_waiters, [])

    def test_close_safe_close_suppresses_connection_wrong_state_error(self):
        """_safe_close must swallow ConnectionWrongStateError so it does not propagate through the
        IOLoop and crash the IOLoop thread.
        """
        from pika.exceptions import ConnectionWrongStateError
        conn, mock_conn, _ = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = False
        mock_conn.close.side_effect = ConnectionWrongStateError(
            'already closing')

        def run_callback_inline(cb):
            cb()  # execute synchronously; must not raise

        mock_conn.ioloop.add_callback_threadsafe.side_effect = run_callback_inline
        conn.close()  # must not raise
        mock_conn.close.assert_called_once()

    def test_close_is_noop_when_already_closed(self):
        conn, _mock_conn, mock_ioloop = self._make_connection()
        conn._closed_reason = Exception('already closed')
        conn._ioloop_thread = MagicMock()
        conn.close()
        mock_ioloop.add_callback_threadsafe.assert_not_called()
        conn._ioloop_thread.join.assert_not_called()

    def test_close_from_ioloop_thread_calls_connection_close_directly(self):
        conn, mock_conn, _mock_ioloop = self._make_connection()
        # Simulate close() being called from within the IOLoop thread itself
        conn._ioloop_thread = threading.current_thread()
        conn.close()
        mock_conn.close.assert_called_once()

    def test_close_from_connection_pool_worker_schedules_but_does_not_join(
            self):
        """
        Close() called from the connection's own event-callback worker must not join the IOLoop
        thread.

        Regression test for issue #1686. The IOLoop thread's post-close cleanup tail joins this
        worker as part of _shutdown_connection_pool, so a join here would deadlock the two threads
        against each other.
        """
        conn, mock_conn, mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()

        self._call_on_pool_worker(conn._connection_work_pool, conn.close)

        mock_ioloop.add_callback_threadsafe.assert_called_once()
        # The close must still be scheduled onto the IOLoop...
        mock_ioloop.add_callback_threadsafe.call_args[0][0]()
        mock_conn.close.assert_called_once()
        # ...but this thread must not have joined the IOLoop thread.
        conn._ioloop_thread.join.assert_not_called()

    def test_close_from_channel_consumer_worker_schedules_but_does_not_join(
            self):
        """
        Close() called from a channel's consumer worker (e.g. inside on_message_callback) must not
        join the IOLoop thread.

        Regression test for issue #1686: `Connection.close()` deadlocks against its own IOLoop
        cleanup tail when called from a consumer callback. The IOLoop thread's post-close cleanup
        tail joins every tracked channel's consumer worker, including this one, so joining the
        IOLoop thread from here would deadlock: this thread waiting on the IOLoop thread, which is
        waiting on this thread to return from the callback that called close().
        """
        conn, mock_conn, mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        ch = Channel(MagicMock(), conn)
        with conn._channel_waiters_lock:
            conn._channels.append(ch)

        self._call_on_pool_worker(ch._consumer_work_pool, conn.close)

        mock_ioloop.add_callback_threadsafe.assert_called_once()
        mock_ioloop.add_callback_threadsafe.call_args[0][0]()
        mock_conn.close.assert_called_once()
        conn._ioloop_thread.join.assert_not_called()

    def test_pool_worker_close_timeout_wakes_waiters(self):
        for pool_kind in ('connection', 'consumer'):
            for already_closing in (False, True):
                with self.subTest(pool=pool_kind,
                                  already_closing=already_closing):
                    conn, raw, ioloop = self._make_connection()
                    conn._ioloop_thread = MagicMock()
                    if pool_kind == 'consumer':
                        # A consumer pool belongs to a channel, so the channel
                        # has to be present for this to be that case. The stamp
                        # is the same either way, which is the point of #1761:
                        # the answer no longer depends on what a list holds.
                        conn._channels.append(Channel(MagicMock(), conn))
                    self._pose_as_pool_worker(conn)
                    if already_closing:
                        raw.close.side_effect = ConnectionWrongStateError(
                            'already closing')
                    event = threading.Event()
                    error = [None]
                    conn._blocking_waiters.append((event, error))

                    with patch(
                            'pika.adapters.thread_safe_connection.time.monotonic',
                            side_effect=(256, 256.0625)):
                        conn.close(timeout=0.125)
                        ioloop.add_callback_threadsafe.call_args[0][0]()

                    ioloop.call_later.assert_called_once()
                    delay, expire = ioloop.call_later.call_args[0]
                    self.assertEqual(delay, 0.0625)
                    expire()
                    expire()
                    self.assertTrue(event.is_set())
                    self.assertIs(error[0], conn._closed_reason)
                    self.assertIn('force-closed', str(error[0]))
                    self.assertEqual(conn._blocking_waiters, [])
                    ioloop.stop.assert_called_once()
                    conn._ioloop_thread.join.assert_not_called()

    def test_the_ioloop_tail_drains_under_the_connection_s_budget(self):
        """
        The tail bounds its pool joins, and by the connection's own setting rather than a global.

        Without a bound a wedged consumer callback holds the IOLoop thread after `ioloop.start()`
        has returned, which no caller asked for (#1761). The value is per connection because the two
        neighbouring knobs are (#1762).
        """
        conn, _raw, _ioloop = self._make_connection()
        self.addCleanup(setattr, conn, '_shutdown_drain_timeout',
                        conn._shutdown_drain_timeout)
        conn._shutdown_drain_timeout = 0.25
        observed = []
        for name in ('_shutdown_all_consumer_pools',
                     '_shutdown_connection_pool'):
            original = getattr(conn, name)
            setattr(conn,
                    name,
                    lambda timeout=None, _n=name, _o=original: (observed.append(
                        (_n, timeout)), _o(timeout=timeout))[1])

        # Run the tail the way the IOLoop thread does once its loop returns.
        conn._drain_pools_after_ioloop()

        self.assertEqual(observed, [('_shutdown_all_consumer_pools', 0.25),
                                    ('_shutdown_connection_pool', 0.25)])

    def test_ordinary_close_does_not_arm_the_worker_force_timer(self):
        """
        The force timer belongs to the pool-worker path alone (#1706).

        On any other thread the close is bounded by the join, which allows the handshake
        ``_CLOSE_HANDSHAKE_FLOOR`` beyond a budget the drain may have spent; a timer armed at the
        budget would stop the IOLoop inside that floor and abandon the socket open. Nothing else in
        the suite fails when the two deadlines are merged, which is the resolution this guards.
        """
        conn, raw, ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = False

        conn.close(timeout=0.125)
        ioloop.add_callback_threadsafe.call_args[0][0]()

        raw.close.assert_called_once()
        ioloop.call_later.assert_not_called()
        ioloop.stop.assert_not_called()

    def test_pool_worker_close_timeout_preserves_clean_close_reason(self):
        conn, raw, ioloop = self._make_connection()
        self._pose_as_pool_worker(conn)
        conn.close(timeout=0.1)
        ioloop.add_callback_threadsafe.call_args[0][0]()
        ioloop.call_later.assert_called_once()
        expire = ioloop.call_later.call_args[0][1]
        reason = ConnectionClosedByClient(200, 'closed')

        conn._on_connection_closed(raw, reason)
        with patch('pika.adapters.thread_safe_connection.LOGGER') as logger:
            expire()

        self.assertIs(conn._closed_reason, reason)
        ioloop.stop.assert_called_once()
        logger.warning.assert_not_called()

    def test_pool_worker_close_without_timeout_keeps_waiting_for_broker(self):
        conn, raw, ioloop = self._make_connection()
        self._pose_as_pool_worker(conn)
        conn.close(timeout=None)
        ioloop.add_callback_threadsafe.call_args[0][0]()

        raw.close.assert_called_once()
        ioloop.call_later.assert_not_called()
        ioloop.stop.assert_not_called()
        self.assertIsNone(conn._closed_reason)

    def test_pool_worker_close_timeout_includes_scheduling_delay(self):
        conn, _raw, ioloop = self._make_connection()
        self._pose_as_pool_worker(conn)
        with patch('pika.adapters.thread_safe_connection.time.monotonic',
                   side_effect=(10, 11)):
            conn.close(timeout=0.1)
            ioloop.add_callback_threadsafe.call_args[0][0]()

        ioloop.call_later.assert_called_once_with(0, ANY)

    def test_is_pool_worker_thread_false_for_unrelated_thread(self):
        """A thread carrying no pool stamp must not be misidentified as a worker."""
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        ch = Channel(MagicMock(), conn)
        with conn._channel_waiters_lock:
            conn._channels.append(ch)

        self.assertFalse(conn._is_pool_worker_thread())

        # A stamp belonging to someone else must not match either, so the
        # check cannot degrade into "carries any stamp at all".
        box = {}

        def ask():
            box['classified'] = conn._is_pool_worker_thread()

        stranger = threading.Thread(target=ask)
        stranger._pika_pool_owner = weakref.ref(STANDALONE)
        stranger.start()
        stranger.join(timeout=5)
        self.assertFalse(stranger.is_alive())
        self.assertFalse(box['classified'])

    def test_is_pool_worker_thread_false_for_another_connections_worker(self):
        """A worker belonging to a different connection must not be claimed as ours."""
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        other, _oc, _oi = self._make_connection()

        self.assertFalse(
            self._call_on_pool_worker(other._connection_work_pool,
                                      conn._is_pool_worker_thread))

    def test_is_pool_worker_thread_survives_its_channel_being_dropped(self):
        """
        A live worker must still be identified after its channel leaves ``_channels``.

        `Channel._claim_pool_shutdown` drops the channel, and `_on_broker_close` calls it as soon
        as the broker closes that channel.  An earlier implementation searched ``_channels``, so
        the worker was reported as not-a-worker and `close` took the joining branch the check
        exists to avoid: #1761.
        """
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        ch = Channel(MagicMock(), conn)
        with conn._channel_waiters_lock:
            conn._channels.append(ch)

        holding = threading.Event()
        pruned = threading.Event()
        answer = {}

        def ask_after_prune():
            # No assertions here: `_run_worker` calls `fn(*args)` bare, so a
            # failed assertion would kill the worker and surface only as a
            # warning, and this test would then blame the production fix.
            holding.set()
            answer['saw_prune'] = pruned.wait(timeout=5)
            answer['classified'] = conn._is_pool_worker_thread()

        ch._consumer_work_pool.submit(ask_after_prune)
        self.assertTrue(holding.wait(timeout=5), 'worker never started')

        ch._claim_pool_shutdown()
        self.assertNotIn(ch, conn._channels)
        pruned.set()
        ch._consumer_work_pool.shutdown(wait=True, timeout=5)

        self.assertTrue(
            answer.get('saw_prune'),
            'the worker never observed the prune, so nothing was exercised')
        self.assertTrue(
            answer.get('classified'),
            'the worker was not identified once its channel was '
            'dropped, so close() would join the IOLoop thread')

    def test_abort_swallows_close_errors(self):
        conn, _mock_conn, _ = self._make_connection()
        # Force conn.close() to raise
        with patch.object(conn, 'close', side_effect=Exception('boom')):
            conn.abort()  # must not raise

    def test_abort_delegates_to_close(self):
        conn, _mock_conn, _ = self._make_connection()
        with patch.object(conn, 'close') as mock_close:
            conn.abort(timeout=5)
            mock_close.assert_called_once_with(timeout=5)

    def test_blocked_callback_routes_through_add_callback_threadsafe(self):
        conn, mock_conn, mock_ioloop = self._make_connection()
        # Wipe call count from setup
        mock_ioloop.add_callback_threadsafe.reset_mock()
        conn.add_on_connection_blocked_callback(MagicMock())
        mock_ioloop.add_callback_threadsafe.assert_called_once()
        mock_conn.add_on_connection_blocked_callback.assert_not_called()

    def test_blocked_callback_registers_on_raw_connection(self):
        conn, mock_conn, mock_ioloop = self._make_connection()

        def execute_immediately(cb):
            cb()

        mock_ioloop.add_callback_threadsafe.side_effect = execute_immediately
        conn.add_on_connection_blocked_callback(MagicMock())
        mock_conn.add_on_connection_blocked_callback.assert_called_once()

    def test_blocked_callback_dispatches_on_worker_thread(self):
        conn, mock_conn, mock_ioloop = self._make_connection()
        callback_thread = []
        received = []

        def user_cb(connection, method_frame):
            callback_thread.append(threading.current_thread())
            received.append((connection, method_frame))

        def execute_and_fire(cb):
            cb()
            wrapped = mock_conn.add_on_connection_blocked_callback.call_args[0][
                0]
            wrapped(mock_conn, 'blocked-frame')

        mock_ioloop.add_callback_threadsafe.side_effect = execute_and_fire

        conn.add_on_connection_blocked_callback(user_cb)
        conn._shutdown_connection_pool()

        self.assertEqual(len(received), 1)
        self.assertIs(received[0][0], conn)
        self.assertEqual(received[0][1], 'blocked-frame')
        self.assertIsNot(callback_thread[0], threading.current_thread())
        self.assertIn('pika-conn', callback_thread[0].name)

    def test_blocked_callback_after_pool_shutdown_logs_and_drops(self):
        conn, mock_conn, mock_ioloop = self._make_connection()
        wrapped_holder = []

        def execute_and_fire(cb):
            cb()
            wrapped_holder.append(
                mock_conn.add_on_connection_blocked_callback.call_args[0][0])

        mock_ioloop.add_callback_threadsafe.side_effect = execute_and_fire

        conn.add_on_connection_blocked_callback(MagicMock())
        conn._shutdown_connection_pool()
        wrapped_holder[0](mock_conn, 'late-blocked')  # must not raise

    def test_blocked_callback_raises_when_connection_closed(self):
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        reason = Exception('closed')
        conn._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            conn.add_on_connection_blocked_callback(MagicMock())

        self.assertIs(ctx.exception, reason)

    def test_unblocked_callback_routes_through_add_callback_threadsafe(self):
        conn, mock_conn, mock_ioloop = self._make_connection()
        mock_ioloop.add_callback_threadsafe.reset_mock()
        conn.add_on_connection_unblocked_callback(MagicMock())
        mock_ioloop.add_callback_threadsafe.assert_called_once()
        mock_conn.add_on_connection_unblocked_callback.assert_not_called()

    def test_unblocked_callback_dispatches_on_worker_thread(self):
        conn, mock_conn, mock_ioloop = self._make_connection()
        received = []

        def user_cb(connection, method_frame):
            received.append((connection, method_frame))

        def execute_and_fire(cb):
            cb()
            wrapped = mock_conn.add_on_connection_unblocked_callback.call_args[
                0][0]
            wrapped(mock_conn, 'unblocked-frame')

        mock_ioloop.add_callback_threadsafe.side_effect = execute_and_fire

        conn.add_on_connection_unblocked_callback(user_cb)
        conn._shutdown_connection_pool()

        self.assertEqual(len(received), 1)
        self.assertIs(received[0][0], conn)
        self.assertEqual(received[0][1], 'unblocked-frame')

    def test_unblocked_callback_raises_when_connection_closed(self):
        conn, _mock_conn, _mock_ioloop = self._make_connection()
        reason = Exception('closed')
        conn._closed_reason = reason

        with self.assertRaises(Exception) as ctx:
            conn.add_on_connection_unblocked_callback(MagicMock())

        self.assertIs(ctx.exception, reason)

    def test_connection_pool_shutdown_is_idempotent(self):
        conn, _, _ = self._make_connection()
        conn._shutdown_connection_pool()
        conn._shutdown_connection_pool()  # second call must be a no-op

    def test_close_force_stop_shuts_down_connection_pool(self):
        """When close() force-stops the IOLoop, the connection pool must be shut down so no callback
        worker thread is left dangling.
        """
        conn, _mock_conn, _ = self._make_connection()
        conn._ioloop_thread = MagicMock()
        # First join() returns with thread still alive, second returns dead
        conn._ioloop_thread.is_alive.return_value = True
        conn.close(timeout=0.01)
        self.assertTrue(conn._connection_pool_shutdown)

    def test_connection_event_listener_exception_is_logged_not_lost(self):
        """A blocked-listener exception must be logged, not silently lost on an unobserved
        Future.
        """
        conn, mock_conn, mock_ioloop = self._make_connection()

        def boom(connection, method_frame):
            raise RuntimeError('blocked-listener boom')

        def execute_and_fire(cb):
            cb()
            wrapped = mock_conn.add_on_connection_blocked_callback.call_args[0][
                0]
            wrapped(mock_conn, 'blocked-frame')

        mock_ioloop.add_callback_threadsafe.side_effect = execute_and_fire

        with self.assertLogs('pika.adapters.thread_safe_connection',
                             level='ERROR') as cm:
            conn.add_on_connection_blocked_callback(boom)
            conn._shutdown_connection_pool()

        self.assertTrue(
            any('add_on_connection_blocked_callback' in msg
                for msg in cm.output),
            msg=f'Expected listener label in logs, got: {cm.output}')

    def test_context_manager(self):
        conn, mock_conn, mock_ioloop = self._make_connection()
        conn._ioloop_thread = MagicMock()
        conn._ioloop_thread.is_alive.return_value = False
        with conn as c:
            self.assertIs(c, conn)
        mock_ioloop.add_callback_threadsafe.assert_called_once()
        mock_ioloop.add_callback_threadsafe.call_args[0][0]()
        mock_conn.close.assert_called_once()


class ConnectionInitErrorPathTests(unittest.TestCase):
    """Cover the IOLoop-thread error paths in Connection.__init__."""

    def test_ioloop_crash_before_open_propagates_to_init(self):
        """If ioloop.start() raises before on_open_callback fires, __init__ must surface the
        exception (it cannot silently hang forever).
        """
        crash = RuntimeError('IOLoop crashed before open')
        with patch('pika.adapters.thread_safe_connection.SelectConnection'
                  ) as MockSelectConn:
            mock_conn = MagicMock()
            mock_ioloop = MagicMock()
            mock_conn.ioloop = mock_ioloop
            MockSelectConn.return_value = mock_conn
            # ioloop.start() raises immediately, before on_open_callback fires.
            mock_ioloop.start.side_effect = crash

            with self.assertRaises(RuntimeError) as ctx:
                Connection(parameters='params')
        self.assertIs(ctx.exception, crash)

    def test_on_connection_open_error_invokes_user_callback(self):
        """When the broker rejects the open, the user-supplied on_open_error_callback must be called
        with the error.
        """
        error = AMQPConnectionError('refused')
        captured = {}
        user_cb = MagicMock()

        with patch('pika.adapters.thread_safe_connection.SelectConnection'
                  ) as MockSelectConn:
            mock_conn = MagicMock()
            mock_ioloop = MagicMock()
            mock_conn.ioloop = mock_ioloop

            def fake_init(parameters, on_open_callback, on_open_error_callback,
                          on_close_callback):
                captured['on_open_error_callback'] = on_open_error_callback
                return mock_conn

            MockSelectConn.side_effect = fake_init
            MockSelectConn.return_value = mock_conn

            def ioloop_start():
                captured['on_open_error_callback'](mock_conn, error)

            mock_ioloop.start.side_effect = ioloop_start

            with self.assertRaises(AMQPConnectionError):
                Connection(parameters='params', on_open_error_callback=user_cb)

        user_cb.assert_called_once_with(mock_conn, error)

    def test_a_refused_connection_closes_the_ioloop_interrupt_sockets(self):
        pairs = []
        get_interrupt_pair = _PollerBase._get_interrupt_pair

        def recording_pair():
            pairs.append(get_interrupt_pair())
            return pairs[-1]

        # Bound but not listening, so the port stays refused and no other test can take it.
        with socket.socket() as unused, patch.object(
                _PollerBase, '_get_interrupt_pair',
                side_effect=recording_pair), self.assertRaises(
                    AMQPConnectionError):
            unused.bind(('127.0.0.1', 0))
            Connection(
                ConnectionParameters('127.0.0.1',
                                     unused.getsockname()[1]))

        # The resolver thread may still be waking the loop, and then it closes the pair.
        @retry_assertion(10)
        def assert_closed():
            self.assertEqual(
                [[sock.fileno() for sock in pair] for pair in pairs],
                [[-1, -1]])

        assert_closed()


class ConnectionCloseFromIOLoopTests(_ConnectionHarness, unittest.TestCase):
    """Cover the close-from-IOLoop-thread path in Connection.close()."""

    def test_close_from_ioloop_thread_suppresses_connection_close_error(self):
        """When close() runs on the IOLoop thread and connection.close() raises (e.g. already
        closing), the exception must be swallowed and logged, not propagated.
        """
        conn, mock_conn, _ = self._make_exited_connection()
        # Make `current_thread() is self._ioloop_thread` true.
        conn._ioloop_thread = threading.current_thread()
        mock_conn.close.side_effect = RuntimeError('already closing')

        # Must not raise.
        conn.close()
        mock_conn.close.assert_called_once()


class ConnectionEventRegistrationFailureTests(_ConnectionHarness,
                                              unittest.TestCase):
    """Cover the LOGGER.warning branch when the raw connection's blocked/unblocked registration
    method raises.
    """

    def test_blocked_registration_failure_is_logged(self):
        conn, mock_conn, mock_ioloop = self._make_exited_connection()
        mock_conn.add_on_connection_blocked_callback.side_effect = RuntimeError(
            'register boom')
        mock_ioloop.add_callback_threadsafe.side_effect = lambda cb: cb()

        with patch(
                'pika.adapters.thread_safe_connection.LOGGER') as mock_logger:
            conn.add_on_connection_blocked_callback(MagicMock())
        mock_logger.warning.assert_called_once()
        self.assertIn('add_on_connection_blocked_callback',
                      mock_logger.warning.call_args[0][1])


class ChannelOpenExceptionPathTests(_ConnectionHarness, unittest.TestCase):
    """Cover the exception path inside Connection.channel() when the inner connection.channel() call
    itself raises.
    """

    def test_channel_open_propagates_inner_exception(self):
        conn, mock_conn, mock_ioloop = self._make_exited_connection()
        boom = RuntimeError('connection.channel raised')
        mock_conn.channel.side_effect = boom
        mock_ioloop.add_callback_threadsafe.side_effect = lambda cb: cb()

        with self.assertRaises(RuntimeError) as ctx:
            conn.channel(timeout=0.5)
        self.assertIs(ctx.exception, boom)


class _Interrupted(BaseException):
    """An asynchronous exception the test runner will not mistake for Ctrl-C."""


class _HookedEvent(threading.Event):
    """An event whose `wait` returns whatever *on_wait* returns, or raises what it raises."""

    def __init__(self, on_wait):
        super().__init__()
        self._on_wait = on_wait

    def wait(self, timeout=None):
        return self._on_wait()


class ChannelOpenTimeoutTests(_ConnectionHarness, unittest.TestCase):
    """
    `Connection.channel()` closes a channel the caller never received (#1903).

    The raw channels are real `pika.channel.Channel` objects. What the client sends is recorded by
    the mocked connection's `_send_method`, and the broker's replies go through a real
    `CallbackManager`, as `pika.connection.Connection._process_callbacks` delivers them. IOLoop
    callbacks queue until the test runs them, except where a test runs them inline, so each ordering
    is chosen rather than raced.
    """

    def setUp(self):
        self.conn, self.mock_conn, self.mock_ioloop = self._make_connection()
        self.mock_conn.callbacks = CallbackManager()
        self.mock_conn.channel.side_effect = self._open_raw_channel
        self.raw_channels = []
        self.answer_open = False
        self.ioloop_queue = []
        self.mock_ioloop.add_callback_threadsafe.side_effect = self.ioloop_queue.append

    def _open_raw_channel(self, on_open_callback):
        raw = _AsyncChannel(self.mock_conn,
                            len(self.raw_channels) + 1, on_open_callback)
        raw.open()
        self.raw_channels.append(raw)
        if self.answer_open:
            self._reply(raw, spec.Channel.OpenOk())
        return raw

    def _run_ioloop(self, limit=None):
        ran = 0
        while self.ioloop_queue and (limit is None or ran < limit):
            self.ioloop_queue.pop(0)()
            ran += 1

    def _reply(self, raw, method):
        self.mock_conn.callbacks.process(
            raw.channel_number, method, self.mock_conn,
            frame.Method(raw.channel_number, method))

    def _sent(self, raw):
        return [
            call[0][1].NAME
            for call in self.mock_conn._send_method.call_args_list
            if call[0][0] == raw.channel_number
        ]

    def _channel_with_wait(self, on_wait, timeout):
        # Only lookups through `thread_safe_connection.threading` change, on every thread.
        stand_in = types.SimpleNamespace(
            **{name: getattr(threading, name) for name in dir(threading)})
        stand_in.Event = lambda: _HookedEvent(on_wait)
        with patch('pika.adapters.thread_safe_connection.threading', stand_in):
            return self.conn.channel(timeout=timeout)

    def test_channel_requested_after_the_timeout_is_closed(self):
        with self.assertRaises(TimeoutError):
            self.conn.channel(timeout=0)
        self._run_ioloop()
        raw, = self.raw_channels
        self._reply(raw, spec.Channel.OpenOk())
        self._reply(raw, spec.Channel.CloseOk())

        self.assertEqual(self._sent(raw), ['Channel.Open', 'Channel.Close'])
        self.assertTrue(raw.is_closed)

    def test_channel_still_opening_at_timeout_is_closed(self):
        self.mock_ioloop.add_callback_threadsafe.side_effect = lambda cb: cb()
        with self.assertRaises(TimeoutError):
            self.conn.channel(timeout=0)
        raw, = self.raw_channels
        self.assertTrue(raw.is_closing, 'the timed-out open was not abandoned')
        self.assertEqual(self._sent(raw), ['Channel.Open'])

        # Closing while opening suppresses OpenOk, so the open never completes.
        self._reply(raw, spec.Channel.OpenOk())
        self.assertTrue(raw.is_closing)
        self._reply(raw, spec.Channel.CloseOk())

        self.assertEqual(self._sent(raw), ['Channel.Open', 'Channel.Close'])
        self.assertTrue(raw.is_closed)

    def test_channel_whose_open_ok_lands_after_the_wait_expires_is_closed(self):

        def open_ok_after_the_wait_expired():
            self._run_ioloop()
            self._reply(self.raw_channels[0], spec.Channel.OpenOk())
            return False

        with self.assertRaises(TimeoutError):
            self._channel_with_wait(open_ok_after_the_wait_expired, timeout=5)
        raw, = self.raw_channels
        self._run_ioloop()
        self._reply(raw, spec.Channel.CloseOk())

        self.assertEqual(self._sent(raw), ['Channel.Open', 'Channel.Close'])
        self.assertTrue(raw.is_closed)

    def test_channel_returned_to_the_caller_stays_open(self):
        self.mock_ioloop.add_callback_threadsafe.side_effect = lambda cb: cb()
        self.answer_open = True

        ch = self.conn.channel(timeout=5)

        raw, = self.raw_channels
        self.assertIs(ch._channel, raw)
        self.assertTrue(raw.is_open)
        self.assertEqual(self._sent(raw), ['Channel.Open'])
        self.assertEqual(self.conn._channels, [ch])

    def test_channel_the_broker_closed_first_is_not_closed_again(self):
        with self.assertRaises(TimeoutError):
            self.conn.channel(timeout=0)
        self._run_ioloop(limit=1)
        raw, = self.raw_channels
        self._reply(raw, spec.Channel.OpenOk())
        self._reply(
            raw,
            spec.Channel.Close(reply_code=406,
                               reply_text='PRECONDITION_FAILED',
                               class_id=0,
                               method_id=0))
        with patch.object(raw, 'close', wraps=raw.close) as close:
            self._run_ioloop()

        close.assert_not_called()
        self.assertTrue(raw.is_closed)
        self.assertEqual(self._sent(raw), ['Channel.Open', 'Channel.CloseOk'])

    def test_failed_close_of_an_abandoned_channel_is_logged_not_raised(self):
        with self.assertRaises(TimeoutError):
            self.conn.channel(timeout=0)
        self._run_ioloop(limit=1)
        raw, = self.raw_channels
        self._reply(raw, spec.Channel.OpenOk())
        self.mock_conn._send_method.side_effect = ConnectionWrongStateError(
            'connection is closed')

        # On the IOLoop thread an exception here would end the connection.
        with self.assertLogs('pika.adapters.thread_safe_connection',
                             'DEBUG') as logs:
            self._run_ioloop()

        self.assertTrue(raw.is_closing, 'the abandoned channel was not closed')
        self.assertIn('ConnectionWrongStateError', '\n'.join(logs.output))

    def test_timeout_survives_a_failed_wakeup_for_the_close(self):

        def queue_then_fail_to_wake(callback):
            # As `add_callback_threadsafe` does: queue first, then wake.
            self.ioloop_queue.append(callback)
            if len(self.ioloop_queue) > 1:
                raise OSError('wakeup failed')

        self.mock_ioloop.add_callback_threadsafe.side_effect = (
            queue_then_fail_to_wake)
        with self.assertRaises(TimeoutError):
            self.conn.channel(timeout=0)
        self._run_ioloop()
        raw, = self.raw_channels
        self._reply(raw, spec.Channel.OpenOk())
        self._reply(raw, spec.Channel.CloseOk())

        self.assertEqual(self._sent(raw), ['Channel.Open', 'Channel.Close'])
        self.assertTrue(raw.is_closed)

    def test_channel_abandoned_by_an_interrupted_wait_is_closed(self):

        def interrupted():
            self._run_ioloop()
            raise _Interrupted

        with self.assertRaises(_Interrupted):
            self._channel_with_wait(interrupted, timeout=None)
        self._run_ioloop()
        raw, = self.raw_channels
        self._reply(raw, spec.Channel.OpenOk())
        self._reply(raw, spec.Channel.CloseOk())

        self.assertEqual(self._sent(raw), ['Channel.Open', 'Channel.Close'])
        self.assertTrue(raw.is_closed)

    def test_channel_closed_by_a_lost_connection_is_not_closed_again(self):
        with self.assertRaises(TimeoutError):
            self.conn.channel(timeout=0)
        self._run_ioloop(limit=1)
        raw, = self.raw_channels
        reason = exceptions.StreamLostError('connection lost')
        # SelectConnection closes its channels, then reports the connection closed.
        raw._on_close_meta(reason)
        self.conn._on_connection_closed(self.mock_conn, reason)
        with patch.object(raw, 'close', wraps=raw.close) as close:
            self._run_ioloop()

        close.assert_not_called()
        self.assertTrue(raw.is_closed)
        self.assertEqual(self._sent(raw), ['Channel.Open'])


if __name__ == '__main__':
    unittest.main()
