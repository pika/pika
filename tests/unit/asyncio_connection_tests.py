"""Tests for pika.adapters.asyncio_connection."""

import asyncio
import threading
import unittest
from unittest.mock import patch

from pika import ConnectionParameters
from pika.adapters import asyncio_connection
from pika.adapters.asyncio_connection import (
    AsyncioConnection,
    _AsyncioIOServicesAdapter,
)
from tests.base.asyncio_loop import new_pika_asyncio_loop


class AsyncioIOServicesAdapterLoopInitTests(unittest.TestCase):
    """Tests for _AsyncioIOServicesAdapter loop initialisation logic."""

    def test_explicit_loop_is_used_as_is(self):
        loop = new_pika_asyncio_loop()
        try:
            adapter = _AsyncioIOServicesAdapter(loop)
            self.assertIs(adapter.get_native_ioloop(), loop)
        finally:
            loop.close()

    def test_no_loop_uses_running_loop_when_available(self):
        results = []

        async def _run():
            adapter = _AsyncioIOServicesAdapter()
            results.append(adapter.get_native_ioloop())

        loop = new_pika_asyncio_loop()
        try:
            loop.run_until_complete(_run())
            self.assertIs(results[0], loop)
        finally:
            loop.close()

    def test_no_loop_creates_new_loop_on_main_thread_sync_context(self):
        # Simulates the Python 3.14 breakage: a plain synchronous call with no
        # running event loop (e.g. top-level script before any loop is started).
        adapter = _AsyncioIOServicesAdapter()
        loop = adapter.get_native_ioloop()
        try:
            self.assertIsInstance(loop, asyncio.AbstractEventLoop)
        finally:
            loop.close()

    def test_no_loop_creates_new_loop_when_none_running(self):
        results = []
        errors = []

        def _thread_target():
            try:
                adapter = _AsyncioIOServicesAdapter()
                results.append(adapter.get_native_ioloop())
                adapter.get_native_ioloop().close()
            except Exception as exc:
                errors.append(exc)

        t = threading.Thread(target=_thread_target)
        t.start()
        t.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(results), 1)
        self.assertIsInstance(results[0], asyncio.AbstractEventLoop)

    @patch('pika.adapters.asyncio_connection.sys')
    def test_windows_proactor_loop_raises_type_error(self, mock_sys):
        mock_sys.platform = 'win32'
        mock_sys.version_info = (3, 12)
        if not hasattr(asyncio, 'ProactorEventLoop'):
            self.skipTest('ProactorEventLoop not available on this OS')
        loop = asyncio.ProactorEventLoop()
        try:
            with self.assertRaises(TypeError) as ctx:
                _AsyncioIOServicesAdapter(loop)
            self.assertIn('SelectorEventLoop', str(ctx.exception))
        finally:
            loop.close()

    @patch('pika.adapters.asyncio_connection.sys')
    def test_windows_selector_loop_accepted(self, mock_sys):
        mock_sys.platform = 'win32'
        mock_sys.version_info = (3, 12)
        loop = asyncio.SelectorEventLoop()
        try:
            adapter = _AsyncioIOServicesAdapter(loop)
            self.assertIs(adapter.get_native_ioloop(), loop)
        finally:
            loop.close()

    @patch('pika.adapters.asyncio_connection.sys')
    def test_windows_no_loop_creates_selector_event_loop(self, mock_sys):
        mock_sys.platform = 'win32'
        mock_sys.version_info = (3, 12)
        results = []
        errors = []

        def _thread_target():
            try:
                adapter = _AsyncioIOServicesAdapter()
                results.append(adapter.get_native_ioloop())
            except Exception as exc:
                errors.append(exc)

        t = threading.Thread(target=_thread_target)
        t.start()
        t.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(results), 1)
        self.assertIsInstance(results[0], asyncio.SelectorEventLoop)
        results[0].close()


class AsyncioConnectionConstructionTests(unittest.TestCase):
    """Tests for event loop cleanup when AsyncioConnection setup raises."""

    def test_failed_init_closes_event_loop_it_created(self):
        created = []
        real_adapter = asyncio_connection._AsyncioIOServicesAdapter

        def recording_adapter(*args, **kwargs):
            adapter = real_adapter(*args, **kwargs)
            created.append(adapter.get_native_ioloop())
            return adapter

        with patch.object(
                asyncio_connection,
                '_AsyncioIOServicesAdapter',
                side_effect=recording_adapter), self.assertRaises(ValueError):
            AsyncioConnection('localhost')

        self.assertEqual(len(created), 1)
        try:
            self.assertTrue(created[0].is_closed())
        finally:
            if not created[0].is_closed():
                created[0].close()

    def test_failed_init_leaves_custom_loop_open(self):
        loop = new_pika_asyncio_loop()
        self.addCleanup(loop.close)
        with self.assertRaises(ValueError):
            AsyncioConnection('localhost', custom_ioloop=loop)
        self.assertFalse(loop.is_closed())

    def test_failed_init_leaves_running_loop_open(self):
        loop = new_pika_asyncio_loop()
        self.addCleanup(loop.close)

        async def _run():
            with self.assertRaises(ValueError):
                AsyncioConnection('localhost')

        loop.run_until_complete(_run())
        self.assertFalse(loop.is_closed())

    def test_create_connection_closes_event_loop_it_created_when_setup_raises(
            self):
        cases = [
            (ConnectionParameters(), TypeError),
            ([], ValueError),
        ]
        for configs, exc_type in cases:
            with self.subTest(configs=configs):
                created = []
                real_adapter = asyncio_connection._AsyncioIOServicesAdapter

                def recording_adapter(*args,
                                      collected=created,
                                      factory=real_adapter,
                                      **kwargs):
                    adapter = factory(*args, **kwargs)
                    collected.append(adapter.get_native_ioloop())
                    return adapter

                with patch.object(
                        asyncio_connection,
                        '_AsyncioIOServicesAdapter',
                        side_effect=recording_adapter), self.assertRaises(
                            exc_type):
                    AsyncioConnection.create_connection(configs,
                                                        lambda _result: None)

                self.assertEqual(len(created), 1)
                try:
                    self.assertTrue(created[0].is_closed())
                finally:
                    if not created[0].is_closed():
                        created[0].close()

    def test_create_connection_leaves_custom_loop_open_when_setup_raises(self):
        loop = new_pika_asyncio_loop()
        self.addCleanup(loop.close)
        with self.assertRaises(ValueError):
            AsyncioConnection.create_connection([],
                                                lambda _result: None,
                                                custom_ioloop=loop)
        self.assertFalse(loop.is_closed())

    def test_create_connection_leaves_running_loop_open_when_setup_raises(self):
        loop = new_pika_asyncio_loop()
        self.addCleanup(loop.close)

        async def _run():
            with self.assertRaises(ValueError):
                AsyncioConnection.create_connection([], lambda _result: None)

        loop.run_until_complete(_run())
        self.assertFalse(loop.is_closed())
