"""Tests for pika.adapters.utils.connection_workflow."""

import socket
import unittest
from unittest import mock

import pika
from pika.adapters import select_connection
from pika.adapters.utils import connection_workflow, selector_ioloop_adapter

# No platform defines this address family, so creating a socket for it fails as
# an IPv6 socket does on a host without IPv6.
UNSUPPORTED_ADDR_RECORD = (255, socket.SOCK_STREAM, socket.IPPROTO_TCP, '',
                           ('::1', 5672, 0, 0))


class UnsupportedAddressFamilyTests(unittest.TestCase):

    def setUp(self):
        self.ioloop = select_connection.IOLoop()
        self.addCleanup(self.ioloop.close)
        self.results = []

    def on_done(self, result):
        self.results.append(result)
        self.ioloop.stop()

    def run_ioloop(self):
        self.ioloop.call_later(10, self.ioloop.stop)
        self.ioloop.start()

    def test_workflow_uses_all_connection_attempts(self):
        params = pika.ConnectionParameters('broker.invalid',
                                           connection_attempts=2,
                                           retry_delay=0)

        with mock.patch.object(socket,
                               'getaddrinfo',
                               return_value=[UNSUPPORTED_ADDR_RECORD]):
            pika.SelectConnection.create_connection([params], self.on_done,
                                                    self.ioloop)
            self.run_ioloop()

        self.assertEqual(len(self.results), 1)
        failure = self.results[0]
        self.assertIsInstance(failure,
                              connection_workflow.AMQPConnectionWorkflowFailed)
        self.assertEqual(len(failure.exceptions), 2)
        for error in failure.exceptions:
            self.assertIsInstance(
                error, connection_workflow.AMQPConnectorSocketConnectError)
            self.assertIsInstance(error.exception, OSError)
            self.assertEqual(error.host, 'broker.invalid')

    def test_connector_abort_replaces_pending_failure(self):
        connector = connection_workflow.AMQPConnector(
            mock.Mock(),
            selector_ioloop_adapter.SelectorIOServicesAdapter(self.ioloop))

        connector.start(UNSUPPORTED_ADDR_RECORD, pika.ConnectionParameters(),
                        self.on_done)
        self.assertEqual(self.results, [])
        connector.abort()
        self.run_ioloop()

        self.assertEqual(len(self.results), 1)
        self.assertIsInstance(self.results[0],
                              connection_workflow.AMQPConnectorAborted)
