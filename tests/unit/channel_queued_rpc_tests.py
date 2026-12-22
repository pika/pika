"""RPCs queued behind an outstanding one on a real channel."""

import unittest
from unittest import mock

from pika import exceptions, frame, spec
from tests.unit.connection_tests import ConstructibleConnection


class QueuedRpcTests(unittest.TestCase):

    def setUp(self):
        self.connection = ConstructibleConnection(
            internal_connection_workflow=False)
        self.connection._set_connection_state(self.connection.CONNECTION_OPEN)
        self.connection._opened = True
        self.connection._adapter_emit_data = mock.Mock()
        self.channel = self.connection.channel(5)
        self.receive(spec.Channel.OpenOk())

    def receive(self, method):
        self.connection._process_frame(frame.Method(5, method))

    def test_a_queued_rpc_that_cannot_be_encoded_raises_at_the_call(self):
        declared = mock.Mock()
        qos_ok = mock.Mock()
        self.channel.queue_declare('a', callback=declared)

        with self.assertRaises(exceptions.UnsupportedAMQPFieldException):
            self.channel.queue_declare('b', arguments={'x': {1, 2}})
        self.channel.basic_qos(prefetch_count=1, callback=qos_ok)

        self.receive(spec.Queue.DeclareOk('a', 0, 0))
        declared.assert_called_once()
        self.receive(spec.Basic.QosOk())
        qos_ok.assert_called_once()
        self.assertTrue(self.connection.is_open)


if __name__ == '__main__':
    unittest.main()
