import contextlib
import io
import json
import unittest
from unittest.mock import Mock

from integrations.kafka import accept_message
from recovery.workflow import Workflow
from test_workflow import MemoryStore, EVENT


def message(body, topic='gpu.fault'):
    msg = Mock()
    msg.value.return_value = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
    msg.topic.return_value = topic
    msg.partition.return_value = 2
    msg.offset.return_value = 123
    msg.headers.return_value = []
    return msg


class InvalidKafkaInputTests(unittest.TestCase):
    def test_bad_input_never_writes_and_next_valid_event_is_saved(self):
        cases = [(b'{', 'gpu.fault'), (b'\xff', 'gpu.fault'), (None, 'gpu.fault'),
                 ([], 'gpu.fault'), (b'{"confidence": NaN}', 'gpu.fault'),
                 ({'payload': []}, 'gpu.fault'), ({'payload': None}, 'gpu.fault'),
                 (dict(EVENT, cluster=None), 'gpu.fault'),
                 (dict(EVENT, event_id=''), 'gpu.fault'),
                 (dict(EVENT, generation=True), 'gpu.fault'),
                 (dict(EVENT, job_id=[]), 'gpu.fault'),
                 (dict(EVENT, suggested_action=[]), 'gpu.fault'),
                 ({'type': 'job.failed', 'schema_version': 1, 'event_id': 'bad',
                   'job_id': 'j1', 'generation': 1, 'cluster': None}, 'job.lifecycle'),
                 ({'type': 'job.init_failed', 'schema_version': 1, 'payload': []}, 'job.lifecycle')]
        for body, topic in cases:
            with self.subTest(body=body, topic=topic):
                store, consumer, registry = MemoryStore(), Mock(), Mock()
                flow = Workflow(store, None)
                bad = message(body, topic)
                with contextlib.redirect_stdout(io.StringIO()) as log:
                    self.assertFalse(accept_message(consumer, flow, bad, registry))
                self.assertEqual(store.events, {})
                registry.ingest.assert_not_called()
                consumer.commit.assert_called_once_with(message=bad, asynchronous=False)
                diagnostic = json.loads(log.getvalue())
                self.assertEqual(diagnostic['result'], 'rejected')
                self.assertEqual(diagnostic['offset'], 123)
                self.assertEqual(len(diagnostic['payload_sha256']), 64)
                self.assertNotIn('payload', diagnostic)
                good = message(EVENT)
                self.assertTrue(accept_message(consumer, flow, good, registry))
                self.assertEqual(len(store.events), 1)
                self.assertEqual(consumer.commit.call_count, 2)

    def test_storage_errors_are_not_misclassified_even_with_validation_message(self):
        for error in (TimeoutError('db unavailable'),
                      ValueError('event_id and cluster must be nonempty strings')):
            with self.subTest(error=error):
                consumer, flow = Mock(), Mock()
                flow.accept.side_effect = error
                with self.assertRaises(type(error)):
                    accept_message(consumer, flow, message(EVENT))
                consumer.commit.assert_not_called()

    def test_registration_errors_leave_offset_uncommitted(self):
        registry, consumer = Mock(), Mock()
        registry.ingest.side_effect = TimeoutError('db unavailable')
        with self.assertRaises(TimeoutError):
            accept_message(consumer, Mock(), message({'type': 'job.submitted'}, 'job.lifecycle'), registry)
        consumer.commit.assert_not_called()

    def test_failed_rejection_commit_is_not_reported_as_success(self):
        consumer = Mock()
        consumer.commit.side_effect = TimeoutError('Kafka unavailable')
        with contextlib.redirect_stdout(io.StringIO()), self.assertRaises(TimeoutError):
            accept_message(consumer, Mock(), message(b'{'))

    def test_unknown_cluster_is_still_retained_for_conservative_hold(self):
        store, consumer = MemoryStore(), Mock()
        self.assertTrue(accept_message(consumer, Workflow(store, None), message(dict(EVENT, cluster='eks-unknown'))))
        self.assertEqual(len(store.events), 1)
        consumer.commit.assert_called_once()
