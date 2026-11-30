import copy
import hashlib
import importlib.util
import json
import threading
import unittest
from decimal import Decimal
from unittest.mock import Mock, patch

from runtime.tracing import Exporter, body, business_event, settings, traceparent
from integrations.kafka import accept_message
from integrations.dynamodb import Store
from recovery.workflow import Workflow
from recovery.retry_policy import Runner
from test_workflow import MemoryStore, EVENT, Requests

PARENT = '00-1234567890abcdef1234567890abcdef-1234567890abcdef-01'


class ContextTests(unittest.TestCase):
    def test_w3c_context_rejects_invalid_and_zero_ids(self):
        self.assertEqual(traceparent(PARENT.encode()), PARENT)
        for value in [None, '', PARENT.upper(), PARENT + '-extra',
                      '00-' + '0' * 32 + '-1234567890abcdef-01',
                      '00-1234567890abcdef1234567890abcdef-' + '0' * 16 + '-01', b'\xff']:
            self.assertIsNone(traceparent(value))

    def test_trace_context_does_not_change_business_dedup_digest(self):
        store = MemoryStore()
        workflow = Workflow(store, None)
        workflow.accept(dict(EVENT, traceparent=PARENT))
        workflow.accept(dict(EVENT, traceparent=PARENT.replace('1234567890abcdef-01', 'fedcba0987654321-01')))
        self.assertEqual(len(store.events), 1)
        self.assertEqual(store.events['e1']['event']['traceparent'], PARENT)

    def test_existing_legacy_digest_accepts_trace_only_change_but_not_fault_mutation(self):
        table = Mock()
        exc = RuntimeError('conditional')
        exc.response = {'Error': {'Code': 'ConditionalCheckFailedException'}}
        table.put_item.side_effect = exc
        old = dict(EVENT, confidence=Decimal('0.9'), traceparent=PARENT)
        table.get_item.return_value = {'Item': {'event': old, 'digest': 'old-version-digest'}}
        store = Store(table, Mock())
        store.accept(dict(EVENT, confidence=0.9, traceparent=PARENT[:-2]+'00'), 'new-digest')
        with self.assertRaises(ValueError):
            store.accept(dict(EVENT, generation=99, confidence=0.9, traceparent=PARENT), 'new-digest')

    def test_kafka_body_and_header_fallback_preserve_valid_context_and_commit(self):
        for location in ('payload', 'envelope', 'header', 'invalid'):
            with self.subTest(location=location):
                workflow, consumer, message = Mock(), Mock(), Mock()
                message.topic.return_value = 'gpu.fault'
                payload = dict(EVENT)
                envelope = {'payload': payload}
                if location == 'payload': payload['traceparent'] = PARENT
                if location == 'envelope': envelope['traceparent'] = PARENT
                message.headers.return_value = [('traceparent', PARENT.encode())] if location == 'header' else []
                if location == 'invalid': payload['traceparent'] = 'bad'
                message.value.return_value = json.dumps(envelope).encode()
                accept_message(consumer, workflow, message)
                received = workflow.accept.call_args.args[0]
                self.assertEqual(received.get('traceparent'), None if location == 'invalid' else PARENT)
                consumer.commit.assert_called_once()

    def test_configuration_defaults_and_opt_out_are_validated(self):
        self.assertTrue(settings()['enabled'])
        self.assertFalse(settings({'enabled': False})['enabled'])
        for value in [{'enabled': 'true'}, {'endpoint': 'http://user:pass@host/v1/traces'},
                      {'endpoint': 'http://host/wrong'}, {'timeout_seconds': 100}, {'queue_size': 0}]:
            with self.assertRaises(ValueError): settings(value)


class ExportTests(unittest.TestCase):
    def test_otlp_payload_parent_ids_and_allowlisted_attributes(self):
        payload = body('decide', PARENT, 100, 200,
                       dict(EVENT, traceparent=PARENT, token='DO-NOT-EXPORT', raw={'log_line':'DO-NOT-EXPORT'}),
                       {'state':'HOLD', 'reason':'ckpt-init requires pod_uid and jobset_uid from the producer'})
        span = payload['resourceSpans'][0]['scopeSpans'][0]['spans'][0]
        self.assertEqual(span['traceId'], PARENT.split('-')[1])
        self.assertEqual(span['parentSpanId'], PARENT.split('-')[2])
        self.assertEqual(span['name'], 'decide')
        self.assertEqual(span['startTimeUnixNano'], '100')
        self.assertNotIn('DO-NOT-EXPORT', json.dumps(payload))
        self.assertIn('init_identity_missing', json.dumps(payload))

    def test_export_failure_is_background_only_and_worker_survives(self):
        failed = threading.Event()
        calls = []
        def send(payload):
            calls.append(payload)
            failed.set()
            raise OSError('DO-NOT-LOG')
        exporter = Exporter(send=send)
        try:
            with patch('builtins.print') as log:
                exporter.submit({'resourceSpans': []})
                self.assertTrue(failed.wait(2))
                exporter.queue.join()
                self.assertTrue(exporter.thread.is_alive())
                self.assertNotIn('DO-NOT-LOG', str(log.call_args_list))
        finally: exporter.close()

    def test_http_export_uses_otlp_json_and_rejects_partial_failure(self):
        from runtime.tracing import http_send
        with patch('runtime.tracing.HTTPConnection') as connect:
            response = connect.return_value.getresponse.return_value
            response.status = 200
            response.read.return_value = b'{}'
            payload = {'resourceSpans': []}
            send = http_send('http://172.30.0.35:4318/v1/traces', 2)
            send(payload)
            connect.assert_called_with('172.30.0.35', 4318, timeout=2)
            call = connect.return_value.request.call_args
            self.assertEqual(call.args, ('POST', '/v1/traces'))
            self.assertEqual(json.loads(call.kwargs['body']), payload)
            self.assertEqual(call.kwargs['headers'], {'Content-Type': 'application/json'})
            response.read.return_value = b'{"partialSuccess":{"rejectedSpans":"1"}}'
            with self.assertRaises(OSError): send(payload)
            response.status = 302
            response.read.return_value = b''
            with self.assertRaises(OSError): send(payload)

    def test_instrumentation_error_does_not_replace_workflow_exception(self):
        exporter = Exporter({'enabled': False})
        exporter.config['enabled'] = True
        with patch.object(exporter, 'submit', side_effect=RuntimeError('export failed')):
            with self.assertRaisesRegex(ValueError, 'business failure'):
                with exporter.span('decide', dict(EVENT, traceparent=PARENT)):
                    raise ValueError('business failure')
        exporter.close()

    def test_full_queue_drops_without_waiting(self):
        exporter = Exporter({'enabled': False, 'queue_size': 1})
        exporter.submit({'one': 1})
        exporter.submit({'two': 2})
        self.assertEqual(exporter.queue.qsize(), 1)
        exporter.close()

    def test_missing_invalid_and_unsampled_context_do_not_export(self):
        exporter = Exporter({'enabled': False})
        exporter.config['enabled'] = True
        for parent in (None, 'bad', PARENT[:-2]+'00'):
            with exporter.span('decide', dict(EVENT, traceparent=parent)):
                pass
        self.assertEqual(exporter.queue.qsize(), 0)
        exporter.close()

    def test_restart_and_phase_transition_keep_classifier_parent(self):
        exporter = Exporter({'enabled': False})
        exporter.config['enabled'] = True
        store, requests = MemoryStore(), Requests()
        event = dict(EVENT, traceparent=PARENT)
        flow = Workflow(store, requests, execute=True, tracer=exporter)
        flow.accept(event)
        runner = Runner(store, flow, Mock(), 'results')
        runner.operation(store.get('e1'), 100, False)
        first = exporter.queue.get_nowait()['resourceSpans'][0]['scopeSpans'][0]['spans'][0]
        self.assertEqual(first['name'], 'decide')
        self.assertEqual(first['parentSpanId'], PARENT.split('-')[2])
        # New Workflow/Runner models leader replacement; context is in durable event, not process memory.
        runner = Runner(store, Workflow(store, requests, execute=True, tracer=exporter), Mock(), 'results')
        store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='eks-a', approved_gen=1, approved_step=1000)
        runner.operation(store.get('e1'), 101, False)
        second = exporter.queue.get_nowait()['resourceSpans'][0]['scopeSpans'][0]['spans'][0]
        self.assertEqual(second['traceId'], first['traceId'])
        self.assertEqual(second['parentSpanId'], first['parentSpanId'])
        self.assertNotEqual(second['spanId'], first['spanId'])
        exporter.close()
