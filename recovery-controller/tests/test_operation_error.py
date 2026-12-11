import copy
import json
import unittest
from urllib.error import HTTPError
from unittest.mock import Mock
from recovery.operation_error import capture
from recovery.retry_policy import Runner
from recovery.hold_diagnostic import kafka_fields
from integrations.hold_control import snapshot
from test_retry_policy import Store, Workflow
from test_checkpoint_contract import WarningProducer

class OperationErrorTests(unittest.TestCase):
    def test_hold_persists_error_and_publishes_same_diagnostic(self):
        store = Store()
        store.record.update(state='CLAIMED')
        flow = Workflow(store)
        def fail(*args, **kwargs):
            raise HTTPError('https://user:secret@example/x?token=secret', 403,
                            'Authorization: Bearer SECRET', {}, None)
        flow.tick = fail
        producer = WarningProducer()
        runner = Runner(store, flow, producer, 'recovery.action')
        result = runner.operation(copy.deepcopy(store.record), 100, False)
        self.assertEqual(result['state'], 'HOLD')
        error = result['operation_error']
        self.assertEqual(error['httpStatus'], 403)
        self.assertEqual(error['stage'], 'CLAIMED')
        self.assertEqual(error['exceptionType'], 'HTTPError')
        self.assertTrue(error['callPath'])
        self.assertIn('권한', error['message'])
        runner.deliver(result, 100)
        self.assertEqual(producer.payload['payload']['operation_error'], error)
        self.assertNotIn('secret', json.dumps(producer.payload).lower())
        self.assertNotIn('authorization', json.dumps(producer.payload).lower())
        result['hold_diagnostic'] = {'recorded_at':100}
        self.assertEqual(snapshot(result)['operationError'], error)
    def test_exception_message_response_body_and_locals_never_exported(self):
        try:
            raise ValueError('password=DO-NOT-EXPORT private key contents')
        except ValueError as exc:
            error = capture(exc, 'OLD_RUN_STOPPED', 100)
        self.assertEqual(error['stageLabel'], '새 JobSet 제출 확인')
        self.assertNotIn('DO-NOT-EXPORT', json.dumps(error))
        self.assertFalse(any('source' in f or '/' in f['file'] for f in error['callPath']))
    def test_legacy_record_does_not_invent_original_exception(self):
        self.assertNotIn('operation_error', kafka_fields({'reason':'operation error: CLAIMED (HTTPError)'}))
    def test_service_error_metadata_only(self):
        exc = RuntimeError('SECRET')
        exc.response = {'Error':{'Code':'AccessDeniedException','Message':'SECRET'},
                        'ResponseMetadata':{'HTTPStatusCode':403,'HTTPHeaders':{'secret':'SECRET'}}}
        error = capture(exc, 'CLAIMED', 100)
        self.assertEqual(error['serviceErrorCode'], 'AccessDeniedException')
        self.assertNotIn('SECRET', json.dumps(error))
