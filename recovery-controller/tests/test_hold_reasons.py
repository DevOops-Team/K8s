import copy
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from integrations.dynamodb import Store
from recovery.hold_reason import hold_reason_code
from recovery.retry_policy import Runner
from test_checkpoint_contract import WarningProducer


class HoldReasonTests(unittest.TestCase):
    def test_init_and_stage_reasons_have_finite_labels(self):
        cases = {
            'ckpt-init requires pod_uid and jobset_uid from the producer': 'init_identity_missing',
            'init failure is not transient; verify permissions and configuration before retry': 'init_non_transient_failure',
            'init transient hint must be a boolean; inspect failure details before retry': 'init_detail_invalid',
            'verified current init JobSet identity required': 'init_jobset_unverified',
            'stage deadline exceeded: REQUESTED': 'stage_timeout',
            'API attempt budget exhausted: REQUESTED (OSError)': 'api_attempts_exhausted',
            'straggler_capacity_unknown': 'straggler_capacity_unknown',
            'HOLD': 'classifier_hold',
        }
        for reason, code in cases.items():
            self.assertEqual(hold_reason_code(reason), code)
        for unknown in ['secret-token-abc', 'job-123-node-1', None, ['bad']]:
            self.assertEqual(hold_reason_code(unknown), 'other')

    def test_durable_hold_reason_and_counter_count_transitions_not_retry_number(self):
        item = dict(state='RECEIVED', event={'event_id':'e1', 'job_id':'j1'}, retry_count=1)
        class Table:
            def get_item(self, **kw):
                return {'Item': copy.deepcopy(item)}

            def update_item(self, **kw):
                old = copy.deepcopy(item)
                for name, key in kw['ExpressionAttributeNames'].items():
                    if name != '#prior_state':
                        item[key] = kw['ExpressionAttributeValues'][':'+name[1:]]
                if ':history_entry' in kw['ExpressionAttributeValues']:
                    self.assert_history_expression(kw)
                return {'Attributes': old if kw['ReturnValues']=='ALL_OLD' else copy.deepcopy(item)}
            def assert_history_expression(self, kw):
                assert 'list_append(if_not_exists(hold_history, :history_seed), :history_entry)' in kw['UpdateExpression']
                values = kw['ExpressionAttributeValues']
                item['hold_history'] = item.get('hold_history', values[':history_seed']) + values[':history_entry']

        metrics = SimpleNamespace(record_hold=Mock(), record_rejected=Mock())
        with patch.dict('sys.modules', {'runtime.metrics': metrics}), patch('builtins.print'):
            store = Store(Table(), Mock(), clock=lambda: 100)
            reason = 'ckpt-init requires pod_uid and jobset_uid from the producer'
            first = store.save('e1', state='HOLD', reason=reason)
            second = store.save('e1', state='HOLD', reason='operation error: secret')
            # A deployed legacy record has a latest snapshot but no history list.
            del item['hold_history']
            store.save('e1', state='RESUMING')
            store.clock = lambda: 200
            third = store.save('e1', state='HOLD', reason='stage deadline exceeded: RESUME',
                               stopped_stage='RESUME', resume_wait_reason='training progress evidence required')
        self.assertEqual(second['hold_history'], [first['hold_diagnostic']])
        self.assertEqual(third['hold_history'], [first['hold_diagnostic'], third['hold_diagnostic']])
        self.assertEqual([entry['recorded_at'] for entry in third['hold_history']], [100, 200])
        self.assertEqual(item['hold_history'], third['hold_history'])
        self.assertEqual(first['hold_reason_code'], 'init_identity_missing')
        self.assertEqual(first['retry_count'], 1)
        self.assertEqual(first['hold_diagnostic'], second['hold_diagnostic'])
        self.assertEqual(first['hold_diagnostic']['reason_code'], 'init_identity_missing')
        self.assertEqual(metrics.record_hold.call_count, 2)

    def test_resume_timeout_snapshot_keeps_specific_wait_reason(self):
        from recovery.hold_diagnostic import snapshot
        diagnostic = snapshot(
            {'state': 'RESUMING', 'generation': 2, 'event': {'generation': 1}},
            {'stopped_stage': 'RESUME', 'hold_reason_code': 'stage_timeout',
             'resume_wait_reason': 'training progress evidence required'}, 100)
        self.assertEqual(diagnostic['blocking_evidence'], 'training_progress')
        self.assertEqual(diagnostic['last_check'], 'training progress evidence required')
        self.assertEqual(diagnostic['target_generation'], 2)

    def test_hold_outbox_carries_reason_code_without_restarting_recovery(self):
        store = Mock()
        record = dict(event={'event_id':'e1', 'job_id':'j1', 'generation':1},
                      state='HOLD', reason='ckpt-init requires pod_uid and jobset_uid from the producer')
        store.save.side_effect = lambda rid, **v: record.update(v) or copy.deepcopy(record)
        producer = WarningProducer()
        Runner(store, Mock(), producer, 'recovery.action').deliver(record, 0)
        self.assertEqual(producer.payload['type'], 'recovery.held')
        self.assertEqual(producer.payload['reason_code'], 'init_identity_missing')
        self.assertEqual(producer.payload['payload']['reason_code'], 'init_identity_missing')

    def test_hold_outbox_serializes_latest_and_ordered_dynamo_history(self):
        from decimal import Decimal
        first = dict(schema_version=Decimal(1), recorded_at=Decimal(100), stage='REQUESTED',
                     blocking_evidence='old_execution_stop', private_key='DO-NOT-PUBLISH')
        latest = dict(schema_version=Decimal(1), recorded_at=Decimal(200), stage='RESUME',
                      blocking_evidence='training_progress', target_generation=Decimal(2))
        store = Mock()
        record = dict(event={'event_id': 'e1', 'job_id': 'j1', 'generation': 1},
                      state='HOLD', stopped_stage='RESUME', reason='stage deadline exceeded: RESUME',
                      hold_diagnostic=latest, hold_history=[first, latest])
        store.save.side_effect = lambda rid, **v: record.update(v) or copy.deepcopy(record)
        producer = WarningProducer()
        Runner(store, Mock(), producer, 'recovery.action').deliver(record, 0)
        payload = producer.payload['payload']
        self.assertEqual((payload['reason'], payload['reason_code'], payload['stage']),
                         ('stage deadline exceeded: RESUME', 'stage_timeout', 'RESUME'))
        self.assertEqual(payload['hold_diagnostic']['target_generation'], 2)
        self.assertEqual([entry['recorded_at'] for entry in payload['hold_history']], [100, 200])
        self.assertNotIn('DO-NOT-PUBLISH', json.dumps(producer.payload))
        self.assertEqual(producer.payload['hold_history'], payload['hold_history'])


class DiagnosticTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = Path(__file__).resolve().parents[1] / 'tools/inspect_holds.py'
        spec = importlib.util.spec_from_file_location('inspect_holds', path)
        cls.tool = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.tool)

    def test_scan_reads_all_pages_and_never_writes(self):
        table = Mock()
        table.scan.side_effect = [{'Items':[{'id':1}], 'LastEvaluatedKey':{'pk':'next'}}, {'Items':[{'id':2}]}]
        self.assertEqual(list(self.tool.records(table, '22ef4b25')), [{'id':1}, {'id':2}])
        self.assertEqual(table.scan.call_args.kwargs['ExclusiveStartKey'], {'pk':'next'})
        table.put_item.assert_not_called()
        table.update_item.assert_not_called()

    def test_summary_excludes_raw_credential_and_progress_payloads(self):
        result = self.tool.summarize(dict(state='HOLD', retry_count=1,
            reason='ckpt-init requires pod_uid and jobset_uid from the producer',
            event=dict(job_id='22ef4b25', event_id='e1', raw={'token':'DO-NOT-PRINT'}),
            progress={'secret':'DO-NOT-PRINT'}))
        self.assertEqual(result['reason_code'], 'init_identity_missing')
        self.assertEqual(result['retry_count'], 1)
        self.assertNotIn('DO-NOT-PRINT', json.dumps(result))
