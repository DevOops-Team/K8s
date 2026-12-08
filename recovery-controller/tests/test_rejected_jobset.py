"""Refusal delivery is independent of Kafka and never creates a relocation."""
import copy
from decimal import Decimal
import unittest
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.error import HTTPError

from integrations.rejected_jobset import project, STATE, EVENT_ID, GENERATION, REASON
from integrations.relocation import RelocationClient
from recovery.retry_policy import Runner
from runtime.scheduling import Schedule


def record(**values):
    return dict(event=dict(event_id='refuse-1', job_id='abc123', generation=1),
                state='REJECTED', action='NEEDS_CONFIG_FIX', reason='classifier_refuse', **values)


class Store:
    def __init__(self, item):
        self.item = copy.deepcopy(item)
    def get(self, rid):
        return copy.deepcopy(self.item)
    def save(self, rid, **values):
        self.item.update(values)
        return self.get(rid)
    def mark_execution_rejected(self, event, reason):
        return 'recorded'
    def fencing_record(self, job):
        return {'generation': 1}
    def placement(self, job):
        return {'placement_generation': 1, 'jobset_uid': 'uid-1'}


class RejectedJobSetTests(unittest.TestCase):
    def setUp(self):
        self.object = {'metadata': {'name': 'job-abc123-g0001', 'namespace': 'training',
            'uid': 'uid-1', 'resourceVersion': '15', 'annotations': {'unrelated': 'keep'},
            'labels': {'devoops/job-id': 'abc123', 'devoops/generation': '1'}}}
        self.transport = Mock(side_effect=self.request)
        self.client = RelocationClient('training', self.transport)
    def request(self, method, path, document=None):
        if method == 'PATCH':
            self.object['metadata']['annotations'].update(document['metadata']['annotations'])
        return copy.deepcopy(self.object)
    def project(self, item=None, fence=None, placement=None):
        return project(self.client, item or record(), fence or {}, placement or {})
    def runner(self, item=None, execute=True):
        store = Store(item or record())
        producer = Mock()
        producer.produce.side_effect = lambda *a, **kw: kw['on_delivery'](None, None)
        producer.flush.return_value = 0
        runner = Runner(store, SimpleNamespace(execute=execute, executor=self.client), producer, 'result')
        return runner, store, producer
    def test_annotation_contract_and_conditional_management_patch(self):
        self.assertEqual(self.project(), 'recorded')
        method, path, patch = self.transport.call_args.args
        self.assertEqual(method, 'PATCH')
        self.assertEqual(path, '/apis/jobset.x-k8s.io/v1alpha2/namespaces/training/jobsets/job-abc123-g0001')
        self.assertEqual(patch, {'metadata': {'uid': 'uid-1', 'resourceVersion': '15',
            'annotations': {STATE: 'REJECTED', EVENT_ID: 'refuse-1', GENERATION: '1', REASON: 'classifier_refuse'}}})
        self.assertEqual(self.object['metadata']['annotations']['unrelated'], 'keep')
        self.assertTrue(all(c.args[0] in ('GET', 'PATCH') for c in self.transport.call_args_list))
    def test_response_loss_and_second_refusal_do_not_rewrite_marker(self):
        self.project()
        second = record(); second['event']['event_id'] = 'refuse-2'
        self.assertEqual(self.project(second), 'already_recorded')
        self.assertEqual(sum(c.args[0] == 'PATCH' for c in self.transport.call_args_list), 1)
        self.assertEqual(self.object['metadata']['annotations'][EVENT_ID], 'refuse-1')
    def test_stale_generation_never_reads_or_patches_jobset(self):
        self.assertEqual(self.project(fence={'generation': 2}), 'skipped_stale_generation')
        self.assertEqual(self.project(placement={'placement_generation': 2}), 'skipped_stale_generation')
        self.transport.assert_not_called()
    def test_recreated_foreign_or_deleting_jobset_is_not_patched(self):
        for field, value in [('uid', 'other'), ('namespace', 'other'), ('name', 'other'),
                             ('resourceVersion', ''), ('deletionTimestamp', 'now'),
                             ('labels', {'devoops/job-id': 'other', 'devoops/generation': '1'})]:
            with self.subTest(field=field):
                original = copy.deepcopy(self.object)
                self.object['metadata'][field] = value
                self.transport.reset_mock()
                self.assertEqual(self.project(placement={'placement_generation': 1, 'jobset_uid': 'uid-1'}),
                                 'skipped_identity_mismatch')
                self.assertEqual(self.transport.call_count, 1)
                self.object = original
    def test_conflicting_event_uid_is_not_patched(self):
        item = record(); item['event']['jobset_uid'] = 'foreign'
        self.assertEqual(self.project(item, placement={'placement_generation': 1, 'jobset_uid': 'uid-1'}),
                         'skipped_identity_mismatch')
    def test_invalid_identity_cannot_change_api_path(self):
        for job, generation in [('../other', 1), ('', 1), ('abc123', True), ('abc123', 0)]:
            item = record(); item['event'].update(job_id=job, generation=generation)
            self.assertEqual(self.project(item), 'skipped_invalid_identity')
        self.transport.assert_not_called()
    def test_dynamodb_decimal_generation_is_supported(self):
        item = record(); item['event']['generation'] = Decimal('1')
        self.assertEqual(self.project(item, fence={'generation': Decimal('1')}), 'recorded')
    def test_non_rejected_decision_cannot_be_projected_directly(self):
        for state in ('HOLD', 'RECOVERED', 'OBSERVED', 'IGNORED'):
            item = record(); item['state'] = state
            self.assertEqual(self.project(item), 'skipped_non_rejected')
        self.transport.assert_not_called()
    def test_patch_response_loss_is_idempotent_after_runner_restart(self):
        runner, store, producer = self.runner(record(published=True))
        def transport(method, path, document=None):
            result = self.request(method, path, document)
            if method == 'PATCH':
                raise TimeoutError('response lost after apply')
            return result
        self.transport.side_effect = transport
        runner.deliver(store.get('refuse-1'), 10)
        self.assertNotIn('rejected_jobset_done', store.item)
        self.transport.side_effect = self.request
        self.transport.reset_mock()
        runner = Runner(store, runner.workflow, producer, 'result')
        runner.deliver(store.get('refuse-1'), 15)
        self.assertEqual(store.item['rejected_jobset_outcome'], 'already_recorded')
        self.assertEqual(self.transport.call_count, 1)
        self.assertEqual(self.transport.call_args.args[0], 'GET')
    def test_missing_object_is_audited_without_creation(self):
        self.transport.side_effect = HTTPError('url', 404, 'missing', {}, None)
        runner, store, _ = self.runner(record(published=True))
        runner.deliver(store.get('refuse-1'), 10)
        self.assertEqual(store.item['rejected_jobset_outcome'], 'skipped_missing_jobset')
        self.assertTrue(store.item['rejected_jobset_done'])
    def test_patch_failure_does_not_block_kafka_and_retries_after_restart(self):
        self.transport.side_effect = HTTPError('url', 403, 'forbidden', {}, None)
        runner, store, producer = self.runner()
        runner.deliver(store.get('refuse-1'), 10)
        self.assertTrue(store.item['published'])
        self.assertEqual(store.item['state'], 'REJECTED')
        self.assertEqual(store.item['rejected_jobset_next_at'], 15)
        self.assertEqual(store.item['rejected_jobset_error'], 'HTTPError')
        self.transport.side_effect = self.request
        runner = Runner(store, runner.workflow, producer, 'result')
        self.transport.reset_mock()
        runner.deliver(store.get('refuse-1'), 14)
        self.transport.assert_not_called()
        runner.deliver(store.get('refuse-1'), 15)
        self.assertTrue(store.item['rejected_jobset_done'])
        self.assertEqual(producer.produce.call_count, 1)
    def test_kafka_failure_does_not_repeat_successful_annotation(self):
        runner, store, producer = self.runner()
        producer.flush.return_value = 1
        runner.deliver(store.get('refuse-1'), 10)
        self.assertTrue(store.item['rejected_jobset_done'])
        self.assertFalse(store.item.get('published', False))
        self.transport.reset_mock()
        runner.deliver(store.get('refuse-1'), 20)
        self.transport.assert_not_called()
    def test_only_execute_rejected_is_projected_and_cancelled_snapshot_is_ignored(self):
        for state, execute in [('HOLD', True), ('RECOVERED', True), ('OBSERVED', True), ('REJECTED', False)]:
            item = record(published=True); item['state'] = state
            runner, store, _ = self.runner(item, execute)
            runner.deliver(store.get('refuse-1'), 10)
        runner, store, _ = self.runner(record(published=True))
        snapshot = store.get('refuse-1'); store.item['state'] = 'IGNORED'
        runner.deliver(snapshot, 10)
        self.transport.assert_not_called()
    def test_projection_survives_published_outbox_and_has_bounded_fair_scheduling(self):
        a = record(published=True); b = copy.deepcopy(a); b['event']['event_id'] = 'refuse-2'
        schedule = Schedule()
        self.assertEqual(list(schedule.deliveries([a, b], 10, execute=True)), [a])
        self.assertEqual(list(schedule.deliveries([a, b], 15, execute=True)), [b])
        self.assertEqual(list(schedule.deliveries([a], 10, execute=False)), [])
        a['rejected_jobset_next_at'] = 20
        self.assertEqual(list(schedule.deliveries([a], 15, execute=True)), [])
        a.update(rejected_jobset_next_at=0, rejected_jobset_done=True)
        self.assertEqual(list(schedule.deliveries([a], 20, execute=True)), [a])
        a['rejected_execution_done'] = True
        self.assertEqual(list(schedule.deliveries([a], 21, execute=True)), [])

    def test_existing_annotation_delivery_is_backfilled_without_repatch(self):
        runner, store, _ = self.runner(record(published=True, rejected_jobset_done=True))
        store.mark_execution_rejected = Mock(return_value='recorded')
        runner.deliver(store.get('refuse-1'), 10)
        self.assertTrue(store.item['rejected_execution_done'])
        store.mark_execution_rejected.assert_called_once()
        self.transport.assert_not_called()

    def test_backfill_does_not_annotate_an_already_claimed_execution(self):
        runner, store, _ = self.runner(record(published=True))
        store.mark_execution_rejected = Mock(return_value='recovery_already_started')
        runner.deliver(store.get('refuse-1'), 10)
        self.assertEqual(store.item['rejected_jobset_outcome'], 'skipped_recovery_already_started')
        self.transport.assert_not_called()
