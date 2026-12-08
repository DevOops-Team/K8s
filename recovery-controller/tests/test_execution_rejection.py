"""Refusal and claim are mutually exclusive CAS transitions, not a scan/dedup rule."""
import copy
import unittest
from unittest.mock import Mock
from botocore.exceptions import ClientError
from integrations.dynamodb import Store, ExecutionRejected, RecoveryBlocked
from recovery.workflow import Workflow
from test_fencing import EVENT, FencingTable, RecoveryTable
from test_workflow import MemoryStore, Requests


class AtomicFence(FencingTable):
    def __init__(self):
        super().__init__()
        self.before_write = None

    def update_item(self, **request):
        hook, self.before_write = self.before_write, None
        if hook:
            hook()
        values = request['ExpressionAttributeValues']
        update, condition = request['UpdateExpression'], request['ConditionExpression']
        if update.startswith('SET rejected_generation'):
            generation = values[':generation']
            assert 'attribute_not_exists(recovery_id) OR recovery_from_gen < :generation' in condition
            previous = self.item.get('recovery_from_gen')
            allowed = (self.item.get('generation') == generation
                and self.item.get('rejected_generation') != generation
                and self.item.get('owner') in (None, values[':cluster'])
                and (not self.item.get('recovery_id') or (previous is not None and previous < generation)))
            if not allowed:
                raise ClientError({'Error': {'Code': 'ConditionalCheckFailedException'}}, 'UpdateItem')
            self.calls.append(request)
            self.item.update(rejected_generation=generation, rejected_event_id=values[':event'],
                             rejected_reason=values[':reason'], rejected_at=values[':now'])
            return {}
        if update.startswith(('SET recovery_id', 'SET generation')):
            assert 'attribute_not_exists(rejected_generation) OR rejected_generation <> :old' in condition
            if self.item.get('rejected_generation') == values[':old']:
                raise ClientError({'Error': {'Code': 'ConditionalCheckFailedException'}}, 'UpdateItem')
        return super().update_item(**request)


class ExecutionRejectionTests(unittest.TestCase):
    def setUp(self):
        self.fence = AtomicFence()
        self.store = Store(RecoveryTable(), self.fence, clock=lambda: 123)
        self.refusal = dict(EVENT, event_id='refused')

    def test_rejected_execution_blocks_another_event_without_generation_or_retry_change(self):
        self.assertEqual(self.store.mark_execution_rejected(self.refusal, 'classifier_refuse'), 'recorded')
        baseline = copy.deepcopy(self.fence.item)
        with self.assertRaises(ExecutionRejected):
            self.store.claim(EVENT)
        self.assertEqual(self.fence.item, baseline)
        self.assertNotIn('recovery_id', baseline)
        self.assertEqual(baseline['generation'], 1)
        self.assertNotIn('retry_count', baseline)

    def test_rejection_wins_between_claim_read_and_write(self):
        self.fence.before_write = lambda: self.store.mark_execution_rejected(self.refusal, 'classifier_refuse')
        with self.assertRaises(ExecutionRejected):
            self.store.claim(EVENT)
        self.assertNotIn('recovery_id', self.fence.item)
        self.assertEqual(self.fence.item['generation'], 1)

    def test_claim_wins_between_rejection_read_and_write(self):
        self.fence.before_write = lambda: self.store.claim(EVENT)
        self.assertEqual(self.store.mark_execution_rejected(self.refusal, 'classifier_refuse'), 'recovery_already_started')
        self.assertNotIn('rejected_generation', self.fence.item)
        self.assertEqual(self.fence.item['recovery_id'], EVENT['event_id'])
        self.assertEqual(self.store.claim(EVENT)['generation'], 2)

    def test_replay_preserves_first_refusal(self):
        self.store.mark_execution_rejected(self.refusal, 'first')
        self.assertEqual(self.store.mark_execution_rejected(EVENT, 'second'), 'already_recorded')
        self.assertEqual(self.fence.item['rejected_event_id'], 'refused')
        self.assertEqual(self.fence.item['rejected_reason'], 'first')
        self.assertEqual(len(self.fence.calls), 1)

    def test_old_refusal_does_not_block_new_generation(self):
        self.fence.item.update(generation=2, rejected_generation=1)
        self.assertTrue(self.store.claim(dict(EVENT, generation=2))['claim_pending'])

    def test_new_generation_can_be_rejected_while_parent_recovery_is_tracking_it(self):
        self.fence.item.update(generation=2, recovery_id='parent', recovery_from_gen=1)
        self.assertEqual(self.store.mark_execution_rejected(dict(self.refusal, generation=2), 'code_error'), 'recorded')
        with self.assertRaises(ExecutionRejected):
            self.store.claim(dict(EVENT, generation=2))

    def test_stale_or_missing_identity_does_not_poison_current_execution(self):
        self.assertEqual(self.store.mark_execution_rejected(dict(self.refusal, generation=2), 'code'), 'stale_generation')
        self.assertEqual(self.store.mark_execution_rejected(dict(self.refusal, generation=None), 'code'), 'unbound_identity')
        self.assertEqual(self.fence.calls, [])

    def test_missing_fencing_record_cannot_publish_a_scoped_rejection(self):
        self.fence.item = {}
        with self.assertRaises(RecoveryBlocked):
            self.store.mark_execution_rejected(self.refusal, 'code')

    def test_marker_survives_inbox_failure_and_blocks_a_different_event(self):
        self.store.mark_execution_rejected(self.refusal, 'code')
        # A crash before saving event state does not reopen execution authority.
        recovered = Store(RecoveryTable(), self.fence)
        self.assertEqual(recovered.mark_execution_rejected(self.refusal, 'code'), 'already_recorded')
        with self.assertRaises(ExecutionRejected):
            recovered.claim(EVENT)

    def test_foreign_owner_is_not_poisoned_by_refusal(self):
        self.fence.item['owner'] = 'eks-b'
        self.assertEqual(self.store.mark_execution_rejected(self.refusal, 'code'), 'execution_identity_mismatch')
        self.assertNotIn('rejected_generation', self.fence.item)

    def test_owner_change_during_refusal_is_checked_atomically(self):
        self.fence.before_write = lambda: self.fence.item.update(owner='eks-b')
        self.assertEqual(self.store.mark_execution_rejected(self.refusal, 'code'), 'execution_identity_mismatch')
        self.assertNotIn('rejected_generation', self.fence.item)

    def test_refusal_then_distinct_fault_keeps_first_audit_and_submits_nothing(self):
        memory, requests = MemoryStore(), Requests()
        flow = Workflow(memory, requests, True)
        flow.accept(dict(EVENT, event_id='refused', suggested_action='refuse', source='pod'))
        self.assertEqual(flow.tick(memory.get('refused'))['state'], 'REJECTED')
        flow.accept(dict(EVENT, suggested_action='restart_in_place', source='node'))
        result = flow.tick(memory.get('e1'))
        self.assertEqual((result['state'], result['reason']), ('IGNORED', 'execution_already_rejected'))
        self.assertEqual(memory.get('refused')['state'], 'REJECTED')
        self.assertEqual(requests.calls, [])

    def test_workflow_audits_followup_restart_hold_and_refuse_as_ignored(self):
        for recommendation in ('restart_in_place', 'hold', 'refuse'):
            memory, requests = MemoryStore(), Requests()
            memory.fence.update(generation=1, rejected_generation=1)
            flow = Workflow(memory, requests, True)
            event = dict(EVENT, suggested_action=recommendation, source='pod')
            flow.accept(event)
            result = flow.tick(memory.get('e1'))
            self.assertEqual((result['state'], result['reason']), ('IGNORED', 'execution_already_rejected'))
            self.assertEqual(requests.calls, [])
            self.assertEqual(memory.job['generation'], 1)

    def test_workflow_converts_cas_race_to_ignored(self):
        memory, requests = MemoryStore(), Requests()
        memory.claim = Mock(side_effect=ExecutionRejected('execution_already_rejected'))
        flow = Workflow(memory, requests, True)
        flow.accept(dict(EVENT, suggested_action='restart_in_place', source='pod'))
        self.assertEqual(flow.tick(memory.get('e1'))['reason'], 'execution_already_rejected')
        self.assertEqual(requests.calls, [])


if __name__ == '__main__':
    unittest.main()
