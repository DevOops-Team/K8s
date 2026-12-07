import copy
import unittest
from datetime import datetime, timezone
from unittest.mock import Mock

from integrations.dynamodb import Store, RecoveryBlocked
from recovery.site_guard import reason, policy_config, HOLDS
from recovery.hold_reason import hold_reason_code
from recovery.hold_recheck import inspect
from recovery.workflow import Workflow
from runtime.scheduling import recheckable
from test_fencing import RecoveryTable, FencingTable, EVENT
from test_init_failure import ConnectedStore
from test_workflow import Requests

NOW = datetime(2026, 12, 7, tzinfo=timezone.utc).timestamp()
SIGNAL = dict(EVENT, category='site', source='site', suggested_action='fence_evacuate')


def stamp(age):
    return datetime.fromtimestamp(NOW-age, timezone.utc).isoformat()


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.fence = FencingTable()
        self.fence.item['heartbeat_at'] = stamp(301)
        self.store = Store(RecoveryTable(), self.fence, clock=lambda: NOW)

    def test_fresh_boundary_blocks_before_claim_without_any_mutation(self):
        for age in (0, 10, 300):
            self.fence.item['heartbeat_at'] = stamp(age)
            before = copy.deepcopy(self.fence.item)
            with self.assertRaisesRegex(RecoveryBlocked, 'site_heartbeat_alive'):
                self.store.claim(SIGNAL)
            self.assertEqual(self.fence.item, before)
            self.assertEqual(self.fence.calls, [])
            self.assertEqual(self.store.table.calls, [])

    def test_missing_invalid_future_owner_generation_are_unknown(self):
        for changes in ({'heartbeat_at': None}, {'heartbeat_at': 'bad'},
                        {'heartbeat_at': 123}, {'heartbeat_at': stamp(-1)},
                        {'heartbeat_at': '2026-12-06T00:00:00'},
                        {'heartbeat_at': '2026-12-06T00:00:00+09:00'},
                        {'owner': None}, {'owner': 'eks-b'}, {'generation': 2}):
            with self.subTest(changes=changes):
                self.assertEqual(reason(SIGNAL, dict(self.fence.item, **changes), NOW,
                                        self.store.site_guard), 'site_heartbeat_unknown')

    def test_stale_claim_and_advance_lock_same_heartbeat(self):
        self.assertTrue(self.store.claim(SIGNAL)['claim_pending'])
        self.assertEqual(self.fence.item['generation'], 1)
        self.assertEqual(self.store.claim(SIGNAL)['generation'], 2)
        self.assertEqual(self.fence.item['recovery_phase'], 'GENERATION_ADVANCED')
        for call in self.fence.calls:
            self.assertIn('heartbeat_at = :site_heartbeat', call['ConditionExpression'])
            self.assertIn('#owner = :source', call['ConditionExpression'])
            self.assertEqual(call['ExpressionAttributeValues'][':site_heartbeat'], stamp(301))

    def test_fresh_heartbeat_after_claim_blocks_generation_and_retry_increment(self):
        self.store.claim(SIGNAL)
        self.fence.item['heartbeat_at'] = stamp(1)
        before = copy.deepcopy(self.fence.item)
        with self.assertRaisesRegex(RecoveryBlocked, 'site_heartbeat_alive'):
            self.store.claim(SIGNAL)
        self.assertEqual(self.fence.item, before)
        self.assertEqual(len(self.fence.calls), 1)

    def test_heartbeat_race_rejects_both_cas_writes(self):
        for claimed in (False, True):
            self.setUp()
            if claimed:
                self.store.claim(SIGNAL)
            original = self.fence.update_item
            def concurrent(**kw):
                self.fence.item['heartbeat_at'] = stamp(0)
                self.assertIn('heartbeat_at = :site_heartbeat', kw['ConditionExpression'])
                if self.fence.item['heartbeat_at'] != kw['ExpressionAttributeValues'][':site_heartbeat']:
                    raise RuntimeError('ConditionalCheckFailedException')
                return original(**kw)
            self.fence.update_item = concurrent
            with self.assertRaisesRegex(RuntimeError, 'ConditionalCheckFailed'):
                self.store.claim(SIGNAL)
            self.assertEqual(self.fence.item['generation'], 1)
            self.assertNotIn('retry_count', self.fence.item)

    def test_missing_and_unreadable_fencing_do_not_authorize_evacuation(self):
        for value in ({}, ConnectionError('unreachable')):
            self.fence.get_item = Mock(**({'side_effect': value} if isinstance(value, Exception)
                                          else {'return_value': value}))
            with self.assertRaisesRegex(RecoveryBlocked, 'site_heartbeat_unknown'):
                self.store.claim(SIGNAL)
            self.assertEqual(self.fence.calls, [])

    def test_advanced_replay_does_not_apply_old_heartbeat_to_new_execution(self):
        self.store.claim(SIGNAL)
        self.store.claim(SIGNAL)
        self.fence.item.update(owner='eks-b', heartbeat_at=stamp(0))
        self.assertEqual(self.store.claim(SIGNAL)['generation'], 2)
        self.assertEqual(len(self.fence.calls), 2)

    def test_non_site_policy_has_no_new_heartbeat_requirement(self):
        self.fence.item['heartbeat_at'] = 'invalid'
        self.store.claim(EVENT)
        self.assertEqual(self.store.claim(EVENT)['generation'], 2)
        self.assertNotIn(':site_heartbeat', self.fence.calls[-1]['ExpressionAttributeValues'])

    def test_config_is_mandatory_gate_with_bounded_timeout(self):
        self.assertEqual(policy_config()['heartbeat_timeout_seconds'], 300)
        for value in (False, {'enabled': False}, {'heartbeat_timeout_seconds': True},
                      {'heartbeat_timeout_seconds': 120}, {'heartbeat_timeout_seconds': 3601}):
            with self.assertRaises(ValueError):
                policy_config(value)
        self.assertEqual(policy_config({'heartbeat_timeout_seconds': 600})['heartbeat_timeout_seconds'], 600)

    def test_reason_labels_and_background_eligibility(self):
        for value in HOLDS:
            self.assertEqual(hold_reason_code(value), value)
            self.assertTrue(recheckable(dict(reason=value), NOW))

    def test_held_same_event_rechecks_without_new_signal_or_claim_side_effects(self):
        for claimed in (False, True):
            self.setUp()
            if claimed:
                self.store.claim(SIGNAL)
            workflow = Mock(store=self.store, execute=True)
            workflow.recovery_action.return_value = 'FENCE_AND_EVACUATE'
            record = dict(event=SIGNAL, state='HOLD', reason='site_heartbeat_alive')
            self.fence.item['heartbeat_at'] = stamp(0)
            self.assertIsNone(inspect(workflow, record, NOW))
            self.fence.item['heartbeat_at'] = stamp(301)
            before = copy.deepcopy(self.fence.item)
            result = inspect(workflow, record, NOW)
            self.assertEqual(result['state'], 'CLAIMED' if claimed else 'RECEIVED')
            self.assertEqual(result['generation'], 1)
            self.assertEqual(self.fence.item, before)

    def test_recheck_rejects_other_authority_generation_or_already_submitted(self):
        workflow = Mock(store=self.store, execute=True)
        record = dict(event=SIGNAL, state='HOLD', reason='site_heartbeat_unknown')
        for changes in ({'recovery_id': 'other'}, {'generation': 2}):
            original = copy.deepcopy(self.fence.item)
            self.fence.item.update(changes)
            self.assertIsNone(inspect(workflow, record, NOW))
            self.fence.item = original

    def test_workflow_alive_holds_without_rr_and_stale_reuses_same_event(self):
        connected = ConnectedStore()
        connected.adapter = self.store
        connected.fencing = self.fence
        connected.require_site_inactive = self.store.require_site_inactive
        connected.site_guard = self.store.site_guard
        requests = Requests()
        workflow = Workflow(connected, requests, True)
        self.fence.item['heartbeat_at'] = stamp(0)
        workflow.accept(SIGNAL)
        record = workflow.tick(connected.get(SIGNAL['event_id']))
        self.assertEqual((record['state'], record['reason']), ('HOLD', 'site_heartbeat_alive'))
        self.assertEqual(requests.calls, [])
        self.assertEqual(self.fence.item['generation'], 1)
        self.fence.item['heartbeat_at'] = stamp(301)
        progress = inspect(workflow, record, NOW)
        connected.save(SIGNAL['event_id'], state=progress['state'])
        record = workflow.tick(connected.get(SIGNAL['event_id']))
        self.assertEqual(record['state'], 'CLAIMED')
        record = workflow.tick(record)
        self.assertEqual(record['state'], 'REQUESTED')
        self.assertEqual(len(requests.calls), 1)
        self.assertEqual(self.fence.item['generation'], 2)


if __name__ == '__main__':
    unittest.main()
