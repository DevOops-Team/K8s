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
        self.fence.item['heartbeat_at'] = stamp(20)
        self.store = Store(RecoveryTable(), self.fence, clock=lambda: NOW)

    def test_fresh_boundary_blocks_before_claim_without_any_mutation(self):
        for age in (0, 10, 19.999):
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
            self.assertEqual(call['ExpressionAttributeValues'][':site_heartbeat'], stamp(20))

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
        self.assertEqual(policy_config()['heartbeat_timeout_seconds'], 20)
        for value in (False, {'enabled': False}, {'heartbeat_timeout_seconds': True},
                      {'heartbeat_timeout_seconds': 19}, {'heartbeat_timeout_seconds': 3601}):
            with self.assertRaises(ValueError):
                policy_config(value)
        self.assertEqual(policy_config({'heartbeat_timeout_seconds': 600})['heartbeat_timeout_seconds'], 600)

    def test_reason_labels_and_background_eligibility(self):
        for value in HOLDS:
            self.assertEqual(hold_reason_code(value), value)
            self.assertTrue(recheckable(dict(reason=value), NOW))

    def test_refresh_restarts_the_twenty_second_window(self):
        self.fence.item['heartbeat_at'] = stamp(19)
        self.assertEqual(reason(SIGNAL, self.fence.item, NOW, self.store.site_guard), 'site_heartbeat_alive')
        self.fence.item['heartbeat_at'] = stamp(0)
        self.assertEqual(reason(SIGNAL, self.fence.item, NOW+19.999, self.store.site_guard), 'site_heartbeat_alive')
        self.assertIsNone(reason(SIGNAL, self.fence.item, NOW+20, self.store.site_guard))

    def test_expired_heartbeat_without_stop_reports_never_acknowledges_stop(self):
        from integrations.relocation import RelocationClient, STOP_RECORDED_ANNOTATION
        from integrations.relocation_status import RelocationStatusInput
        from integrations.self_fence import SelfFenceInput
        from test_self_fence import rr, fence
        from test_relocation_status import EVENT as execution, NOW as proof_now
        self.assertIsNone(reason(SIGNAL, self.fence.item, NOW, self.store.site_guard))
        current = fence()
        current.pop('self_fence_gen')
        store = Mock()
        store.fencing_record.return_value = current
        request = rr()
        request['status'] = {}
        transport = Mock(return_value=request)
        client = RelocationClient('training', transport,
            self_fence_input=SelfFenceInput(store, lambda: proof_now),
            status_input=RelocationStatusInput(store, 'training', lambda: proof_now, allow_self_fence=True))
        client.refresh(execution, 'rr')
        store.record_relocation_phase.assert_not_called()
        self.assertEqual([c.args[0] for c in transport.call_args_list], ['GET'])
        self.assertNotIn(STOP_RECORDED_ANNOTATION, request['metadata'].get('annotations', {}))

    def test_site_stop_ack_requires_all_rank_reports_and_db_record_first(self):
        from integrations.relocation import RelocationClient, STOP_RECORDED_ANNOTATION
        from integrations.relocation_status import RelocationStatusInput
        from integrations.self_fence import SelfFenceInput, ANNOTATION
        from test_self_fence import rr, fence
        from test_relocation_status import EVENT as execution, NOW as proof_now
        execution = dict(execution, category='site', source='site', suggested_action='fence_evacuate')
        for complete in (False, True):
            store = Mock()
            current = fence()
            if not complete:
                current['self_fence_ranks'] = {0}
            store.fencing_record.return_value = current
            request = rr()
            progress = request['status']['recoveryProgress']
            progress['phase'] = 'OLD_RUN_STOPPED'
            progress.pop('newJobSet')
            evidence = progress['oldRunStopEvidence']
            evidence['kind'] = 'self_fence'
            evidence['checks'][0]['kind'] = 'self_fence'
            attestor = SelfFenceInput(store, lambda: proof_now)
            attestation = attestor(execution, request)
            if not complete:
                self.assertIsNone(attestation)
            else:
                request['metadata']['annotations'] = {ANNOTATION: attestation}
            patches = []
            def transport(method, path, document=None):
                if method == 'PATCH':
                    store.record_relocation_phase.assert_called_once()
                    self.assertEqual(store.record_relocation_phase.call_args.args[1], 'OLD_RUN_STOPPED')
                    patches.append(document)
                return copy.deepcopy(request)
            client = RelocationClient('training', transport,
                status_input=RelocationStatusInput(store, 'training', lambda: proof_now, allow_self_fence=True))
            if complete:
                client.refresh(execution, 'rr')
                self.assertEqual(patches[0]['metadata']['annotations'][STOP_RECORDED_ANNOTATION], 'true')
            else:
                with self.assertRaises(RecoveryBlocked):
                    client.refresh(execution, 'rr')
                store.record_relocation_phase.assert_not_called()
                self.assertEqual(patches, [])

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
            self.fence.item['heartbeat_at'] = stamp(20)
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
        self.fence.item['heartbeat_at'] = stamp(20)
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
