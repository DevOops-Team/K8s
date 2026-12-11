import copy
import unittest
from unittest.mock import Mock
from recovery.event_disposition import disposition, LOCK_REASON, LINKED, STALE
from recovery.retry_policy import Runner
from test_workflow import MemoryStore, Requests, EVENT
from recovery.workflow import Workflow
from test_hold_resume import Producer

class DispositionTests(unittest.TestCase):
    def setUp(self):
        self.store = MemoryStore()
        self.store.records = lambda: list(self.store.events.values())
        self.event = dict(EVENT, event_id='second', dedup_key='same-signal')
        self.flow = Workflow(self.store, Requests(), True)
        self.flow.accept(self.event)
        self.flow.accept(dict(self.event, event_id='first'))
        self.store.save('first', state='CLAIMED')
        self.store.fence = dict(generation=self.event['generation'], recovery_id='first',
                                recovery_from_gen=self.event['generation'])
    def test_exact_duplicate_links_existing_recovery(self):
        self.assertEqual(disposition(self.store, self.store.get('second')),
            dict(state='IGNORED', action='NONE', reason=LINKED, related_event_id='first'))
    def test_changed_fault_and_inactive_recovery_stay_held(self):
        for changed in ({'node':'another'}, {'pod_uid':'new-pod'}, {'category':'app'}, {'dedup_key':'different'}):
            record = self.store.get('second'); record['event'].update(changed)
            self.assertIsNone(disposition(self.store, record))
        self.store.save('first', state='HOLD')
        self.assertIsNone(disposition(self.store, self.store.get('second')))
    def test_missing_record_stays_held(self):
        del self.store.events['first']
        self.assertIsNone(disposition(self.store, self.store.get('second')))
    def test_old_generation_but_not_own_replay_or_future(self):
        record = self.store.get('second'); self.store.fence['generation'] += 1
        self.assertEqual(disposition(self.store, record)['reason'], STALE)
        self.store.fence['recovery_id'] = 'second'
        self.assertIsNone(disposition(self.store, record))
        self.store.fence.update(recovery_id='first', generation=0)
        self.assertIsNone(disposition(self.store, record))
    def test_existing_rr_or_pending_stop_is_never_discarded(self):
        for values in ({'relocation_request':'rr'}, {'vpn_stop_pending':True}, {'init_stop_pending':True}):
            self.assertIsNone(disposition(self.store, dict(self.store.get('second'), **values)))
    def test_existing_hold_creates_new_result_without_losing_unpublished_history(self):
        self.store.save('second', state='HOLD', action='HOLD', reason=LOCK_REASON, published=False)
        runner = Runner(self.store, self.flow, Producer(), 'recovery.action')
        before = copy.deepcopy(self.store.fence)
        result = runner.poll_held(self.store.get('second'), 1000, False)
        self.assertEqual(result['state'], 'IGNORED')
        self.assertEqual(result['related_event_id'], 'first')
        self.assertEqual(result['result_sequence'], 1)
        self.assertEqual(result['pending_results'][0]['state'], 'HOLD')
        self.assertEqual(self.store.fence, before)
        self.assertEqual(self.flow.executor.calls, [])
    def test_initial_conflict_links(self):
        from integrations.dynamodb import RecoveryBlocked
        self.store.claim = Mock(side_effect=RecoveryBlocked(LOCK_REASON))
        self.flow.refresh_relocation_inputs = Mock(return_value=None)
        result = self.flow.tick(self.store.get('second'))
        self.assertEqual(result['reason'], LINKED)
