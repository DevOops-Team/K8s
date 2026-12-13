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

    def group_recovery(self, advanced=False):
        old=self.event['generation']
        self.store.save('first',recovery_action='RETRY_GROUP')
        self.store.fence.update(recovery_to_gen=old+1,
            recovery_phase='GENERATION_ADVANCED' if advanced else 'CLAIMED',
            generation=old+1 if advanced else old)

    def test_group_links_different_nodes_pods_signals_and_causes(self):
        self.group_recovery()
        for changed in ({'node':'node-2','pod_uid':'pod-2','dedup_key':'second-node'},
                        {'source':'pod','category':'network','raw':{'exit':'lost'},'dedup_key':'other'}):
            record=self.store.get('second'); record['event'].update(changed)
            result=disposition(self.store,record)
            self.assertEqual(result['reason'],LINKED)
            self.assertEqual(result['related_event_id'],'first')

    def test_group_link_precedes_stale_after_generation_advance(self):
        self.group_recovery(advanced=True)
        self.assertEqual(disposition(self.store,self.store.get('second'))['reason'],LINKED)

    def test_all_group_recovery_actions_cover_old_group(self):
        self.group_recovery(advanced=True)
        for action in ('RETRY_GROUP','QUARANTINE_AND_RETRY','FENCE_AND_EVACUATE'):
            self.store.save('first',recovery_action=action)
            self.assertEqual(disposition(self.store,self.store.get('second'))['reason'],LINKED)

    def test_new_generation_other_job_cluster_and_jobset_are_not_linked(self):
        self.group_recovery(advanced=True)
        self.store.events['first']['event']['jobset_uid']='old-jobset'
        for changed in ({'generation':self.event['generation']+1}, {'job_id':'different'},
                        {'cluster':'eks-b'}, {'jobset_uid':'new-jobset'}):
            record=self.store.get('second'); record['event'].update(changed)
            result=disposition(self.store,record)
            self.assertTrue(result is None or result['reason']!=LINKED)

    def test_unknown_scope_cancelled_and_stop_only_recovery_are_not_linked(self):
        self.group_recovery()
        baseline=copy.deepcopy(self.store.events['first'])
        for changed in ({'recovery_action':'stopAndRelease'}, {'relocation_cancelled':False},
                        {'explicit_cancel_request':True}, {'init_stop_requested':True}, {'state':'HOLD'}):
            self.store.events['first']=dict(copy.deepcopy(baseline),**changed)
            record=self.store.get('second'); record['event']['node']='node-2'
            self.assertIsNone(disposition(self.store,record))

    def test_group_link_happens_before_node_input_preparation(self):
        self.group_recovery(advanced=True)
        self.store.events['second']['event']['node']='node-2'
        self.flow.refresh_relocation_inputs=Mock(side_effect=AssertionError('should not prepare inputs'))
        self.store.claim=Mock(side_effect=AssertionError('should not claim'))
        result=self.flow.tick(self.store.get('second'))
        self.assertEqual(result['reason'],LINKED)
        self.store.claim.assert_not_called()
        self.assertEqual(self.flow.executor.calls,[])

    def test_existing_cross_node_hold_links_without_changing_fence(self):
        self.group_recovery(advanced=True)
        self.store.events['second']['event'].update(node='node-2',pod_uid='pod-2',dedup_key='other')
        self.store.save('second',state='HOLD',action='HOLD',reason=LOCK_REASON,published=True)
        before=copy.deepcopy(self.store.fence)
        result=Runner(self.store,self.flow,Producer(),'recovery.action').poll_held(self.store.get('second'),1000,False)
        self.assertEqual(result['reason'],LINKED)
        self.assertEqual(self.store.fence,before)

class ScheduledLockHoldTests(unittest.TestCase):
    setUp = DispositionTests.setUp
    group_recovery = DispositionTests.group_recovery

    def held(self):
        return self.store.save('second', state='HOLD', action='HOLD', reason=LOCK_REASON, published=True)

    def test_scheduler_links_covered_group_without_new_execution(self):
        from runtime.scheduling import Schedule
        self.group_recovery(advanced=True)
        held = self.held()
        before = copy.deepcopy(self.store.fence)
        schedule = Schedule()
        selected = schedule.operations([held], {}, 1000, True)
        self.assertEqual(len(selected), 1)
        result = Runner(self.store, self.flow, Producer(), 'recovery.action').operation(selected[0][0], 1000, False)
        self.assertEqual((result['state'], result['reason'], result['related_event_id']), ('IGNORED', LINKED, 'first'))
        self.assertEqual(result['result_sequence'], 1)
        self.assertEqual(self.store.fence, before)
        self.assertEqual(self.flow.executor.calls, [])
        self.assertEqual(schedule.operations([result], {}, 1030, True), [])

    def test_unknown_relation_stays_hold_and_rechecks_after_cooldown(self):
        from runtime.scheduling import Schedule
        self.store.events['first']['event']['node'] = 'different'
        held = self.held()
        schedule = Schedule()
        self.assertEqual(len(schedule.operations([held], {}, 1000, True)), 1)
        result = Runner(self.store, self.flow, Producer(), 'recovery.action').poll_held(held, 1000, False)
        self.assertEqual(result['state'], 'HOLD')
        self.assertEqual(schedule.operations([result], {}, 1029, True), [])
        self.assertEqual(len(schedule.operations([result], {}, 1030, True)), 1)
        self.assertEqual(self.flow.executor.calls, [])

    def test_lookup_failure_backs_off_without_closing_hold(self):
        from runtime.scheduling import Schedule
        held = self.held()
        self.store.fencing_record = Mock(side_effect=TimeoutError())
        result = Runner(self.store, self.flow, Producer(), 'recovery.action').poll_held(held, 1000, False)
        self.assertEqual(result['state'], 'HOLD')
        self.assertEqual(result['hold_poll_error'], 'TimeoutError')
        self.assertGreater(result['hold_poll_next_at'], 1000)
        self.assertEqual(Schedule().operations([result], {}, 1000, True), [])
        self.assertEqual(self.flow.executor.calls, [])

    def test_old_generation_closes_stale_without_releasing_authority(self):
        self.store.fence['generation'] += 1
        before = copy.deepcopy(self.store.fence)
        result = Runner(self.store, self.flow, Producer(), 'recovery.action').poll_held(self.held(), 1000, False)
        self.assertEqual((result['state'], result['reason']), ('STALE', STALE))
        self.assertEqual(self.store.fence, before)

    def test_backlog_is_bounded_and_observe_and_retired_do_not_poll(self):
        from runtime.scheduling import Schedule
        held = self.held()
        backlog = [dict(held, event=dict(held['event'], event_id='h'+str(i))) for i in range(50)]
        new = dict(held, state='RECEIVED', event=dict(held['event'], event_id='new'))
        active = dict(held, state='REQUESTED', event=dict(held['event'], event_id='active'))
        selected = Schedule().operations(backlog+[active,new], {}, 1000, True)
        self.assertEqual([r['event']['event_id'] for r,_ in selected[:2]], ['new','active'])
        self.assertEqual(len(selected), 3)
        self.assertEqual(Schedule().operations(backlog, {}, 1000, False), [])
        self.assertEqual(Schedule().operations([dict(held,hold_recheck_retired=True)], {}, 1000, True), [])
