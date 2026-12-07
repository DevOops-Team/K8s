import copy
import unittest
from unittest.mock import Mock
from recovery.hold_recheck import inspect
from recovery.workflow import Workflow
from recovery.retry_policy import Runner
from test_workflow import MemoryStore, Requests, EVENT
from test_hold_resume import Producer


class RecheckTests(unittest.TestCase):
    def setUp(self):
        self.store = MemoryStore()
        self.store.context = Mock(return_value=self.store.job)
        self.store.require_restart_policy = Mock()
        self.store.require_usable_checkpoint = Mock()
        self.requests = Requests()
        self.flow = Workflow(self.store, self.requests, True, clock=lambda:1000)
        self.flow.accept(EVENT)
        self.store.fence = dict(generation=1, owner='eks-a')
        self.store.save('e1', state='HOLD', action='HOLD', reason='registered recovery job metadata missing', published=False)
    def record(self): return self.store.get('e1')
    def approve(self):
        self.store.save('e1',hold_recheck_request=dict(id='approval1',reason=self.record()['reason'],
                        generation=1,actor='arn:operator',note='corrected and verified',expires_at=1500))
    def test_metadata_is_rechecked_without_claim_or_submit(self):
        result=inspect(self.flow,self.record(),1000)
        self.assertEqual(result['state'],'RECEIVED')
        self.assertEqual(self.store.fence['generation'],1)
        self.assertEqual(self.requests.calls,[])
    def test_mismatch_missing_or_other_recovery_stays_held(self):
        for values in ({'generation':2},{'recovery_id':'other'}):
            self.store.fence.update(values)
            self.assertIsNone(inspect(self.flow,self.record(),1000))
            self.store.fence=dict(generation=1)
        self.store.context.return_value=None
        self.assertIsNone(inspect(self.flow,self.record(),1000))
    def test_unapproved_configuration_hold_is_not_retried(self):
        self.store.save('e1',reason='configuration invalid')
        self.assertIsNone(inspect(self.flow,self.record(),1000))
        self.approve()
        self.assertEqual(inspect(self.flow,self.record(),1000)['state'],'RECEIVED')
        self.store.save('e1',hold_recheck_consumed='approval1')
        self.assertIsNone(inspect(self.flow,self.record(),1000))
    def test_expired_or_wrong_generation_approval_rejected(self):
        self.store.save('e1',reason='configuration invalid');self.approve()
        self.assertIsNone(inspect(self.flow,self.record(),1501))
        request=self.record()['hold_recheck_request'];request['generation']=2
        self.store.save('e1',hold_recheck_request=request)
        self.assertIsNone(inspect(self.flow,self.record(),1000))
    def test_cancel_and_observe_never_resume(self):
        self.flow.execute=False
        self.assertIsNone(inspect(self.flow,self.record(),1000))
        self.flow.execute=True;self.store.save('e1',relocation_cancelled=False)
        self.assertIsNone(inspect(self.flow,self.record(),1000))
    def test_capacity_needs_fresh_operator_attestation_and_current_capacity(self):
        self.store.save('e1',reason='straggler_capacity_insufficient')
        self.flow.straggler_hold_reason=Mock(return_value=None)
        self.assertIsNone(inspect(self.flow,self.record(),1000));self.approve()
        self.assertIsNotNone(inspect(self.flow,self.record(),1000))
        self.flow.straggler_hold_reason.return_value='straggler_capacity_insufficient'
        self.assertIsNone(inspect(self.flow,self.record(),1000))
    def test_stop_deadline_cannot_be_bypassed_by_approval(self):
        self.store.save('e1',reason='stage deadline exceeded: GENERATION_ADVANCED',relocation_request='rr',generation=2)
        self.store.fence.update(generation=2,recovery_id='e1',recovery_phase='GENERATION_ADVANCED')
        self.approve()
        self.assertIsNone(inspect(self.flow,self.record(),1000))
    def test_held_evidence_requires_current_identity_and_real_step(self):
        self.store.save('e1',reason='stage deadline exceeded: RESUME',relocation_request='rr',generation=2)
        self.store.fence.update(generation=2,recovery_id='e1',recovery_phase='RESUMING',recovery_from_gen=1,
              recovery_to_gen=2,new_jobset_uid='new-uid',owner='eks-a',recovery_resume_gen=1,recovery_resume_step=1000)
        for meta in (self.store.nodes['placement_evidence'],self.store.nodes['progress']):
            meta.update(observed_at=1000,received_at=1000)
        self.assertEqual(inspect(self.flow,self.record(),1000)['phase'],'RESUMING')
        self.store.nodes['progress']['completed_step']=1000
        self.assertIsNone(inspect(self.flow,self.record(),1000))
        self.store.nodes['progress'].update(completed_step=1001,jobset_uid='wrong')
        self.assertIsNone(inspect(self.flow,self.record(),1000))
    def test_consumption_keeps_original_event_and_outbox(self):
        self.store.save('e1',reason='configuration invalid');self.approve()
        original=copy.deepcopy(self.record()['event'])
        runner=Runner(self.store,self.flow,Producer(),'recovery.action')
        result=runner.poll_held(self.record(),1000,False)
        self.assertEqual(result['hold_recheck_consumed'],'approval1')
        self.assertEqual(result['event'],original)
        self.assertEqual(len(result['pending_results']),1)
        self.assertEqual(result['hold_resume_history'][0]['approval']['actor'],'arn:operator')
        self.assertEqual(self.requests.calls,[])
    def test_corrected_nontransient_init_uses_normal_identity_checks(self):
        event=dict(EVENT, component='ckpt-init',exit_code=4,pod_uid='pod1',jobset_uid='old-uid',detail={'transient':False})
        self.store.events['e1']['event']=event
        self.store.save('e1',reason='init failure is not transient; verify permissions and configuration before retry',
                        failure_class='INIT_NON_TRANSIENT_FAILURE')
        self.approve()
        runner=Runner(self.store,self.flow,Producer(),'recovery.action')
        result=runner.poll_held(self.record(),1000,False)
        self.assertTrue(result['hold_configuration_retry'])
        self.store.nodes.update(jobset_uid='old-uid',placement_generation=1,cluster='eks-a')
        result=self.flow.tick(result)
        self.assertEqual(result['state'],'REQUESTED')
        self.assertFalse(self.record()['event']['detail']['transient'])
    def test_approval_does_not_allow_missing_init_uid(self):
        self.store.events['e1']['event']=dict(EVENT,component='ckpt-init',exit_code=4,detail={'transient':False})
        self.store.save('e1',reason='ckpt-init requires pod_uid and jobset_uid from the producer')
        self.approve()
        runner=Runner(self.store,self.flow,Producer(),'recovery.action')
        result=runner.poll_held(self.record(),1000,False)
        self.assertEqual(self.flow.tick(result)['state'],'HOLD')
        self.assertEqual(self.requests.calls,[])
    def test_latched_failure_is_not_overridden(self):
        self.store.save('e1',reason='trusted restore/training failure: bad checkpoint',relocation_request='rr',generation=2)
        self.store.fence.update(generation=2,recovery_id='e1',recovery_phase='RESUMING')
        self.approve()
        self.assertIsNone(inspect(self.flow,self.record(),1000))
    def test_resume_cas_checks_original_reason_and_approval(self):
        from integrations.dynamodb import Store
        table=Mock();table.update_item.return_value={'Attributes':{'event':EVENT,'state':'RECEIVED'}}
        store=Store(table,Mock());self.approve()
        result=store.resume_hold(self.record(),state='RECEIVED',hold_recheck_consumed='approval1')
        self.assertEqual(result['state'],'RECEIVED')
        args=table.update_item.call_args.kwargs
        self.assertIn('#reason=:reason',args['ConditionExpression'])
        self.assertIn('#hold_recheck_request=:hold_recheck_request',args['ConditionExpression'])
        self.assertEqual(args['ExpressionAttributeValues'][':hold_recheck_request']['id'],'approval1')

class PlacementRecheckTests(unittest.TestCase):
    def setUp(self):
        from integrations.relocation_inputs import RelocationInputs
        self.store = MemoryStore()
        self.store.fence = dict(generation=1, owner='eks-a')
        self.store.nodes = {}
        self.store.context = Mock(return_value=self.store.job)
        self.store.require_restart_policy = Mock()
        self.store.require_usable_checkpoint = Mock()
        self.requests = Requests()
        self.requests.inputs = RelocationInputs(self.store, Mock())
        self.event = dict(EVENT, source='node', node='failed-node', category='infra',
                          suggested_action='isolate_migrate', fault_type='node_hardware')
        self.flow = Workflow(self.store, self.requests, True, clock=lambda:1000)
        self.flow.accept(self.event)
        self.runner = Runner(self.store, self.flow, Producer(), 'recovery.action')

    def tick(self, event_id='e1', now=1000):
        return self.runner.operation(self.store.get(event_id), now, False)

    def publish_placement(self, node='failed-node'):
        self.store.nodes.update(cluster='eks-a', placement_generation=1, gpu_count=1,
                                active_nodes=[node])

    def test_late_matching_placement_reopens_same_inbox_record_once(self):
        from integrations.relocation_inputs import PLACEMENT_WAIT
        from runtime.scheduling import recheckable
        first = self.tick()
        self.assertEqual(first['reason'], PLACEMENT_WAIT)
        self.assertTrue(recheckable(first, 1001))
        self.assertEqual(self.tick(now=1001)['state'], 'HOLD')
        self.assertEqual(self.store.fence['generation'], 1)
        self.assertEqual(self.requests.calls, [])
        self.publish_placement()
        resumed = self.tick(now=1031)
        self.assertEqual(resumed['state'], 'REQUESTED')
        self.assertEqual(resumed['event'], self.event)
        self.assertEqual(len(resumed['pending_results']), 1)
        self.assertEqual(self.store.fence['recovery_id'], 'e1')
        self.assertEqual(len(self.requests.calls), 1)

    def test_late_conflicting_placement_changes_reason_and_does_not_reopen(self):
        from integrations.relocation_inputs import PLACEMENT_MISMATCH
        self.tick()
        self.publish_placement('different-node')
        result = self.tick(now=1031)
        self.assertEqual((result['state'], result['reason']), ('HOLD', PLACEMENT_MISMATCH))
        self.assertEqual(result['hold_reason_code'], 'old_placement_mismatch')
        self.publish_placement()
        self.assertEqual(self.tick(now=1061)['state'], 'HOLD')
        self.assertEqual(self.requests.calls, [])

    def test_new_fault_uses_current_placement_and_links_original_hold(self):
        from integrations.relocation_inputs import PLACEMENT_MISMATCH
        self.publish_placement('actual-node')
        self.assertEqual(self.tick()['reason'], PLACEMENT_MISMATCH)
        self.flow.accept(dict(self.event, node='another-wrong-node', event_id='bad-correction'))
        self.assertEqual(self.tick('bad-correction', 1001)['reason'], PLACEMENT_MISMATCH)
        self.assertEqual(self.requests.calls, [])

        corrected = dict(self.event, node='actual-node', event_id='corrected')
        self.flow.accept(corrected)
        self.assertEqual(self.tick('corrected', 1002)['state'], 'REQUESTED')
        self.store.fence.update(recovery_from_gen=1, recovery_to_gen=2)
        prior = self.tick(now=1032)
        self.assertEqual(prior['state'], 'IGNORED')
        self.assertEqual(prior['related_event_id'], 'corrected')
        self.assertEqual(prior['event'], self.event)
        self.assertEqual(prior['pending_results'][0]['state'], 'HOLD')
        self.assertEqual(len(self.requests.calls), 1)

    def test_placement_arrival_does_not_override_cancellation_or_a_different_recovery(self):
        self.assertEqual(self.tick()['state'], 'HOLD')
        self.publish_placement()
        self.store.nodes['user_stop_generation'] = 1
        self.assertEqual(self.tick(now=1031)['state'], 'HOLD')
        self.store.nodes.pop('user_stop_generation')
        self.store.fence.update(recovery_id='another-recovery')
        self.assertEqual(self.tick(now=1061)['state'], 'HOLD')
        self.assertEqual(self.requests.calls, [])

    def test_corrected_init_uid_is_verified_and_old_hold_is_linked_after_rr(self):
        from runtime.scheduling import recheckable
        self.store.records = lambda: list(self.store.events.values())
        self.publish_placement()
        self.store.nodes['jobset_uid'] = 'actual-manager-uid'
        original = dict(self.event, event_id='init-first', source='backend', component='ckpt-init',
                        exit_code=4, detail={'transient': True}, pod_uid='pod-1', jobset_uid='wrong-manager-uid')
        self.flow.accept(original)
        self.store.save('init-first', created_at=1000)
        first_hold = self.tick('init-first', 1300)
        self.assertEqual(first_hold['failure_class'], 'INIT_IDENTITY_UNVERIFIED')
        self.assertTrue(recheckable(first_hold, 1300))

        corrected = dict(original, event_id='init-corrected', jobset_uid='actual-manager-uid')
        self.flow.accept(corrected)
        self.store.save('init-corrected', created_at=1301)
        self.assertEqual(self.tick('init-corrected', 1301)['state'], 'RECEIVED')
        self.assertEqual(self.tick('init-first', 1330)['state'], 'HOLD')
        self.assertEqual(self.requests.calls, [])

        self.assertEqual(self.tick('init-corrected', 1601)['state'], 'REQUESTED')
        self.store.fence.update(recovery_from_gen=1, recovery_to_gen=2)
        prior = self.tick('init-first', 1631)
        self.assertEqual(prior['state'], 'IGNORED')
        self.assertEqual(prior['reason'], 'init_identity_recovery_superseded')
        self.assertEqual(prior['related_event_id'], 'init-corrected')
        self.assertEqual(prior['event'], original)
        self.assertEqual(len(self.requests.calls), 1)
