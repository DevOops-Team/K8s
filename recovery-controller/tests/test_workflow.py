import copy
import unittest
import time
from recovery.workflow import Workflow
from test_fencing import EVENT as BASE_EVENT

EVENT = dict(BASE_EVENT, fault_type='node_hardware')


class MemoryStore:
    def mark_execution_rejected(self, event, reason):
        self.fence.update(generation=event.get('generation'), rejected_generation=event.get('generation'),
                          rejected_event_id=event.get('event_id'))
        return 'recorded'

    def __init__(self):
        self.events = {}
        self.job = dict(resume_gen=1, resume_step=1000, generation=1, cluster='eks-a', gpu_count=1,
                        jobset_uri='s3://bucket/code/j1/jobset.json', jobset_sha256='a'*64)
        self.fence = {}
        self.nodes = dict(placement_generation=2, cluster='eks-a', active_nodes=['new'],
                          progress=dict(recovery_id='e1',generation=2,cluster='eks-a',
                                        jobset_uid='new-uid',checkpoint_loaded=True,
                                        restored_gen=1,restored_step=1000,completed_step=1200))
        now = int(time.time())
        self.nodes.update(recovery_id='e1', jobset_uid='new-uid',
            placement_evidence=dict(schema_version=1,event_id='placement-1',producer='scheduling',observed_at=now,received_at=now))
        self.nodes['progress'].update(schema_version=1,event_id='progress-1',producer='training',
                                      observed_at=now,received_at=now,outcome='succeeded')
    def accept(self, event, digest):
        old = self.events.get(event['event_id'])
        if old:
            if old['digest'] != digest:
                raise ValueError('collision')
            return
        self.events[event['event_id']] = dict(event=copy.deepcopy(event), digest=digest, state='RECEIVED')
    def get(self, rid):
        return copy.deepcopy(self.events[rid])
    def save(self, rid, **values):
        self.events[rid].update(values)
        return self.get(rid)
    def claim(self, event):
        if self.job.get('recovery_id') == event['event_id']:
            return self.job.copy()
        if self.job['generation'] != event['generation']:
            return None
        self.job.update(generation=2, recovery_id=event['event_id'])
        self.fence.update(generation=2, recovery_id=event['event_id'], recovery_phase='GENERATION_ADVANCED',new_jobset_uid='new-uid')
        return self.job.copy()
    def fencing_record(self, _):
        return self.fence.copy()
    def placement(self, _):
        return self.nodes.copy()
    def resuming(self, event, generation):
        self.fence['recovery_phase'] = 'RESUMING'


class Requests:
    def __init__(self):
        self.calls = []
        self.fail = False
        self.stop_calls = []
    def stop_for_hold(self, event):
        self.stop_calls.append(event.copy())
        if self.fail:
            raise TimeoutError()
        return 'recovery-stable'
    def refresh_for_hold(self, event, name):
        pass
    def submit(self, event, action):
        self.calls.append((event.copy(), action))
        if self.fail:
            raise TimeoutError()
        return 'recovery-stable'


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.store = MemoryStore()
        self.requests = Requests()
        self.flow = Workflow(self.store, self.requests, True)
        self.flow.accept(EVENT)
    def tick(self):
        return self.flow.tick(self.store.get('e1'))
    def test_completes_on_training_progress_before_new_checkpoint(self):
        self.assertEqual(self.tick()['state'], 'REQUESTED')
        self.assertEqual(self.tick()['state'], 'REQUESTED')
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='eks-a',
                                approved_gen=1,approved_step=1000)
        self.store.nodes['progress']['completed_step']=1000
        self.assertEqual(self.tick()['state'], 'RESUMING')
        self.store.nodes['progress']['completed_step']=1001
        self.assertEqual(self.tick()['state'], 'RECOVERED')
        self.assertEqual(self.store.fence['approved_gen'],1)
        self.assertEqual(self.store.fence['approved_step'],1000)
        self.assertEqual(self.requests.calls[0][1], 'moveToSpare')
    def test_bad_primary_node_is_held_before_fencing_claim(self):
        from integrations.dynamodb import RecoveryBlocked
        from unittest.mock import Mock
        inputs = Mock()
        inputs.prepare_failed_nodes.side_effect = RecoveryBlocked('fault node outside matching old placement')
        self.requests.inputs = inputs
        result = self.tick()
        self.assertEqual((result['state'], result['action']), ('HOLD', 'HOLD'))
        self.assertEqual(self.store.job['generation'], 1)
        self.assertEqual(self.requests.calls, [])
        inputs.prepare_failed_nodes.assert_called_once()

    def test_node_snapshot_is_prepared_before_generation_advance(self):
        from unittest.mock import Mock
        inputs = Mock()
        inputs.prepare_failed_nodes.side_effect = lambda event: self.assertEqual(self.store.job['generation'], 1)
        self.requests.inputs = inputs
        self.assertEqual(self.tick()['state'], 'REQUESTED')
        inputs.prepare_failed_nodes.assert_called_once()

    def test_post_fencing_blocked_submit_is_held_without_rollback(self):
        from integrations.dynamodb import RecoveryBlocked
        from unittest.mock import Mock
        self.requests.inputs = Mock()
        self.requests.submit = Mock(side_effect=RecoveryBlocked('original JobSet digest mismatch'))
        result = self.tick()
        self.assertEqual((result['state'], result['action']), ('HOLD', 'HOLD'))
        self.assertEqual(result['generation'], 2)
        self.assertEqual(self.store.job['generation'], 2)
        self.assertEqual(self.store.fence['recovery_id'], 'e1')
        self.assertEqual(self.tick()['state'], 'HOLD')
        self.requests.submit.assert_called_once()

    def test_lost_create_response_reuses_id_and_generation(self):
        self.requests.fail = True
        with self.assertRaises(TimeoutError):
            self.tick()
        self.requests.fail = False
        self.assertEqual(self.tick()['state'], 'REQUESTED')
        self.assertEqual(self.store.job['generation'], 2)
        self.assertEqual(self.requests.calls[0], self.requests.calls[1])
    def test_hold_refuse_none_never_claim_or_submit(self):
        for recommendation, state in [('hold','HOLD'), ('refuse','REJECTED'), ('none','IGNORED')]:
            event = dict(EVENT, event_id=recommendation, suggested_action=recommendation)
            self.flow.accept(event)
            self.assertEqual(self.flow.tick(self.store.get(recommendation))['state'], state)
        self.assertEqual(self.store.job['generation'], 1)
        self.assertEqual(self.requests.calls, [])
    def test_site_without_node_creates_evacuation_request(self):
        self.store.events['e1']['event'].update(fault_type='az_failure', node=None)
        self.assertEqual(self.tick()['state'], 'REQUESTED')
        self.assertEqual(self.requests.calls[0][1], 'evacuateCluster')
    def test_preemptive_claims_before_spare_request_and_resumes_approved_step(self):
        self.store.events['e1']['event']['suggested_action'] = 'evacuate_preemptive'
        submit = self.requests.submit
        def check_generation_before_submit(event, action):
            self.assertEqual(self.store.fence['generation'], 2)
            self.assertEqual(self.store.fence['recovery_phase'], 'GENERATION_ADVANCED')
            self.assertEqual(event['generation'], 1)  # Relocator must stop the old run.
            return submit(event, action)
        self.requests.submit = check_generation_before_submit
        result = self.tick()
        self.assertEqual(result['state'], 'REQUESTED')
        self.assertEqual(result['action'], 'QUARANTINE_AND_RETRY')
        self.assertEqual(self.requests.calls[0][1], 'moveToSpare')
        self.assertEqual(self.tick()['state'], 'REQUESTED')  # Old-run stop not confirmed.
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='eks-a',
                                approved_gen=1, approved_step=1000)
        self.assertEqual(self.tick()['state'], 'RECOVERED')
        self.assertEqual(self.store.fence['approved_step'], 1000)

    def test_preemptive_requires_target_node_before_claim(self):
        with self.assertRaises(ValueError):
            self.flow.accept(dict(EVENT, suggested_action='evacuate_preemptive', node=None))
        self.assertEqual(self.store.job['generation'], 1)
        self.assertEqual(self.requests.calls, [])

    def test_cross_cluster_owner_without_matching_evidence_does_not_complete(self):
        self.store.events['e1']['event']['suggested_action'] = 'evacuate_preemptive'
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='eks-b')
        self.assertEqual(self.tick()['state'], 'RESUMING')

    def test_node_recovery_can_complete_in_another_cluster(self):
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='eks-b')
        self.store.nodes.update(cluster='eks-b', active_nodes=[EVENT['node']])
        self.store.nodes['progress']['cluster'] = 'eks-b'
        result = self.tick()
        self.assertEqual(result['state'], 'RECOVERED')
        self.assertEqual(result['target_cluster'], 'eks-b')
        self.assertEqual(self.requests.calls[0][1], 'moveToSpare')

    def test_restart_in_place_can_complete_in_another_cluster(self):
        self.store.events['e1']['event']['suggested_action'] = 'restart_in_place'
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='eks-b')
        self.store.nodes['cluster'] = 'eks-b'
        self.store.nodes['progress']['cluster'] = 'eks-b'
        self.assertEqual(self.tick()['state'], 'RECOVERED')
        self.assertEqual(self.requests.calls[0][1], 'restartInPlace')

    def test_failed_node_still_excluded_inside_source_cluster(self):
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='eks-a')
        self.store.nodes['active_nodes'] = [EVENT['node']]
        self.assertEqual(self.tick()['state'], 'RESUMING')

    def test_cluster_evacuation_cannot_return_to_failed_source(self):
        self.store.events['e1']['event'].update(fault_type='az_failure', node=None)
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='eks-a')
        self.assertEqual(self.tick()['state'], 'HOLD')

    def test_no_fresh_placement_cannot_complete(self):
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='eks-a', approved_gen=2)
        self.store.nodes['placement_generation'] = 1
        self.assertEqual(self.tick()['state'], 'RESUMING')
    def test_stale_event_and_observe_cannot_submit(self):
        self.store.job['generation'] = 3
        self.assertEqual(self.tick()['state'], 'STALE')
        self.assertEqual(self.requests.calls, [])
    def test_conflicting_id_rejected(self):
        with self.assertRaises(ValueError):
            self.flow.accept(dict(EVENT, node='different'))
    def test_missing_node_rejected_for_node_action(self):
        with self.assertRaises(ValueError):
            self.flow.accept(dict(EVENT, node=None))

    def test_node_loss_with_restart_recommendation_requests_restart_in_place(self):
        event = dict(EVENT, event_id='node-loss', source='node',
                     category='infra', suggested_action='restart_in_place')
        self.flow.accept(event)
        self.flow.tick(self.store.events['node-loss'])
        self.assertEqual(self.requests.calls, [(event, 'restartInPlace')])
        self.assertEqual(self.store.events['node-loss']['recovery_action'], 'RETRY_GROUP')
        self.assertEqual(self.store.events['node-loss']['routing_reason'], 'native_node_restart_unpinned')

    def test_node_loss_without_target_holds_before_claim(self):
        event = dict(EVENT, event_id='node-loss', source='node', node=None,
                     category='infra', suggested_action='restart_in_place')
        self.flow.accept(event)
        result = self.flow.tick(self.store.events['node-loss'])
        self.assertEqual(result['state'], 'HOLD')
        self.assertEqual(self.store.job['generation'], 1)
        self.assertEqual(self.requests.calls, [])

    def test_pod_failure_without_node_requests_group_restart(self):
        event = dict(EVENT, event_id='pod-fault', node=None, source='pod',
                     category='app', suggested_action='restart_in_place')
        self.flow.accept(event)
        self.flow.tick(self.store.events['pod-fault'])
        self.assertEqual(self.requests.calls, [(event, 'restartInPlace')])

    def test_same_step_reapproval_is_not_progress(self):
        self.tick()
        self.store.nodes['progress']['completed_step'] = 1000
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='eks-a',
                                approved_gen=2, approved_step=1200)
        self.assertEqual(self.tick()['state'], 'RESUMING')

    def test_unknown_owner_does_not_complete(self):
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='other',
                                approved_gen=2, approved_step=1200)
        self.assertEqual(self.tick()['state'], 'REQUESTED')

    def test_invalid_job_name_is_rejected_before_claim(self):
        with self.assertRaises(ValueError):
            self.flow.accept(dict(EVENT, job_id='../wrong'))
        self.assertEqual(self.store.job['generation'], 1)

    def test_legacy_review_is_migrated_to_hold_without_execution(self):
        self.store.events['e1'].update(state='REVIEW',reason='manual inspection')
        result=self.tick()
        self.assertEqual(result['state'],'HOLD')
        self.assertEqual(result['reason'],'manual inspection')
        self.assertEqual(self.requests.calls,[])

    def test_monitoring_hold_blocks_new_recovery_and_keeps_input_pending(self):
        record=self.flow.tick(self.store.get('e1'), monitoring_hold=True)
        self.assertEqual(record['state'],'RECEIVED')
        self.assertEqual(self.store.job['generation'],1)
        self.assertEqual(self.requests.calls,[])
        self.assertEqual(self.tick()['state'],'REQUESTED')

    def test_monitoring_hold_does_not_interrupt_existing_recovery(self):
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED',owner='eks-a',
                                approved_gen=2,approved_step=1200)
        record=self.flow.tick(self.store.get('e1'), monitoring_hold=True)
        self.assertEqual(record['state'],'RECOVERED')

    def test_approved_checkpoint_without_progress_is_not_completion(self):
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED',owner='eks-a',
                                approved_gen=2,approved_step=1500)
        self.store.nodes.pop('progress')
        self.assertEqual(self.tick()['state'],'RESUMING')

    def test_progress_must_match_recovery_generation_jobset_and_restore(self):
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED',owner='eks-a')
        for field,value in [('recovery_id','other'),('generation',1),('jobset_uid','old-uid'),
                            ('cluster','eks-b'),('restored_step',999),('checkpoint_loaded',False),
                            ('completed_step',True),('completed_step',1000.5)]:
            original=self.store.nodes['progress'].copy()
            self.store.nodes['progress'][field]=value
            self.assertEqual(self.tick()['state'],'RESUMING')
            self.store.nodes['progress']=original

    def test_claimed_is_recorded_before_any_relocation_request(self):
        actual_claim=self.store.claim
        pending=[True]
        def claim(event):
            if pending:
                pending.pop()
                return dict(self.store.job,claim_pending=True)
            return actual_claim(event)
        self.store.claim=claim
        self.assertEqual(self.tick()['state'],'CLAIMED')
        self.assertEqual(self.requests.calls,[])
        self.assertEqual(self.tick()['state'],'REQUESTED')

    def test_nodes_must_be_a_list(self):
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED',owner='eks-a')
        self.store.nodes['active_nodes']='x'
        self.assertEqual(self.tick()['state'],'RESUMING')

    def test_scratch_requires_actual_start_and_step_evidence(self):
        self.store.job.update(resume_gen=None,resume_step=0,allow_restart_from_scratch=True,
                              checkpoint_warning='NO_APPROVED_CHECKPOINT_RESTART_FROM_SCRATCH')
        self.tick()
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED',owner='eks-a')
        progress=self.store.nodes['progress']
        progress.update(restored_gen=None,restored_step=0,completed_step=1)
        self.assertEqual(self.tick()['state'],'RESUMING')
        progress['started_from_scratch']=True
        result=self.tick()
        self.assertEqual(result['state'],'RECOVERED')
        self.assertEqual(result['checkpoint_warning'],'NO_APPROVED_CHECKPOINT_RESTART_FROM_SCRATCH')


class StragglerWorkflowTests(unittest.TestCase):
    def test_only_verified_straggler_with_spare_submits_relocation(self):
        from unittest.mock import Mock

        event = dict(EVENT, category='straggler', suggested_action='evacuate_preemptive',
                     collector_healthy=True, straggler_evidence={
                         'duration_seconds': 180, 'cause_node': EVENT['node'],
                         'estimated_gain_seconds': 120,
                     })
        for case, expected in (
            ('disabled', 'straggler_auto_migration_disabled'),
            ('used', 'straggler_migration_limit'),
            ('missing_evidence', 'straggler_evidence_incomplete'),
            ('short_duration', 'straggler_evidence_incomplete'),
            ('unreachable', 'straggler_capacity_unknown'),
            ('insufficient', 'straggler_capacity_insufficient'),
            ('available', None),
            ('available_legacy_duration', None),
        ):
            with self.subTest(case=case):
                store, requests = MemoryStore(), Requests()
                store.nodes['gpu_count'] = 4
                capacity = Mock()
                capacity.check.return_value = expected is None
                if case == 'unreachable':
                    capacity.check.side_effect = TimeoutError()
                if case == 'used':
                    store.fence['straggler_migration_count'] = 1
                signal = dict(event)
                if case == 'missing_evidence':
                    signal.pop('straggler_evidence')
                elif case in ('short_duration', 'available_legacy_duration'):
                    signal['straggler_evidence'] = dict(
                        event['straggler_evidence'], duration_seconds=179 if case == 'short_duration' else 600,
                    )
                workflow = Workflow(store, requests, execute=True,
                                    straggler_capacity=None if case == 'disabled' else capacity)
                workflow.accept(signal)
                result = workflow.tick(store.get(event['event_id']))
                if expected:
                    self.assertEqual((result['state'], result['reason']), ('HOLD', expected))
                    self.assertEqual(store.job['generation'], 1)
                    self.assertEqual(requests.calls, [])
                else:
                    capacity.check.assert_called_once_with(signal, 4)
                    self.assertEqual(result['state'], 'REQUESTED')
                    self.assertEqual(requests.calls, [(signal, 'moveToSpare')])
                    capacity.check.side_effect = TimeoutError()
                    workflow.tick(result)
                    self.assertEqual(capacity.check.call_count, 1)
