import copy
import json
import unittest
from decimal import Decimal
from unittest.mock import Mock
from integrations.kafka import accept_message
from recovery.workflow import Workflow
from recovery.retry_policy import Runner
from test_workflow import MemoryStore, Requests


class FailedStore(MemoryStore):
    def accept(self, event, digest):
        super().accept(event, digest)
        self.events[event['event_id']].setdefault('created_at', 1000)
    def records(self):
        return [copy.deepcopy(record) for record in self.events.values() if record['state'] != 'LINKED']

    def save(self, rid, *, expected_state=None, **values):
        if expected_state is not None:
            assert self.events[rid]['state'] == expected_state
        return super().save(rid, **values)

    def link_job_failure(self, fault, failure):
        current = self.events[fault['event']['event_id']]
        if current.get('job_failed_event_id') or current.get('result_occurred_at') or current.get('published'):
            return False
        failed_id = failure['event']['event_id']
        current.update(job_failed_event_id=failed_id, job_failed_received_at=failure['created_at'],
                       job_failed_deadline=failure['job_failed_deadline'])
        self.events[failed_id].update(state='LINKED', related_event_id=fault['event']['event_id'])
        return True


class JobFailedTests(unittest.TestCase):
    def setUp(self):
        self.store = FailedStore()
        self.executor = Requests()
        self.workflow = Workflow(self.store, self.executor, execute=True)
        self.runner = Runner(self.store, self.workflow, Mock(), 'recovery.action')
        self.consumer, self.message = Mock(), Mock()
        self.message.topic.return_value = 'job.lifecycle'
        self.message.headers.return_value = []
        self.envelope = dict(schema_version=1, type='job.failed', event_id='job-j1-g0001-failed',
                             job_id='j1', generation=1, cluster='eks-a', node=None,
                             payload=dict(jobset_name='j1', cluster='eks-a'))
        self.message.value.return_value = json.dumps(self.envelope).encode()
        self.assertFalse(accept_message(self.consumer, self.workflow, self.message))
        self.rid = self.envelope['event_id']

    def tick(self, now, monitoring_hold=False):
        return self.runner.operation(self.store.get(self.rid), now, monitoring_hold)

    def test_wait_then_hold_without_claim_or_restart(self):
        self.assertEqual(self.tick(1000)['job_failed_deadline'], 1300)
        self.assertEqual(self.tick(1299)['state'], 'RECEIVED')
        result = self.tick(1300, monitoring_hold=True)
        self.assertEqual(result['state'], 'HOLD')
        self.assertEqual(result['reason'], 'unclassified_job_failure')
        self.assertEqual(result['stopped_stage'], 'WAITING_FOR_FAULT')
        self.assertNotIn('retry_count', result)
        self.assertEqual(self.store.job['generation'], 1)
        self.assertEqual(self.executor.calls, [])
        self.assertEqual(self.tick(1400), result)

    def test_dynamodb_generation_reaches_hold_and_outbox(self):
        self.store.events[self.rid]['event']['generation'] = Decimal('1')
        result = self.tick(1300)
        self.assertEqual(result['state'], 'HOLD')
        producer = self.runner.producer
        producer.flush.return_value = 0
        producer.produce.side_effect = lambda *args, **kwargs: kwargs['on_delivery'](None, None)
        self.runner.deliver(result, 1300)
        envelope = json.loads(producer.produce.call_args.kwargs['value'])
        self.assertEqual(envelope['generation'], 1)
        self.assertEqual(envelope['reason'], 'unclassified_job_failure')

    def test_duplicate_and_restart_do_not_slide_deadline(self):
        self.tick(1000)
        accept_message(self.consumer, self.workflow, self.message)
        self.runner = Runner(self.store, self.workflow, Mock(), 'recovery.action')
        self.assertEqual(self.tick(1200)['job_failed_deadline'], 1300)
        self.assertEqual(self.tick(1300)['state'], 'HOLD')

    def fault(self, at, event_id='fault', **fields):
        event = dict(event_id=event_id, job_id='j1', generation=1, cluster='eks-a',
                     node='worker', suggested_action='hold', classification_type='fault.detected')
        self.workflow.accept(event)
        self.store.events[event_id].update(created_at=at, **fields)
        return self.store.get(event_id)

    def test_failed_first_links_to_fault_without_creating_a_second_result(self):
        self.assertEqual(self.tick(1000)['job_failed_deadline'], 1300)
        self.fault(1030)
        result = self.tick(1030)
        self.assertEqual((result['state'], result['related_event_id']), ('LINKED', 'fault'))
        fault = self.store.get('fault')
        self.assertEqual(fault['job_failed_event_id'], self.rid)
        self.assertEqual(fault['job_failed_deadline'], 1300)
        accept_message(self.consumer, self.workflow, self.message)
        self.assertEqual(len(self.store.records()), 1)
        self.assertEqual(self.store.get(self.rid)['state'], 'LINKED')
        self.runner.deliver(result, 1030)
        self.runner.producer.produce.assert_not_called()
        result = self.runner.operation(fault, 1031, False)
        self.runner.producer.flush.return_value = 0
        self.runner.producer.produce.side_effect = lambda *a, **kw: kw['on_delivery'](None, None)
        self.runner.deliver(result, 1031)
        envelope = json.loads(self.runner.producer.produce.call_args.kwargs['value'])
        self.assertEqual(envelope['type'], 'recovery.held')
        self.assertEqual(envelope['event_id'], 'fault:result')
        self.assertEqual(envelope['payload']['fault_event_id'], 'fault')
        self.assertEqual(envelope['payload']['job_failed_event_id'], self.rid)
        self.assertEqual(envelope['payload']['recovery_id'], 'fault')

    def test_fault_first_finishes_before_failed_and_publishes_both_ids(self):
        fault = self.fault(970, state='RECOVERED', finalized=True)
        self.runner.deliver(fault, 990)
        self.runner.producer.produce.assert_not_called()
        # Simulate the fault being scanned before the failure on the expiration tick.
        self.runner.producer.flush.return_value = 0
        self.runner.producer.produce.side_effect = lambda *a, **kw: kw['on_delivery'](None, None)
        self.runner.deliver(fault, 1270)
        envelope = json.loads(self.runner.producer.produce.call_args.kwargs['value'])
        self.assertEqual(envelope['type'], 'recovery.decided')
        self.assertEqual(envelope['payload']['fault_event_id'], 'fault')
        self.assertEqual(envelope['payload']['job_failed_event_id'], self.rid)
        self.assertEqual(envelope['payload']['recovery_id'], 'fault')
        self.assertEqual(self.store.get(self.rid)['state'], 'LINKED')

    def test_multiple_faults_choose_first_durable_receipt_without_claiming(self):
        self.fault(1051, 'a-later')
        self.fault(1022, 'z-first')
        result=self.tick(1052)
        self.assertEqual((result['state'],result['related_event_id']),('LINKED','z-first'))
        self.assertEqual(self.store.get('z-first')['job_failed_event_id'],self.rid)
        self.assertNotIn('job_failed_event_id',self.store.get('a-later'))
        self.assertEqual(self.executor.calls,[])

    def test_same_receipt_time_is_ordered_by_event_id_after_restart(self):
        self.fault(1022,'z')
        self.fault(1022,'a')
        self.runner=Runner(self.store,self.workflow,Mock(),'recovery.action')
        self.assertEqual(self.tick(1030)['related_event_id'],'a')

    def test_published_first_fault_does_not_fall_through_to_a_later_candidate(self):
        self.fault(1022,'first',published=True)
        self.fault(1023,'second')
        result=self.tick(1300)
        self.assertEqual((result['state'],result['related_event_id']),('IGNORED','first'))
        self.assertNotIn('job_failed_event_id',self.store.get('second'))

    def test_existing_ambiguous_hold_closes_through_normal_outbox(self):
        self.tick(1000)
        self.store.save(self.rid,state='HOLD',reason='ambiguous_job_failure',published=True)
        self.fault(1051,'later')
        self.fault(1022,'first')
        result=self.tick(1400)
        self.assertEqual((result['state'],result['reason'],result['related_event_id']),
                         ('IGNORED','existing_recovery_linked','first'))
        self.assertFalse(result['published'])
        self.assertEqual(self.executor.calls,[])

    def test_init_failure_suppresses_hold_without_pairing(self):
        self.store.events['init'] = dict(state='RECEIVED', event=dict(
            event_id='init', job_id='j1', generation=1, cluster='eks-a', component='ckpt-init'))
        self.assertEqual(self.tick(1300)['state'], 'IGNORED')

    def test_unrelated_job_generation_cluster_do_not_suppress(self):
        for changes in (dict(job_id='j2'), dict(generation=2), dict(cluster='eks-b')):
            source = dict(event_id='fault', job_id='j1', generation=1, cluster='eks-a')
            source.update(changes)
            self.store.events['fault'] = dict(state='RECEIVED', event=source)
            self.assertEqual(self.tick(1300)['state'], 'HOLD')
            self.store.events[self.rid]['state'] = 'RECEIVED'

    def test_other_job_failed_is_not_causal_evidence(self):
        source = dict(self.store.events[self.rid]['event'], event_id='other-failed')
        self.store.events['other-failed'] = dict(state='RECEIVED', event=source)
        self.assertEqual(self.tick(1300)['state'], 'HOLD')

    def test_fencing_superseded_or_claimed_suppresses(self):
        self.store.fence = dict(generation=2)
        self.assertEqual(self.tick(1300)['state'], 'STALE')
        self.store.events[self.rid]['state'] = 'RECEIVED'
        self.store.fence = dict(generation=1, recovery_id='fault', recovery_from_gen=1, owner='eks-a')
        self.assertEqual(self.tick(1300)['state'], 'IGNORED')

    def test_failed_reads_do_not_turn_into_unclassified_hold(self):
        self.store.records = Mock(side_effect=OSError('database unreachable'))
        with self.assertRaises(OSError):
            self.tick(1300)
        self.assertEqual(self.store.get(self.rid)['state'], 'RECEIVED')

    def test_observe_mode_never_holds(self):
        self.workflow.execute = False
        self.assertEqual(self.tick(1300)['state'], 'OBSERVED')

    def test_late_fault_does_not_automatically_release_hold(self):
        self.tick(1300)
        self.store.events['fault'] = dict(state='RECEIVED', event=dict(
            event_id='fault', job_id='j1', generation=1, cluster='eks-a'))
        self.assertEqual(self.tick(1400)['state'], 'HOLD')

    def recheck_fault(self, at=1400, event_id='rechecked', **changes):
        event = dict(event_id=event_id, job_id='j1', generation=1, cluster='eks-a',
                     node='worker', suggested_action='hold',
                     source_event_id=self.rid, recheck_request_id='request-1',
                     classification_type='fault.detected')
        event.update(changes)
        self.store.events.pop(event_id, None)
        self.workflow.accept(event)
        self.store.events[event_id]['created_at'] = at
        return self.store.get(event_id)

    def test_unclassified_hold_links_recheck_after_window_and_leader_restart(self):
        held = self.tick(1300)
        self.store.save(self.rid, published=True)
        fault = self.recheck_fault()
        self.store.save('rechecked', state='RECOVERED', finalized=True, published=True)
        self.runner = Runner(self.store, self.workflow, Mock(), 'recovery.action')
        result = self.tick(1500)
        self.assertEqual((result['state'], result['action'], result['reason'], result['related_event_id']),
                         ('IGNORED', 'NONE', 'existing_recovery_linked', 'rechecked'))
        self.assertEqual(result['result_sequence'], 1)
        self.assertEqual(result['job_failed_deadline'], held['job_failed_deadline'])
        self.assertEqual(self.store.job['generation'], 1)
        self.assertEqual(self.executor.calls, [])
        self.assertNotIn('job_failed_event_id', self.store.get('rechecked'))
        # Duplicate input and another leader do not reopen or create another result.
        self.workflow.accept(fault['event'])
        self.runner = Runner(self.store, self.workflow, Mock(), 'recovery.action')
        self.assertEqual(self.tick(1600), result)
        producer = self.runner.producer
        producer.flush.return_value = 0
        producer.produce.side_effect = lambda *a, **kw: kw['on_delivery'](None, None)
        self.runner.deliver(result, 1600)
        envelope = json.loads(producer.produce.call_args.kwargs['value'])
        self.assertEqual(envelope['type'], 'recovery.decided')
        self.assertEqual(envelope['event_id'], self.rid + ':result:1')
        self.assertEqual(envelope['payload']['related_event_id'], 'rechecked')
        self.assertEqual(envelope['payload']['state'], 'IGNORED')

    def test_recheck_preserves_unpublished_hold_outbox(self):
        held = self.tick(1300)
        self.recheck_fault()
        result = self.tick(1500)
        self.assertEqual(result['pending_results'][0]['reason'], 'unclassified_job_failure')
        self.assertEqual(result['pending_results'][0]['event'], held['event'])
        self.assertEqual(result['state'], 'IGNORED')

    def test_recheck_requires_explicit_backreference_and_same_execution(self):
        self.tick(1300)
        for changes in (dict(job_id='j2'), dict(generation=2), dict(cluster='eks-b'),
                        dict(source_event_id='another-failure'), dict(source_event_id=None),
                        dict(recheck_request_id=None), dict(recheck_request_id=' '),
                        dict(classification_type=None), dict(lifecycle_type='job.failed'),
                        dict(component='ckpt-init', exit_code=4)):
            with self.subTest(changes=changes):
                self.recheck_fault(**changes)
                self.assertEqual(self.tick(1500)['state'], 'HOLD')
        self.assertEqual(self.executor.calls, [])

    def test_recheck_does_not_link_stale_ignored_or_predeadline_fault(self):
        self.tick(1300)
        for state, at in (('STALE', 1400), ('IGNORED', 1400), ('RECEIVED', 1299)):
            self.recheck_fault(at)
            self.store.save('rechecked', state=state)
            self.assertEqual(self.tick(1500)['state'], 'HOLD')

    def test_recheck_link_is_deterministic_without_retrying_refused_fault(self):
        self.tick(1300)
        self.recheck_fault(1450, 'later')
        self.recheck_fault(1400, 'first')
        self.store.save('first', state='REJECTED', published=True)
        self.assertEqual(self.tick(1500)['related_event_id'], 'first')
        self.assertEqual(self.store.get('first')['state'], 'REJECTED')
        self.assertEqual(self.executor.calls, [])

    def test_recheck_lookup_failure_keeps_hold(self):
        self.tick(1300)
        self.store.records = Mock(side_effect=OSError('read failed'))
        result = self.tick(1400)
        self.assertEqual(result['state'], 'HOLD')
        self.assertEqual(result['hold_poll_error'], 'OSError')
        self.assertNotIn('related_event_id', result)

    def test_recheck_never_closes_hold_with_own_rr_or_cancel(self):
        for values in (dict(relocation_request='rr'), dict(explicit_cancel_request={'id': 'stop'}),
                       dict(relocation_cancelled=False)):
            with self.subTest(values=values):
                self.setUp()
                self.tick(1300)
                self.recheck_fault()
                self.store.save(self.rid, **values)
                from recovery.job_failed import recheck_ambiguous
                self.assertIsNone(recheck_ambiguous(self.workflow, self.store.get(self.rid)))

    def test_recheck_cas_guards_stop_intent_and_original_deadline(self):
        from integrations.dynamodb import Store
        held = self.tick(1300)
        table = Mock()
        table.update_item.return_value = dict(Attributes=dict(held, state='IGNORED'))
        Store(table, Mock()).resume_hold(held, state='IGNORED', related_event_id='rechecked')
        call = table.update_item.call_args.kwargs
        condition = call['ConditionExpression']
        for field in ('relocation_request', 'relocation_cancelled', 'explicit_cancel_request'):
            self.assertIn('attribute_not_exists(' + field + ')', condition)
        self.assertIn('#job_failed_deadline=:job_failed_deadline', condition)
        self.assertEqual(call['ExpressionAttributeValues'][':job_failed_deadline'], 1300)

    def completed_late_fault(self, event_id='late', **changes):
        event = dict(event_id=event_id, job_id='j1', generation=1, cluster='eks-a',
                     node='worker', source='pod', category='app', suggested_action='restart_in_place',
                     classification_type='fault.detected')
        self.workflow.accept(event)
        record = self.store.events[event_id]
        record.update(created_at=1400, state='RECOVERED', stage='COMPLETED', finalized=True,
                      generation=2, action='RETRY_GROUP', relocation_request='rr-'+event_id,
                      target_cluster='eks-a', evidence_jobset_uid='new-uid-'+event_id,
                      evidence_progress_id='progress-'+event_id,
                      evidence_placement_id='placement-'+event_id, evidence_completed_step=1001)
        record.update(changes)
        return self.store.get(event_id)

    def test_general_late_completed_recovery_closes_hold_without_new_recovery(self):
        held = self.tick(1300)
        self.store.save(self.rid, published=True)
        late = self.completed_late_fault(published=True)
        # finish removes recovery_id, and a later recovery may own today's fence.
        self.store.fence = dict(generation=3, recovery_id='another-recovery')
        self.runner = Runner(self.store, self.workflow, Mock(), 'recovery.action')
        result = self.tick(1500)
        self.assertEqual((result['state'], result['reason'], result['related_event_id']),
                         ('IGNORED', 'existing_recovery_linked', 'late'))
        self.assertEqual(result['action'], 'NONE')
        self.assertEqual(result['job_failed_deadline'], held['job_failed_deadline'])
        self.assertEqual(self.store.get('late'), late)
        self.assertEqual(self.store.fence['recovery_id'], 'another-recovery')
        self.assertEqual(self.executor.calls, [])
        self.assertEqual(self.store.job['generation'], 1)
        # Duplicate fault, failure and leader replacement do not reopen or resubmit.
        self.workflow.accept(late['event'])
        accept_message(self.consumer, self.workflow, self.message)
        self.runner = Runner(self.store, self.workflow, Mock(), 'recovery.action')
        self.assertEqual(self.tick(1600), result)
        producer = self.runner.producer
        producer.flush.return_value = 0
        producer.produce.side_effect = lambda *a, **kw: kw['on_delivery'](None, None)
        self.runner.deliver(result, 1600)
        payload = json.loads(producer.produce.call_args.kwargs['value'])['payload']
        self.assertEqual(payload['related_event_id'], 'late')
        self.assertEqual(payload['state'], 'IGNORED')

    def test_general_late_fault_waits_for_verified_completion_and_finalization(self):
        self.tick(1300)
        self.completed_late_fault(state='RESUMING', finalized=False, stage='RESUMING')
        self.assertEqual(self.tick(1450)['state'], 'HOLD')
        self.store.save('late', state='RECOVERED', stage='COMPLETED', finalized=False)
        self.assertEqual(self.tick(1500)['state'], 'HOLD')
        self.store.save('late', finalized=True)
        self.assertEqual(self.tick(1550)['related_event_id'], 'late')

    def test_general_late_fault_rejects_missing_or_failed_completion_snapshot(self):
        invalid = [dict(state=s) for s in ('RECEIVED', 'HOLD', 'REJECTED', 'IGNORED', 'STALE')]
        invalid += [dict(finalized=False), dict(stage='RESUMING'), dict(generation=3),
                    dict(relocation_request=None), dict(action='NONE'),
                    dict(relocation_cancelled=True), dict(explicit_cancel_request={'id': 'cancel'}),
                    dict(init_stop_requested=True), dict(vpn_stop_pending=True), dict(target_cluster=None),
                    dict(evidence_jobset_uid=None), dict(evidence_progress_id=None),
                    dict(evidence_placement_id=None), dict(evidence_completed_step=None),
                    dict(evidence_completed_step=0), dict(evidence_completed_step=1.5)]
        for changes in invalid:
            with self.subTest(changes=changes):
                self.setUp()
                self.tick(1300)
                self.completed_late_fault(**changes)
                self.assertEqual(self.tick(1500)['state'], 'HOLD')
                self.assertEqual(self.executor.calls, [])

    def test_general_late_fault_requires_matching_old_execution_without_other_backreference(self):
        for changes in (dict(job_id='j2'), dict(generation=2), dict(cluster='eks-b'),
                        dict(classification_type=None), dict(lifecycle_type='job.failed'),
                        dict(source_event_id='different-failure'), dict(recheck_request_id='other-request'),
                        dict(jobset_uid='wrong-old-uid')):
            with self.subTest(changes=changes):
                self.setUp()
                self.tick(1300)
                self.store.events[self.rid]['event']['jobset_uid'] = 'old-uid'
                self.completed_late_fault()
                self.store.events['late']['event'].update(changes)
                self.assertEqual(self.tick(1500)['state'], 'HOLD')

    def test_general_late_fault_does_not_guess_between_completed_recoveries(self):
        self.tick(1300)
        self.completed_late_fault('one')
        self.completed_late_fault('two')
        self.assertEqual(self.tick(1500)['state'], 'HOLD')

    def test_general_late_completion_preserves_unpublished_hold(self):
        self.tick(1300)
        self.completed_late_fault()
        result = self.tick(1500)
        self.assertEqual(result['pending_results'][0]['reason'], 'unclassified_job_failure')
        self.assertEqual(result['result_sequence'], 1)
        self.assertFalse(result['published'])

    def test_general_late_fault_before_original_deadline_is_not_late_completion(self):
        self.tick(1300)
        self.completed_late_fault(created_at=1299)
        self.assertEqual(self.tick(1500)['state'], 'HOLD')

    def test_real_workflow_progress_snapshot_is_required_before_general_hold_closure(self):
        self.tick(1300)
        event = dict(event_id='late', job_id='j1', generation=1, cluster='eks-a',
                     source='pod', category='app', node='worker',
                     suggested_action='restart_in_place', classification_type='fault.detected')
        self.workflow.accept(event)
        self.store.save('late', created_at=1400)
        self.workflow.clock = lambda: 1500
        requested = self.workflow.tick(self.store.get('late'))
        self.assertEqual(requested['state'], 'REQUESTED')
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED', owner='eks-a')
        self.store.nodes.update(recovery_id='late')
        self.store.nodes['placement_evidence'].update(observed_at=1500, received_at=1500)
        self.store.nodes['progress'].update(recovery_id='late', observed_at=1500, received_at=1500,
                                            completed_step=1000)
        self.assertEqual(self.workflow.tick(self.store.get('late'))['state'], 'RESUMING')
        self.assertEqual(self.tick(1500)['state'], 'HOLD')
        self.store.nodes['progress']['completed_step'] = 1001
        recovered = self.workflow.tick(self.store.get('late'))
        self.assertEqual(recovered['state'], 'RECOVERED')
        self.assertEqual(recovered['evidence_completed_step'], 1001)
        self.assertEqual(self.tick(1510)['state'], 'HOLD')  # finish has not committed yet
        self.store.save('late', finalized=True)
        closed = self.tick(1520)
        self.assertEqual(closed['related_event_id'], 'late')
        self.assertEqual(len(self.executor.calls), 1)
        self.assertEqual(self.store.job['generation'], 2)

    def test_hold_uses_existing_result_outbox(self):
        result = self.tick(1300)
        producer = self.runner.producer
        producer.flush.return_value = 0
        producer.produce.side_effect = lambda *a, **kw: kw['on_delivery'](None, None)
        self.runner.deliver(result, 1300)
        envelope = json.loads(producer.produce.call_args.kwargs['value'])
        self.assertEqual(envelope['type'], 'recovery.held')
        self.assertEqual(envelope['payload']['reason'], 'unclassified_job_failure')
        self.assertEqual(envelope['payload']['stage'], 'WAITING_FOR_FAULT')
        self.assertIsNone(envelope['payload']['fault_event_id'])
        self.assertEqual(envelope['payload']['job_failed_event_id'], self.rid)
        self.assertTrue(self.store.get(self.rid)['published'])

    def test_fault_scan_second_page_and_db_commit_order(self):
        from integrations.dynamodb import Store
        table = Mock()
        table.scan.side_effect = [dict(Items=[], LastEvaluatedKey={'pk': 'cursor'}),
                                 dict(Items=[dict(kind='event', event=dict(event_id='fault',
                                      job_id='j1', generation=1, cluster='eks-a'), created_at=1020, state='RECEIVED')])]
        self.fault(1020)
        self.store.records = lambda: Store(table, Mock()).records()
        self.assertEqual(self.tick(1300)['state'], 'LINKED')
        self.assertEqual(table.scan.call_args.kwargs,
                         dict(ConsistentRead=True, ExclusiveStartKey={'pk': 'cursor'}))

    def test_storage_failure_never_commits_job_failed(self):
        self.consumer.reset_mock()
        self.workflow.store.accept = Mock(side_effect=OSError('ddb unavailable'))
        with self.assertRaises(OSError):
            accept_message(self.consumer, self.workflow, self.message)
        self.consumer.commit.assert_not_called()

    def test_classifier_hold_publishes_without_waiting_for_job_failed(self):
        fault = self.fault(1000, state='HOLD', action='HOLD', reason='classifier_hold')
        self.store.events.pop(self.rid)
        producer = self.runner.producer
        producer.flush.return_value = 0
        producer.produce.side_effect = lambda *a, **kw: kw['on_delivery'](None, None)
        self.runner.deliver(fault, 1001)
        envelope = json.loads(producer.produce.call_args.kwargs['value'])
        self.assertEqual(envelope['type'], 'recovery.held')
        self.assertEqual(envelope['payload']['fault_event_id'], 'fault')
        self.assertIsNone(envelope['payload']['job_failed_event_id'])
        self.assertTrue(self.store.get('fault')['published'])

    def test_pending_hold_publishes_while_recovered_result_waits_for_correlation(self):
        fault = self.fault(1000, state='HOLD', action='HOLD', reason='classifier_hold')
        self.store.events.pop(self.rid)
        self.store.save('fault', state='RECOVERED', finalized=True, pending_results=[fault], result_sequence=1)
        producer = self.runner.producer
        producer.flush.return_value = 0
        producer.produce.side_effect = lambda *a, **kw: kw['on_delivery'](None, None)
        self.runner.deliver(self.store.get('fault'), 1001)
        producer.produce.assert_called_once()
        envelope = json.loads(producer.produce.call_args.kwargs['value'])
        self.assertEqual(envelope['type'], 'recovery.held')
        self.assertIsNone(envelope['payload']['job_failed_event_id'])
        saved = self.store.get('fault')
        self.assertTrue(saved['pending_results'][0]['published'])
        self.assertFalse(saved.get('published', False))

    def test_outbox_timeout_without_failure_uses_only_the_fault_id(self):
        fault = self.fault(1000, state='REJECTED')
        self.store.events.pop(self.rid)
        producer = self.runner.producer
        producer.flush.return_value = 0
        producer.produce.side_effect = lambda *a, **kw: kw['on_delivery'](None, None)
        self.runner.deliver(fault, 1299)
        producer.produce.assert_not_called()
        self.runner.deliver(fault, 1300)
        payload = json.loads(producer.produce.call_args.kwargs['value'])['payload']
        self.assertEqual(payload['fault_event_id'], 'fault')
        self.assertIsNone(payload['job_failed_event_id'])
        self.assertEqual(payload['recovery_id'], 'fault')

    def test_link_transaction_updates_both_items(self):
        from integrations.dynamodb import Store
        table = Mock()
        table.name = 'recovery'
        failure = self.tick(1000)
        fault = self.fault(1030)
        self.assertTrue(Store(table, Mock()).link_job_failure(fault, failure))
        writes = table.meta.client.transact_write_items.call_args.kwargs['TransactItems']
        self.assertEqual([write['Update']['Key']['pk'] for write in writes], ['event#fault', 'event#'+self.rid])
        self.assertIn('attribute_not_exists(job_failed_event_id)', writes[0]['Update']['ConditionExpression'])
        self.assertEqual(writes[1]['Update']['ExpressionAttributeValues'][':receipt'], 'job_failed_receipt')

    def test_wait_duration_configurable(self):
        self.runner.policy['job_failed_wait_seconds'] = 60
        self.assertEqual(self.tick(1059)['state'], 'RECEIVED')
        self.assertEqual(self.tick(1060)['state'], 'HOLD')
