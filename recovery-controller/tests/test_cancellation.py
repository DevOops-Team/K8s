"""Explicit stops bind to a current execution; mode and generic exits never imply stop."""
import copy
import json
import unittest
from unittest.mock import Mock
from recovery.cancellation import lifecycle_stop, receive, apply
from recovery.retry_policy import Runner
from recovery.workflow import Workflow
from test_workflow import MemoryStore, Requests, EVENT
from test_hold_resume import Producer
from integrations.kafka import accept_message


def envelope(kind='job.cancelled', **payload):
    return dict(schema_version=1,event_id='stop1',type=kind,source='job-watcher',job_id=EVENT['job_id'],
        generation=1,cluster='eks-a',payload=dict(reason='user',requested_at='2026-12-04T01:00:00Z',jobset_uid='old-uid',**payload))


class CancellationTests(unittest.TestCase):
    def setUp(self):
        self.store=MemoryStore();self.requests=Requests();self.requests.cancel=Mock(return_value=True)
        self.flow=Workflow(self.store,self.requests,True,clock=lambda:1000)
        self.flow.accept(EVENT);self.flow.tick(self.store.get('e1'))
        self.store.fence.update(recovery_from_gen=1,recovery_to_gen=2,retry_count=1)
        self.store.nodes.update(jobset_uid='old-uid',placement_generation=1,cluster='eks-a')
        self.store.remember_user_stop=Mock(side_effect=lambda e:self.store.nodes.update(user_stop_generation=e['generation']))
        self.store.queue_explicit_cancel=Mock(side_effect=lambda r,q:self.store.save(r['event']['event_id'],explicit_cancel_request=q))
        self.runner=Runner(self.store,self.flow,Producer(),'recovery.action')
    def accept(self, env=None):
        e=lifecycle_stop(env or envelope());self.flow.accept(e);return self.store.get(e['event_id'])
    def stop(self,env=None):return self.runner.operation(self.accept(env),1000,False)
    def test_lifecycle_stop_links_and_delivers_user_stop(self):
        result=self.stop();self.assertEqual(result['related_event_id'],'e1')
        target=self.runner.operation(self.store.get('e1'),1000,False)
        self.requests.cancel.assert_called_once_with(EVENT,'recovery-stable','user_stop')
        self.assertEqual(target['state'],'IGNORED')
        self.assertTrue(target['relocation_cancelled'])
        self.assertEqual(len(self.requests.calls),1)
        self.assertEqual(self.store.fence['generation'],2)
    def test_backend_stop_before_watcher_event_cancels_current_recovery(self):
        self.store.fence.update(user_stop_requested_generation=2, user_stop_requested_at=999)
        result = self.runner.operation(self.store.get('e1'), 1000, False)
        self.assertEqual(result['state'], 'IGNORED')
        self.requests.cancel.assert_called_once_with(EVENT, 'recovery-stable', 'user_stop')
        self.assertNotIn('stop1', self.store.events)

    def test_stop_wins_over_evidence_awaiting_finalization(self):
        self.store.fence.update(user_stop_requested_generation=2, user_stop_requested_at=999)
        self.store.save('e1', state='RECOVERED', finalized=False)
        result = self.runner.operation(self.store.get('e1'), 1000, False)
        self.assertEqual(result['state'], 'IGNORED')
        self.assertEqual(result['pending_results'], [])

    def test_backend_stop_before_fault_does_not_create_recovery(self):
        self.store.fence = dict(generation=1, owner='eks-a', user_stop_requested_generation=1,
                                user_stop_requested_at=999)
        self.flow.accept(dict(EVENT, event_id='late-fault'))
        result = self.runner.operation(self.store.get('late-fault'), 1000, False)
        self.assertEqual(result['reason'], 'user_stop')
        self.assertEqual(len(self.requests.calls), 1)

    def test_kafka_intake_preserves_user_stop_identity_before_commit(self):
        msg,consumer=Mock(),Mock();msg.topic.return_value='job.lifecycle';msg.headers.return_value=[]
        msg.value.return_value=json.dumps(envelope()).encode()
        self.assertFalse(accept_message(consumer,self.flow,msg))
        self.assertEqual(self.store.get('stop1')['event']['jobset_uid'],'old-uid')
        consumer.commit.assert_called_once()
    def test_unplaced_cancel_is_durable_and_redelivery_does_not_block_next_message(self):
        self.store.fence = {}
        self.store.nodes = {}
        consumer, registry = Mock(), Mock()
        for cluster in ('', None):
            msg = Mock()
            msg.topic.return_value = 'job.lifecycle'
            msg.headers.return_value = []
            env = envelope()
            env['cluster'] = cluster
            msg.value.return_value = json.dumps(env).encode()
            consumer.commit.side_effect = lambda **kw: self.assertIn('stop1', self.store.events)
            self.assertFalse(accept_message(consumer, self.flow, msg, registry))
            self.assertIsNone(self.store.get('stop1')['event']['cluster'])
            result = self.runner.operation(self.store.get('stop1'), 1000, False)
            self.assertEqual(result['reason'], 'user_cancelled_before_placement')
        self.assertEqual(consumer.commit.call_count, 2)
        self.assertEqual(registry.ingest.call_count, 2)
        self.assertTrue(all(call.kwargs == {'unplaced_only': True} for call in registry.ingest.call_args_list))
        self.store.queue_explicit_cancel.assert_not_called()
        self.requests.cancel.assert_not_called()
        fresh = Mock()
        fresh.topic.return_value = 'gpu.fault'
        fresh.headers.return_value = []
        fresh.value.return_value = json.dumps(dict(EVENT, event_id='next')).encode()
        self.assertTrue(accept_message(consumer, self.flow, fresh, registry))
        self.assertIn('next', self.store.events)
        self.assertEqual(consumer.commit.call_count, 3)

    def test_clusterless_cancel_cannot_mutate_placed_execution_or_active_rr(self):
        for active in ('e1', None):
            with self.subTest(active=active):
                self.store.fence.update(recovery_id=active)
                env = envelope()
                env.update(cluster=None, event_id='stop-' + str(active))
                self.assertEqual(self.stop(env)['reason'], 'stop_requires_worker_cluster')
        self.store.queue_explicit_cancel.assert_not_called()
        self.store.remember_user_stop.assert_not_called()

    def unplaced_recovery_cancel(self):
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED',new_jobset_uid='new-uid')
        self.store.fence.pop('owner',None)
        env=envelope(recovery_id='e1')
        env.update(cluster=None,generation=2)
        env['payload']['jobset_uid']='new-uid'
        return env

    def test_watcher_cancel_of_exact_unplaced_new_run_cancels_existing_rr(self):
        env=self.unplaced_recovery_cancel()
        msg,consumer,registry=Mock(),Mock(),Mock()
        msg.topic.return_value='job.lifecycle';msg.value.return_value=json.dumps(env).encode();msg.headers.return_value=[]
        self.assertFalse(accept_message(consumer,self.flow,msg,registry))
        consumer.commit.assert_called_once()
        result=self.runner.operation(self.store.get('stop1'),1000,False)
        self.assertEqual(result['reason'],'user_stop_linked_to_recovery')
        target=self.runner.operation(self.store.get('e1'),1001,False)
        self.assertEqual(target['state'],'IGNORED')
        self.requests.cancel.assert_called_once_with(EVENT,'recovery-stable','user_stop')
        self.assertEqual(self.store.fence['generation'],2)
        self.assertEqual(len(self.requests.calls),1)
        self.store.remember_user_stop.assert_not_called()

    def test_unplaced_recovery_cancel_rejects_wrong_scope_or_already_placed_run(self):
        mutations=[lambda e:e['payload'].update(recovery_id='other'),
                   lambda e:e['payload'].update(jobset_uid='other'),
                   lambda e:e.update(generation=3),
                   lambda e:self.store.fence.update(owner='eks-b'),
                   lambda e:self.store.nodes.update(placement_generation=2),
                   lambda e:self.store.fence.update(recovery_from_gen=0),
                   lambda e:self.store.fence.update(recovery_to_gen=3),
                   lambda e:self.store.fence.update(recovery_phase='OLD_RUN_STOPPED')]
        for i,change in enumerate(mutations):
            with self.subTest(case=i):
                self.setUp();env=self.unplaced_recovery_cancel();change(env)
                result=self.stop(env)
                self.assertEqual(result['state'],'STALE')
                self.store.queue_explicit_cancel.assert_not_called()
                self.requests.cancel.assert_not_called()

    def test_unplaced_cancel_rechecks_authority_before_cancel_delivery(self):
        self.stop(self.unplaced_recovery_cancel())
        self.store.fence['recovery_id']='replacement'
        self.runner.operation(self.store.get('e1'),1001,False)
        self.requests.cancel.assert_called_once_with(EVENT,'recovery-stable','recovery authority changed')

    def test_generic_hold_resume_cas_includes_stop_and_retirement_markers(self):
        from integrations.dynamodb import Store
        table=Mock()
        record=dict(event=EVENT,state='HOLD',reason='capacity')
        table.update_item.return_value={'Attributes':dict(record,kind='event')}
        Store(table,Mock()).resume_hold(record,state='RECEIVED')
        condition=table.update_item.call_args.kwargs['ConditionExpression']
        for field in ('explicit_cancel_request','relocation_cancelled','hold_recheck_retired'):
            self.assertIn('attribute_not_exists('+field+')',condition)

    def test_concurrent_stop_cannot_be_overwritten_by_a_stale_hold_resume(self):
        from integrations.dynamodb import Store
        class Conflict(Exception):
            response={'Error':{'Code':'ConditionalCheckFailedException'}}
        table=Mock();table.update_item.side_effect=Conflict()
        table.get_item.return_value={'Item':dict(kind='event',event=EVENT,state='IGNORED',reason='user_stop')}
        result=Store(table,Mock()).resume_hold(dict(event=EVENT,state='HOLD',reason='capacity'),state='RECEIVED')
        self.assertEqual(result['state'],'IGNORED')
        table.update_item.assert_called_once()

    def test_malformed_stop_is_committed_without_registration_or_inbox_write(self):
        for changes in ({'event_id': None}, {'event_id': ' '}, {'type': 'job.stopped', 'cluster': None},
                        {'cluster': None, 'source': 'unknown'}):
            with self.subTest(changes=changes):
                env = dict(envelope(), **changes)
                msg, consumer, registry = Mock(), Mock(), Mock()
                msg.topic.return_value = 'job.lifecycle'
                msg.value.return_value = json.dumps(env).encode()
                self.assertFalse(accept_message(consumer, self.flow, msg, registry))
                consumer.commit.assert_called_once_with(message=msg, asynchronous=False)
                registry.ingest.assert_not_called()
                self.assertNotIn(env['event_id'], self.store.events)

    def test_unplaced_stop_keeps_offset_uncommitted_on_inbox_failure(self):
        msg, consumer = Mock(), Mock()
        msg.topic.return_value = 'job.lifecycle'
        msg.headers.return_value = []
        msg.value.return_value = json.dumps(dict(envelope(), cluster=None)).encode()
        self.store.accept = Mock(side_effect=TimeoutError)
        with self.assertRaises(TimeoutError):
            accept_message(consumer, self.flow, msg)
        consumer.commit.assert_not_called()

    def test_unplaced_registry_update_cannot_mark_placed_generation_terminal(self):
        from integrations.dynamodb import Store
        table = Mock()
        store = Store(table, Mock())
        self.assertTrue(store.record_terminal_execution('j1', 1, 'old-uid', 'stop1',
                                                        'job.cancelled', unplaced_only=True))
        condition = table.update_item.call_args.kwargs['ConditionExpression']
        self.assertIn('initial_jobset_identity.jobset_uid=:uid', condition)
        self.assertIn('attribute_not_exists(placement_generation) OR placement_generation<:gen', condition)
        self.assertNotIn('placement_generation=:gen AND jobset_uid=:uid', condition)

    def test_clusterless_fault_is_still_invalid(self):
        msg, consumer = Mock(), Mock()
        msg.topic.return_value = 'gpu.fault'
        msg.headers.return_value = []
        msg.value.return_value = json.dumps(dict(EVENT, cluster=None)).encode()
        self.assertFalse(accept_message(consumer, self.flow, msg))
        msg.value.return_value = json.dumps(lifecycle_stop(dict(envelope(), cluster=None))).encode()
        self.assertFalse(accept_message(consumer, self.flow, msg))
        self.assertEqual(consumer.commit.call_count, 2)

    def test_generic_stopped_missing_reason_is_not_a_cancel(self):
        e=envelope('job.stopped');e['payload'].pop('reason')
        self.assertEqual(self.stop(e)['reason'],'stop_intent_or_identity_unverified')
        self.store.queue_explicit_cancel.assert_not_called()
    def test_fencing_stop_does_not_cancel_recovery(self):
        e=envelope('job.stopped');e['payload']['reason']='fencing'
        self.stop(e);self.store.queue_explicit_cancel.assert_not_called()
    def test_wrong_uid_generation_source_or_conflicting_identity_is_ignored(self):
        changes=[lambda e:e['payload'].update(jobset_uid='other'),lambda e:e.update(generation=3),
                 lambda e:e.update(source='unknown'),lambda e:e['payload'].update(job_id='other'),
                 lambda e:e['payload'].pop('requested_at')]
        for change in changes:
            env=envelope();change(env);self.store.events.pop('stop1',None)
            self.assertIn(self.stop(env)['state'],('IGNORED','STALE'))
        self.store.queue_explicit_cancel.assert_not_called()
    def test_new_execution_uid_and_recovery_id_match(self):
        e=envelope();e.update(generation=2);e['payload'].update(jobset_uid='new-uid',recovery_id='e1')
        self.store.fence.update(owner='eks-a',new_jobset_uid='new-uid')
        self.assertEqual(self.stop(e)['related_event_id'],'e1')
    def test_wait_for_rr_without_inventing_one(self):
        self.store.save('e1',relocation_request=None)
        record=self.stop();self.assertEqual(record['state'],'RECEIVED')
        self.assertEqual(record['stop_target_recovery_id'],'e1')
        self.assertEqual(len(self.requests.calls),1)
        self.store.save('e1',relocation_request='recovery-stable')
        self.assertEqual(self.runner.operation(record,1005,False)['state'],'IGNORED')
    def test_marker_blocks_late_fault_for_stopped_generation(self):
        self.store.fence=dict(generation=1,owner='eks-a')
        self.stop()
        fault=dict(EVENT,event_id='late');self.flow.accept(fault)
        self.assertEqual(self.flow.tick(self.store.get('late'))['reason'],'user_stopped_execution')
        self.assertEqual(len(self.requests.calls),1)
    def test_cancel_patch_failure_is_retried_without_new_recovery(self):
        self.stop();self.requests.cancel.side_effect=TimeoutError()
        result=self.runner.operation(self.store.get('e1'),1000,False)
        self.assertFalse(result['relocation_cancelled'])
        self.assertEqual(result['relocation_cancel_next_at'],1005)
        self.runner.operation(result,1001,False);self.requests.cancel.assert_called_once()
        self.requests.cancel.side_effect=None
        self.assertTrue(self.runner.operation(self.store.get('e1'),1005,False)['relocation_cancelled'])
    def test_no_full_stop_retry_after_authority_changed(self):
        self.stop();self.requests.cancel.side_effect=TimeoutError()
        self.runner.operation(self.store.get('e1'),1000,False)
        self.store.fence['recovery_id']='other'
        self.runner.operation(self.store.get('e1'),1005,False)
        self.requests.cancel.assert_called_once()
    def test_explicit_stop_is_honored_in_observe_but_mode_alone_does_not_cancel(self):
        self.flow.execute=False
        before=self.store.get('e1')
        self.assertEqual(self.runner.operation(before,1000,False),before)
        self.requests.cancel.assert_not_called()
        self.stop();self.runner.operation(self.store.get('e1'),1000,False)
        self.requests.cancel.assert_called_once()
    def test_legacy_observe_cancel_is_not_retried(self):
        record=self.store.save('e1',relocation_cancelled=False,relocation_cancel_reason='observe_mode_cancel')
        self.flow.retry_cancel(record,1000);self.requests.cancel.assert_not_called()
    def test_user_stop_can_upgrade_authority_only_cancel(self):
        self.stop();self.store.save('e1',relocation_cancelled=True,relocation_cancel_reason='authority lost')
        self.runner.operation(self.store.get('e1'),1000,False)
        self.requests.cancel.assert_called_once_with(EVENT,'recovery-stable','user_stop')
    def test_operator_cancel_request_uses_same_delivery_without_resetting_retry(self):
        request=dict(id='op1',reason='operator_cancel',actor='arn:operator',job_id=EVENT['job_id'],
          recovery_id='e1',from_generation=1,to_generation=2,rr_name='recovery-stable')
        self.store.save('e1',explicit_cancel_request=request)
        self.runner.operation(self.store.get('e1'),1000,False)
        self.requests.cancel.assert_called_once_with(EVENT,'recovery-stable','operator_cancel')
    def test_cancel_audit_and_unpublished_hold_result_are_preserved(self):
        self.stop();self.store.save('e1',state='HOLD',reason='old hold',published=False)
        result=self.runner.operation(self.store.get('e1'),1000,False)
        self.assertEqual(result['pending_results'][0]['reason'],'old hold')
        self.assertEqual(result['cancel_history'][0]['reason'],'user_stop')
        self.runner.operation(self.store.get('e1'),1001,False)
        self.assertEqual(len(self.store.get('e1')['cancel_history']),1)

class CancelTransportTests(unittest.TestCase):
    def test_explicit_reason_upgrades_existing_generic_cancel_with_resource_version(self):
        from integrations.relocation import RelocationClient
        rr={'metadata':{'resourceVersion':'7','annotations':{'devoops/recovery-cancel':'authority lost'}},
            'spec':{'requestId':EVENT['event_id'],'jobRef':f"training/job-{EVENT['job_id']}-g0001"},
            'status':{'phase':'Executing'}}
        calls=[]
        def transport(method,path,document=None):
            if method=='PATCH':calls.append(document)
            return rr
        RelocationClient('training',transport).cancel(EVENT,'rr','user_stop')
        self.assertEqual(calls[0]['metadata']['resourceVersion'],'7')
        self.assertEqual(calls[0]['metadata']['annotations']['devoops/recovery-cancel'],'user_stop')
    def test_existing_full_stop_is_not_downgraded(self):
        from integrations.relocation import RelocationClient
        rr={'metadata':{'resourceVersion':'7','annotations':{'devoops/recovery-cancel':'user_stop'}},
            'spec':{'requestId':EVENT['event_id'],'jobRef':f"training/job-{EVENT['job_id']}-g0001"}}
        transport=Mock(return_value=rr)
        self.assertFalse(RelocationClient('training',transport).cancel(EVENT,'rr','authority lost'))
        self.assertEqual(transport.call_count,1)
    def test_durable_queue_uses_rr_and_generation_cas(self):
        from integrations.dynamodb import Store
        table=Mock();table.update_item.return_value={'Attributes':{'event':EVENT,'state':'REQUESTED'}}
        Store(table,Mock()).queue_explicit_cancel(dict(event=EVENT,relocation_request='rr'),dict(id='op1'))
        args=table.update_item.call_args.kwargs
        self.assertIn('relocation_request=:rr',args['ConditionExpression'])
        self.assertIn('attribute_not_exists(explicit_cancel_request)',args['ConditionExpression'])
        self.assertEqual(args['ExpressionAttributeValues'][':rr'],'rr')
