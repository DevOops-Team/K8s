"""Classifier retries continue capacity HOLDs without duplicating execution authority."""
import copy
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import Mock
from recovery.retry_policy import Runner
from recovery.straggler_recheck import reconcile, effective_event
from recovery.hold_recheck import inspect
from recovery.workflow import Workflow
from test_workflow import MemoryStore, Requests, EVENT
from test_hold_resume import Producer


def at(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def fault(rid, seconds=1000, **values):
    return dict(EVENT, event_id=rid, dedup_key='key-'+rid, ts=at(seconds), category='straggler',
                fault_type='straggler', suggested_action='evacuate_preemptive', collector_healthy=True,
                straggler_evidence=dict(duration_seconds=600,cause_node=EVENT['node'],estimated_gain_seconds=1000), **values)


class Rechecks(unittest.TestCase):
    def setUp(self):
        self.store=MemoryStore()
        self.store.fence=dict(generation=1,owner='eks-a',retry_count=0,straggler_migration_count=0)
        self.store.context=Mock(return_value=self.store.job)
        self.store.require_restart_policy=Mock()
        self.store.require_usable_checkpoint=Mock()
        self.store.records=lambda:list(self.store.events.values())
        def attach(record, source):
            return self.store.save(record['event']['event_id'],straggler_recheck_source=copy.deepcopy(source),hold_poll_next_at=0)
        self.store.attach_straggler_recheck=Mock(side_effect=attach)
        self.capacity=Mock();self.capacity.check.return_value=True
        self.requests=Requests()
        self.flow=Workflow(self.store,self.requests,True,clock=lambda:1000,straggler_capacity=self.capacity)
        self.runner=Runner(self.store,self.flow,Producer(),'recovery.action')
        self.flow.accept(fault('old',100))
        self.store.save('old',state='HOLD',action='HOLD',reason='straggler_capacity_insufficient',created_at=100)
        self.flow.accept(fault('new'))
    def get(self,rid='old'):return self.store.get(rid)
    def link(self):return reconcile(self.runner,self.get('new'),1000)
    def test_new_ids_link_original_hold_without_claim(self):
        before=copy.deepcopy(self.get()['event'])
        result=self.link()
        self.assertEqual((result['state'],result['related_event_id']),('IGNORED','old'))
        self.assertEqual(self.get()['event'],before)
        self.assertEqual(self.get()['straggler_recheck_source']['event_id'],'new')
        self.assertEqual(self.store.fence['generation'],1)
        self.assertEqual(self.requests.calls,[])
    def test_fresh_signal_capacity_checks_and_resumes_same_id(self):
        self.link()
        result=self.runner.poll_held(self.get(),1000,False)
        self.assertEqual((result['state'],result['event']['event_id']),('RECEIVED','old'))
        self.assertEqual(result['straggler_recheck_consumed'],'new')
        self.assertEqual(result['hold_resume_history'][-1]['source_event_id'],'new')
        result=self.flow.tick(result)
        self.assertEqual(result['state'],'REQUESTED')
        self.assertEqual(self.requests.calls[0][0]['event_id'],'old')
        self.assertEqual(self.requests.calls[0][1],'moveToSpare')
        self.assertEqual(self.store.fence['recovery_id'],'old')
    def test_capacity_still_unavailable_keeps_old_learning_and_hold(self):
        self.capacity.check.return_value=False;self.link()
        self.assertIsNone(inspect(self.flow,self.get(),1000))
        self.assertEqual(self.store.fence['generation'],1)
        self.assertEqual(self.requests.calls,[])
        self.assertEqual(self.get()['state'],'HOLD')
    def test_migration_limit_cannot_be_overridden_by_new_signal(self):
        self.link();self.store.fence['straggler_migration_count']=1
        self.assertIsNone(inspect(self.flow,self.get(),1000))
        self.capacity.check.assert_not_called()
    def test_in_progress_recovery_receives_no_hold_cancel_or_new_rr(self):
        before=copy.deepcopy(self.get())
        self.store.fence.update(generation=2,recovery_id='old',recovery_phase='GENERATION_ADVANCED')
        result=self.link()
        self.assertEqual(result['reason'],'straggler_recovery_already_in_progress')
        self.assertEqual(self.get(),before)
        self.assertEqual(self.requests.calls,[])
    def test_lost_claim_response_is_replayed_not_suppressed(self):
        self.store.fence.update(recovery_id='new',recovery_phase='CLAIMED')
        self.assertIsNone(self.link())
    def test_different_node_cluster_or_generation_never_links(self):
        for key,value in [('node','other'),('cluster','eks-b'),('generation',2)]:
            event=fault('other');event[key]=value
            self.flow.accept(event)
            self.assertIsNone(reconcile(self.runner,self.get('other'),1000))
            self.store.events.pop('other')
        self.store.attach_straggler_recheck.assert_not_called()
    def test_stale_future_or_out_of_order_decisions_are_not_used(self):
        for seconds in (100,99,600,1040):
            self.store.save('new',state='RECEIVED')
            self.store.events['new']['event']['ts']=at(seconds)
            result=self.link()
            self.assertEqual(result['reason'],'straggler_recheck_not_newer_or_fresh')
        self.store.attach_straggler_recheck.assert_not_called()
    def test_expired_source_cannot_resume_later_without_new_evidence(self):
        self.link()
        self.assertIsNone(inspect(self.flow,self.get(),1400))
    def test_newer_third_signal_replaces_only_unstarted_capacity_hold(self):
        self.link()
        event=fault('third',1100);self.flow.accept(event)
        result=reconcile(self.runner,self.get('third'),1100)
        self.assertEqual(result['related_event_id'],'old')
        self.assertEqual(self.get()['straggler_recheck_source']['event_id'],'third')
    def test_snapshot_dynamo_decimals_are_normalized_without_rewriting_ids(self):
        self.link();record=self.get()
        source=record['straggler_recheck_source']
        source['straggler_evidence']['duration_seconds']=Decimal(600)
        self.assertIs(type(effective_event(record)['straggler_evidence']['duration_seconds']),int)
        self.assertEqual(effective_event(record)['event_id'],'old')
    def test_read_failure_fails_closed_without_claiming_new_event(self):
        self.store.records=Mock(side_effect=TimeoutError())
        result=self.runner.operation(self.get('new'),1000,False)
        self.assertEqual(result['state'],'RECEIVED')
        self.assertEqual(result['straggler_link_next_at'],1005)
        self.runner.operation(result,1001,False)
        self.store.records.assert_called_once()
        self.assertEqual(self.store.fence['generation'],1)
        self.assertEqual(self.requests.calls,[])
    def test_link_cas_conflict_does_not_create_independent_recovery(self):
        self.store.attach_straggler_recheck.side_effect=lambda record,source:record
        self.assertEqual(self.link()['reason'],'straggler_recheck_link_conflicted')
        self.assertEqual(self.requests.calls,[])
    def test_other_hold_reason_is_not_released_by_new_signal(self):
        self.store.save('old',reason='straggler_evidence_incomplete')
        self.assertIsNone(self.link())
    def test_incomplete_new_evidence_cannot_resume_old_hold(self):
        self.store.events['new']['event']['straggler_evidence']={}
        self.link();self.assertIsNone(inspect(self.flow,self.get(),1000))
    def test_observe_and_monitoring_hold_do_not_link(self):
        self.flow.execute=False;self.assertIsNone(self.link())
        self.flow.execute=True
        self.assertEqual(self.runner.operation(self.get('new'),1000,True)['state'],'RECEIVED')
        self.store.attach_straggler_recheck.assert_not_called()
    def test_consumed_signal_does_not_repeatedly_reset_budget(self):
        self.link();self.runner.poll_held(self.get(),1000,False)
        self.store.save('old',state='HOLD',reason='straggler_capacity_insufficient')
        self.assertIsNone(inspect(self.flow,self.get(),1000))

    def test_link_cas_requires_unchanged_hold_and_source(self):
        from integrations.dynamodb import Store
        table=Mock();table.update_item.return_value={'Attributes':self.get()}
        store=Store(table,Mock())
        store.attach_straggler_recheck(self.get(),self.get('new')['event'])
        args=table.update_item.call_args.kwargs
        self.assertIn('attribute_not_exists(relocation_request)',args['ConditionExpression'])
        self.assertIn('attribute_not_exists(straggler_recheck_source)',args['ConditionExpression'])
        self.assertEqual(args['ExpressionAttributeValues'][':source']['event_id'],'new')
