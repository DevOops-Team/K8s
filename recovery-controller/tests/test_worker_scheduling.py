"""Priority and bounded I/O with a backlog of historical HOLD records."""
import unittest
from unittest.mock import Mock
from runtime.scheduling import Schedule, retirement_reason, vpn_resume_wait
from integrations.dynamodb import Store
from integrations.job_registration import JobRegistry
from integrations.kafka import accept_message
import json


def record(rid,state='HOLD',**values):
    return dict(event=dict(event_id=rid,job_id='job1',generation=1),state=state,published=True,
                reason='registered recovery job metadata missing',**values)


class ScheduleTests(unittest.TestCase):
    def test_fifty_holds_cannot_precede_new_fault_and_active_recovery(self):
        holds=[record('h'+str(i)) for i in range(50)]
        new=record('new','RECEIVED');active=record('active','REQUESTED',generation=2)
        selected=Schedule().operations(holds+[active,new],{},1000,True)
        self.assertEqual([r['event']['event_id'] for r,_ in selected[:2]],['new','active'])
        self.assertEqual(len(selected),3)  # at most one old HOLD operation
    def test_round_robin_and_local_cooldown_without_record_writes(self):
        records=[record('a'),record('b')];s=Schedule()
        self.assertEqual(s.operations(records,{},1000,True)[0][0]['event']['event_id'],'a')
        self.assertEqual(s.operations(records,{},1005,True)[0][0]['event']['event_id'],'b')
        self.assertEqual(s.operations(records,{},1010,True),[])
        self.assertEqual(s.operations(records,{},1030,True)[0][0]['event']['event_id'],'a')
        self.assertNotIn('hold_poll_next_at',records[0])

    def test_many_events_for_one_job_cannot_starve_another_jobs_hold(self):
        history=[record('a'+str(i)) for i in range(50)]
        current=record('z-current');current['event']['job_id']='job2'
        scheduler=Schedule()
        scheduler.operations(history+[current],{},1000,True)
        selected=scheduler.operations(history+[current],{},1005,True)
        self.assertEqual(selected[0][0]['event']['event_id'],'z-current')
        self.assertEqual(len(selected),1)

    def test_valid_operator_recheck_precedes_history_but_not_new_fault_or_active_recovery(self):
        requested=record('repair',hold_recheck_request=dict(id='request',reason='registered recovery job metadata missing',
            generation=1,actor='admin',note='fixed registration',expires_at=1100))
        records=[record('a'+str(i)) for i in range(50)]+[requested,record('new','RECEIVED'),record('active','REQUESTED')]
        selected=Schedule().operations(records,{},1000,True)
        self.assertEqual([r['event']['event_id'] for r,_ in selected],['new','active','repair','a0'])

    def rr_hold(self, rid):
        r = record(rid, relocation_request='training/'+rid, generation=2,
                   stopped_stage='RESUMING', budget_stage='RESUMING', waiting_phase='RESUMING')
        r['reason'] = 'stage deadline exceeded: RESUMING'
        r['event']['job_id'] = 'job-'+rid
        return r

    def test_rr_hold_does_not_wait_for_fifty_two_historical_jobs(self):
        history = [record('a'+str(i)) for i in range(52)]
        for i, r in enumerate(history):r['event']['job_id']='history-'+str(i)
        target = self.rr_hold('z-current')
        selected = Schedule().operations(history+[target],{},1000,True)
        self.assertEqual(selected[0][0],target)
        self.assertEqual(len(selected),2)  # RR and one history, not 53 slow calls.

    def test_rr_lane_is_bounded_and_keeps_history_moving(self):
        scheduler = Schedule()
        waits = [self.rr_hold('rr'+str(i)) for i in range(6)]
        history = [record('history'+str(i)) for i in range(3)]
        served = set()
        for now in (1000,1005,1010):
            selected = scheduler.operations(waits+history,{},now,True)
            self.assertEqual(sum(bool(r.get('relocation_request')) for r,_ in selected),2)
            self.assertEqual(len(selected),3)
            served.update(r['event']['event_id'] for r,_ in selected if r.get('relocation_request'))
        self.assertEqual(len(served),6)

    def test_rr_poll_uses_five_second_cooldown_without_persisting_it(self):
        r = self.rr_hold('r');scheduler = Schedule()
        scheduler.operations([r],{},1000,True)
        self.assertEqual(scheduler.operations([r],{},1004,True),[])
        self.assertEqual(scheduler.operations([r],{},1005,True)[0][0],r)
        self.assertNotIn('hold_poll_next_at',r)

    def vpn_wait(self):
        from test_vpn_hold import outage, normalization
        held = record('z-vpn', generation=2, vpn_stop_pending=True, vpn_stop_requested=True,
                      vpn_recovery_event_id='vpn-up', vpn_stable_since=1000)
        held['event'] = outage('z-vpn', at=990)
        restored = dict(event=normalization(target='z-vpn', at=1000), state='IGNORED')
        return held, restored

    def test_linked_vpn_wait_keeps_active_lane_after_unchanged_stability_poll(self):
        held, restored = self.vpn_wait()
        history = [record('a'+str(i)) for i in range(71)]
        records = history + [held, restored]
        scheduler = Schedule()
        for now in (1000, 1005, 1010, 1030):
            selected = scheduler.operations(records, {}, now, True)
            self.assertEqual(selected[0][0], held)
            self.assertEqual(len(selected), 2)
        self.assertNotIn('hold_poll_next_at', held)

    def test_vpn_lane_requires_fresh_matching_proof_and_obeys_api_backoff(self):
        import copy
        held, restored = self.vpn_wait()
        for change in ('expired', 'wrong-job', 'no-stop', 'cancelled'):
            h, up = copy.deepcopy(held), copy.deepcopy(restored)
            if change == 'expired':
                up['event']['site_evidence']['observed_at'] = '1970-01-01T00:00:00+00:00'
            elif change == 'wrong-job':
                up['event']['job_id'] = 'other'
            elif change == 'no-stop':
                h['vpn_stop_requested'] = False
            else:
                h['relocation_cancelled'] = True
            self.assertFalse(vpn_resume_wait(h, {'vpn-up': up}, 1000), change)
        for field in ('hold_poll_next_at', 'vpn_poll_next_at'):
            h = dict(held, **{field: 1100})
            selected = Schedule().operations([record('a'), h, restored], {}, 1000, True)
            self.assertEqual([r['event']['event_id'] for r, _ in selected], ['a'])

    def test_vpn_and_rr_share_bounded_fair_lane_without_starving_history(self):
        held, restored = self.vpn_wait()
        waits = [self.rr_hold('rr'+str(i)) for i in range(4)]
        history = [record('a'+str(i)) for i in range(4)]
        scheduler, served = Schedule(), set()
        for now in (1000, 1005, 1010):
            selected = scheduler.operations(waits + history + [held, restored], {}, now, True)
            self.assertEqual(len(selected), 3)
            self.assertEqual(sum(r in waits or r == held for r, _ in selected), 2)
            served.update(r['event']['event_id'] for r, _ in selected)
        self.assertIn('z-vpn', served)
        self.assertTrue(all(r['event']['event_id'] in served for r in waits))

    def test_new_scan_evidence_bypasses_local_cooldown_but_not_api_backoff(self):
        scheduler = Schedule();r = record('r')
        jobs = {'job1':{'progress':{'completed_step':100}}}
        scheduler.operations([r],jobs,1000,True)
        jobs['job1']['progress']['completed_step']=101
        self.assertEqual(scheduler.operations([r],jobs,1001,True)[0][0],r)
        self.assertEqual(scheduler.operations([r],jobs,1002,True),[])
        jobs['job1']['progress']['completed_step']=102
        r['hold_poll_next_at']=1100
        self.assertEqual(scheduler.operations([r],jobs,1003,True),[])
        self.assertEqual(scheduler.operations([r],jobs,1100,True)[0][0],r)

    def test_new_rr_proof_is_preferred_and_other_rr_keeps_a_fair_slot(self):
        scheduler = Schedule();waits=[self.rr_hold('r'+str(i)) for i in range(4)]
        scheduler.operations(waits,{},1000,True)
        jobs={'job-r0':{'progress':{'completed_step':101}}}
        selected=scheduler.operations(waits,jobs,1001,True)
        self.assertEqual([r['event']['event_id'] for r,_ in selected],['r0','r2'])

    def test_retired_or_latched_failure_still_cannot_reenter_priority_lane(self):
        retired=self.rr_hold('retired');retired['hold_recheck_retired']=True
        failed=self.rr_hold('failed');failed['reason']='trusted restore/training failure: Error'
        scheduler=Schedule()
        self.assertEqual(scheduler.operations([retired,failed],{},1000,True),[])
        self.assertEqual(scheduler.operations([retired,failed],{'job-failed':{'progress':{'completed_step':101}}},1005,True),[])

    def test_read_only_scan_changes_do_not_mutate_records_or_deadlines(self):
        import copy
        scheduler=Schedule();r=self.rr_hold('r');r['stop_wait_deadline']=1001
        before=copy.deepcopy(r)
        scheduler.operations([r],{},1000,True)
        scheduler.operations([r],{'job-r':{'progress':{'completed_step':101}}},1001,True)
        self.assertEqual(r,before)

    def test_expired_approval_does_not_bypass_job_fairness(self):
        expired=record('z',hold_recheck_request=dict(id='request',reason='registered recovery job metadata missing',
            generation=1,actor='admin',note='old request',expires_at=999))
        selected=Schedule().operations([expired,record('a')],{},1000,True)
        self.assertEqual(selected[0][0]['event']['event_id'],'a')
    def test_completed_and_cancelled_holds_are_retired_only_for_matching_generation(self):
        for kind in ('job.completed','job.cancelled'):
            job=dict(terminal_execution=dict(generation=1,jobset_uid='uid',type=kind))
            selected=Schedule().operations([record('h')],{'job1':job},1000,True)
            self.assertEqual(selected[0][1],kind)
            job['terminal_execution']['generation']=2
            self.assertIsNone(retirement_reason(record('h'),job))
    def test_cancellation_marker_is_confirmed_scope_not_annotation_delivery(self):
        self.assertEqual(retirement_reason(record('h'),dict(user_stop_generation=1,user_stop_jobset_uid='old')),'user_stop_confirmed')
        self.assertIsNone(retirement_reason(record('h',relocation_cancelled=True),{}))
    def test_old_completion_does_not_retire_new_recovery_or_pending_ack(self):
        job=dict(terminal_execution=dict(generation=1,jobset_uid='old',type='job.completed'))
        self.assertIsNone(retirement_reason(record('h',generation=2,relocation_request='rr',waiting_phase='RESUMING'),job))
        job['terminal_execution']['generation']=2
        self.assertIsNone(retirement_reason(record('h',generation=2,relocation_request='rr',waiting_phase='OLD_RUN_STOPPED'),job))
    def test_explicit_stop_and_cancel_delivery_precede_faults(self):
        cancel=record('cancel',relocation_cancelled=False,relocation_cancel_reason='user_stop',relocation_cancel_next_at=0)
        selected=Schedule().operations([record('new','RECEIVED'),cancel],{},1000,True)
        self.assertEqual(selected[0][0]['event']['event_id'],'cancel')
    def test_retired_hold_is_not_rechecked_but_explicit_cancel_can_still_run(self):
        r=record('h',hold_recheck_retired=True)
        s=Schedule();self.assertEqual(s.operations([r],{},1000,True),[])
        r['explicit_cancel_request']={'id':'cancel'}
        self.assertEqual(len(s.operations([r],{},1000,True)),1)
    def test_unsupported_holds_and_terminal_history_never_enter_operation(self):
        s=Schedule()
        self.assertEqual(s.operations([record('unknown',reason_override='ignored')],{},1000,False),[])
        records=[dict(record('x'),reason='configuration invalid'),record('done','RECOVERED',finalized=True)]
        self.assertEqual(s.operations(records,{},1000,True),[])
    def test_legacy_ambiguous_job_failure_is_rechecked_in_bounded_background(self):
        r=record('old');r['reason']='ambiguous_job_failure';r['event']['lifecycle_type']='job.failed'
        self.assertEqual(Schedule().operations([r],{},1000,True)[0][0],r)

    def test_unclassified_job_failure_recheck_is_scheduled_after_new_fault(self):
        r=record('failed');r['reason']='unclassified_job_failure';r['event']['lifecycle_type']='job.failed'
        new=record('new','RECEIVED')
        selected=Schedule().operations([r,new],{},1000,True)
        self.assertEqual([item['event']['event_id'] for item,_ in selected],['new','failed'])
        self.assertEqual(Schedule().operations([r],{},1000,False),[])

    def test_api_backoff_is_respected(self):
        r=record('h',hold_poll_next_at=1300)
        self.assertEqual(Schedule().operations([r],{},1000,True),[])
    def test_outbox_is_preserved_and_bounded_after_urgent_work(self):
        r=record('retired',hold_recheck_retired=True);r['published']=False
        newer=record('new','HOLD');newer['published']=False
        s=Schedule();self.assertEqual(list(s.deliveries([r,newer],1000,{'new'})),[newer])
        self.assertEqual(list(s.deliveries([r,newer],1005)),[r])
    def test_finalization_is_not_skipped(self):
        r=record('done','RECOVERED',finalized=False)
        self.assertEqual(Schedule().operations([r],{},1000,True)[0][0],r)
    def test_retry_budget_history_is_bounded_and_fair(self):
        a=record('a','RECOVERED',finalized=True);b=record('b','RECOVERED',finalized=True)
        s=Schedule();self.assertEqual(list(s.budgets([a,b])),[a]);self.assertEqual(list(s.budgets([a,b])),[b])


class TerminalInputTests(unittest.TestCase):
    def envelope(self,kind='job.completed'):
        return dict(schema_version=1,source='job-watcher',type=kind,event_id='completed',job_id='job1',generation=1,
                    payload=dict(jobset_uid='uid',reason='user'))
    def test_completed_intake_goes_to_registry_not_fault_recovery(self):
        message=Mock();message.topic.return_value='job.lifecycle';message.value.return_value=json.dumps(self.envelope()).encode()
        consumer,flow,registry=Mock(),Mock(),Mock()
        self.assertFalse(accept_message(consumer,flow,message,registry))
        registry.ingest.assert_called_once();flow.accept.assert_not_called();consumer.commit.assert_called_once()
    def test_registry_verifies_source_and_uid_before_terminal_record(self):
        store=Mock();store.record_terminal_execution.return_value=True
        registry=JobRegistry(store)
        self.assertEqual(registry.ingest(self.envelope()),'terminal')
        fields=store.record_terminal_execution.call_args.kwargs
        self.assertEqual((fields['generation'],fields['jobset_uid']),(1,'uid'))
        bad=self.envelope();bad['source']='unknown';store.reset_mock()
        self.assertEqual(registry.ingest(bad),'ignored');store.record_terminal_execution.assert_not_called()
    def test_terminal_write_is_conditional_on_registered_uid_and_generation(self):
        table=Mock();Store(table,Mock()).record_terminal_execution('job1',1,'uid','event','job.completed')
        kwargs=table.update_item.call_args.kwargs
        self.assertIn('placement_generation=:gen AND jobset_uid=:uid',kwargs['ConditionExpression'])
    def test_full_scan_reuses_job_rows_without_extra_get_calls(self):
        table=Mock();table.scan.side_effect=[dict(Items=[dict(pk='event#h',kind='event',event={'event_id':'h'},state='HOLD')],LastEvaluatedKey={'pk':'p'}),
            dict(Items=[dict(pk='job#job1',terminal_execution=dict(generation=1,jobset_uid='uid',type='job.completed'))])]
        store=Store(table,Mock());records=list(store.records())
        self.assertEqual(len(records),1);self.assertIn('job1',store.job_snapshots)
        table.get_item.assert_not_called()

    def test_late_uid_from_real_store_scan_prioritizes_vpn_hold(self):
        held=record('z-vpn',vpn_stop_pending=True)
        held['reason']='vpn_management_path_down'
        history=[record('a'+str(i)) for i in range(71)]
        for i,r in enumerate(history):r['event']['job_id']='history-'+str(i)
        meta=dict(pk='job#job1',placement_generation=1,cluster='eks-a')
        table=Mock();table.scan.side_effect=lambda **kw:dict(Items=[meta])
        store=Store(table,Mock());scheduler=Schedule()
        list(store.records())
        scheduler.operations(history+[held],store.job_snapshots,1000,True)
        meta['jobset_uid']='verified-manager-uid'
        list(store.records())
        selected=scheduler.operations(history+[held],store.job_snapshots,1005,True)
        self.assertEqual(selected[0][0],held)
        self.assertEqual(len(selected),2)
        table.get_item.assert_not_called()
