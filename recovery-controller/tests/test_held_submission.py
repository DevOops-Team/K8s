"""Submission HOLD must reread RR before waiting for progress that needs its ACK."""
import copy
import json
import unittest
from unittest.mock import Mock
from recovery.workflow import Workflow
import test_hold_resume as hold


class SubmissionHoldTests(unittest.TestCase):
    def setUp(self):
        hold.HoldResumeTests.setUp(self)
        self.store.save('e1',stopped_stage='OLD_RUN_STOPPED',budget_stage='OLD_RUN_STOPPED',
                        waiting_phase='OLD_RUN_STOPPED',reason='stage deadline exceeded: OLD_RUN_STOPPED')
        self.store.fence.update(recovery_phase='OLD_RUN_STOPPED')
        self.store.nodes['progress']['completed_step']=1000
        self.requests.refresh=Mock()
    step=hold.HoldResumeTests.step
    def submitted(self,*args):
        self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED',new_jobset_uid='new-uid',owner='eks-a')
    def test_timeout_hold_reads_rr_then_resumes_without_first_step(self):
        self.requests.refresh.side_effect=self.submitted
        result=self.step()
        self.assertEqual(result['state'],'RESUMING')
        self.assertEqual(result['event']['event_id'],'e1')
        self.assertEqual(result['relocation_request'],'recovery-stable')
        self.assertEqual(result['retry_count'],1)
        self.assertEqual(self.store.job['generation'],2)
        self.assertEqual(len(self.requests.calls),1)
        self.assertTrue(self.requests.refresh.called)
        self.assertEqual(result['hold_resume_history'][-1]['observed_phase'],'NEW_RUN_SUBMITTED')
    def test_api_exhaustion_hold_reads_rr_with_exception_suffix(self):
        self.store.save('e1',reason='API attempt budget exhausted: OLD_RUN_STOPPED (TimeoutError)')
        self.requests.refresh.side_effect=self.submitted
        self.assertEqual(self.step()['state'],'RESUMING')
    def test_repaired_api_access_requires_verified_submission_before_resuming(self):
        from urllib.error import HTTPError
        from runtime.scheduling import recheckable
        self.store.save('e1', reason='operation error: OLD_RUN_STOPPED (HTTPError)')
        self.assertTrue(recheckable(self.store.get('e1'), 1000))
        self.requests.refresh.side_effect = HTTPError('/rr', 403, 'Forbidden', {}, None)
        self.assertEqual(self.step()['state'], 'HOLD')
        self.requests.refresh.side_effect = None
        self.assertEqual(self.step(1005)['state'], 'HOLD')
        self.requests.refresh.side_effect = self.submitted
        result = self.step(1010)
        self.assertEqual(result['state'], 'RESUMING')
        self.assertEqual(result['relocation_request'], 'recovery-stable')
        self.assertEqual(len(self.requests.calls), 1)

    def test_no_submission_remains_held_without_sliding_deadline(self):
        before=self.store.get('e1')
        for now in (1000,1030,1060):
            result=self.step(now)
            self.assertEqual(result['state'],'HOLD')
            self.assertEqual(result['stage_started_at'],before['stage_started_at'])
        self.assertEqual(self.requests.refresh.call_count,3)
        self.assertEqual(len(self.requests.calls),1)
    def test_api_failure_backs_off_and_later_rr_progress_resumes(self):
        self.requests.refresh.side_effect=TimeoutError()
        self.assertEqual(self.step()['state'],'HOLD')
        self.assertEqual(self.store.get('e1')['hold_poll_next_at'],1005)
        self.step(1001);self.requests.refresh.assert_called_once()
        self.requests.refresh.side_effect=self.submitted
        self.assertEqual(self.step(1005)['state'],'RESUMING')
    def test_missing_new_uid_never_resumes(self):
        def no_uid(*args):self.store.fence.update(recovery_phase='NEW_RUN_SUBMITTED',new_jobset_uid=None)
        self.requests.refresh.side_effect=no_uid
        self.assertEqual(self.step()['state'],'HOLD')
    def test_wrong_authority_never_reads_or_resumes(self):
        for values in ({'recovery_id':'other'},{'generation':3},{'recovery_from_gen':2},{'recovery_to_gen':3}):
            saved=copy.deepcopy(self.store.fence)
            self.store.fence.update(values)
            self.assertEqual(self.step()['state'],'HOLD')
            self.store.fence=saved
        self.requests.refresh.assert_not_called()
    def test_other_hold_causes_are_not_released(self):
        for reason in ('configuration invalid','recovery authority changed',
                       'trusted restore/training failure: broken'):
            self.store.save('e1',reason=reason,hold_poll_next_at=0)
            self.assertEqual(self.step()['state'],'HOLD')
        self.requests.refresh.assert_not_called()
    def test_cancelled_hold_does_not_resume(self):
        self.store.save('e1',relocation_cancelled=True)
        self.assertEqual(self.step()['state'],'HOLD')
        self.requests.refresh.assert_not_called()
    def test_observe_or_monitoring_hold_blocks_projection(self):
        self.flow.execute=False;self.assertEqual(self.step()['state'],'HOLD')
        self.flow.execute=True
        self.runner.operation(self.store.get('e1'),1000,True)
        self.requests.refresh.assert_not_called()


class AckProjectionTests(unittest.TestCase):
    def test_real_rr_projection_and_second_ack_from_old_run_stopped_hold(self):
        from test_relocation_status import request, Fence, EVENT, NOW
        from integrations.dynamodb import Store
        from integrations.relocation_status import RelocationStatusInput
        from integrations.relocation import RelocationClient, SUBMISSION_RECORDED_ANNOTATION
        fence=Fence();store=Store(Mock(),fence)
        rr=request();rr['metadata']['annotations']={'devoops/recovery-stop-recorded':'true'}
        rr['metadata']['uid']='rr-uid'
        status=RelocationStatusInput(store,'training',lambda:NOW)
        old=copy.deepcopy(rr);old['status']['recoveryProgress']['phase']='OLD_RUN_STOPPED'
        status(EVENT,old)
        patches=[]
        def transport(method,path,document=None):
            if method=='PATCH':
                # Even in HOLD, the DB must commit before its ACK is published.
                self.assertEqual(fence.item['recovery_phase'],'NEW_RUN_SUBMITTED')
                patches.append(document)
                rr['metadata']['annotations'].update(document['metadata']['annotations'])
            return copy.deepcopy(rr)
        client=RelocationClient('training',transport,status_input=status)
        flow=Workflow(store,client,True)
        record=dict(event=EVENT,state='HOLD',generation=2,action='RETRY_GROUP',relocation_request='rr',
            stopped_stage='OLD_RUN_STOPPED',budget_stage='OLD_RUN_STOPPED',
            reason='stage deadline exceeded: OLD_RUN_STOPPED')
        progress=flow.held_relocation_progress(record)
        self.assertEqual(progress['phase'],'NEW_RUN_SUBMITTED')
        ack=json.loads(rr['metadata']['annotations'][SUBMISSION_RECORDED_ANNOTATION])
        self.assertEqual(ack['jobset_uid'],'manager-uid')
        self.assertEqual(ack['recovery_id'],'r1')
        self.assertEqual(len(patches),1)
