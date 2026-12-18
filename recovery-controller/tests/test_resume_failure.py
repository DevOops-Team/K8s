import copy
import unittest
import test_evidence as fixtures
from test_retry_policy import Producer
from recovery.retry_policy import Runner
from recovery.resume_failure import reconcile

class ResumeRejectionTests(unittest.TestCase):
    def setUp(self):
        fixture=fixtures.ControllerEvidenceTests();fixture.setUp()
        self.store,self.flow=fixture.store,fixture.flow
        self.store.nodes.pop('progress')
        self.store.fence.update(recovery_from_gen=1,recovery_to_gen=2,rejected_generation=2,
            rejected_event_id='failure',rejected_reason='NEEDS_CONFIG_FIX')
        self.store.events['failure']=dict(state='REJECTED',event=dict(event_id='failure',
            job_id='j1',generation=2,cluster='eks-a',jobset_uid='new-uid'))
        self.store.events['e1'].update(relocation_request='training/rr',waiting_phase='RESUMING',
            budget_stage='RESUME',stage_started_at=0)
        self.runner=Runner(self.store,self.flow,Producer(),'result',dict(resume_timeout_seconds=10))
    def test_rejection_before_deadline_links_and_latches_without_progress(self):
        result=self.runner.operation(self.store.get('e1'),0,False)
        self.assertEqual(result['state'],'HOLD')
        self.assertTrue(result['reason'].startswith('trusted restore/training failure:'))
        self.assertEqual(result['resume_failure_event_id'],'failure')
        self.assertEqual(result['resume_failure_jobset_uid'],'new-uid')
        self.assertNotIn('progress',self.store.nodes)
        fence=copy.deepcopy(self.store.fence)
        again=self.runner.operation(result,11,False)
        self.assertEqual(again['reason'],result['reason'])
        self.assertEqual(again['result_sequence'],result['result_sequence'])
        self.assertEqual(self.store.fence,fence)
    def test_old_timeout_reclassified_and_unpublished_history_preserved(self):
        self.store.events['e1'].update(state='HOLD',reason='stage deadline exceeded: RESUME',published=False)
        result=self.runner.operation(self.store.get('e1'),11,False)
        self.assertEqual(result['resume_failure_event_id'],'failure')
        self.assertEqual(result['pending_results'][0]['reason'],'stage deadline exceeded: RESUME')
        self.assertFalse(result['published'])
    def test_wrong_identity_and_uncommitted_refusal_do_not_link(self):
        baseline=copy.deepcopy((self.store.fence,self.store.nodes,self.store.events))
        for change in ('old-generation','other-recovery','other-owner','wrong-uid','source-job',
                       'source-generation','source-uid','uncommitted','missing-source'):
            self.store.fence,self.store.nodes,self.store.events=copy.deepcopy(baseline)
            f,m,e=self.store.fence,self.store.nodes,self.store.events['failure']
            if change=='old-generation':f['rejected_generation']=1
            elif change=='other-recovery':f['recovery_id']='other'
            elif change=='other-owner':m['cluster']='eks-b'
            elif change=='wrong-uid':m['jobset_uid']='other'
            elif change=='source-job':e['event']['job_id']='other'
            elif change=='source-generation':e['event']['generation']=1
            elif change=='source-uid':e['event']['jobset_uid']='other'
            elif change=='uncommitted':e['state']='RECEIVED'
            else:self.store.events.pop('failure')
            self.assertIsNone(reconcile(self.runner,self.store.get('e1')),change)
    def test_without_refusal_normal_wait_and_success_unchanged(self):
        self.store.fence.pop('rejected_generation')
        self.assertEqual(self.runner.operation(self.store.get('e1'),0,False)['state'],'RESUMING')
        fixture=fixtures.ControllerEvidenceTests();fixture.setUp()
        self.assertEqual(fixture.tick()['state'],'RECOVERED')
    def test_read_failure_backs_off_without_advancing_or_fabricating_failure(self):
        get=self.store.get
        def unavailable(rid):
            if rid=='failure':raise TimeoutError()
            return get(rid)
        self.store.get=unavailable
        before=copy.deepcopy(self.store.fence)
        result=self.runner.operation(get('e1'),0,False)
        self.assertNotIn('resume_failure_event_id',result)
        self.assertEqual(result['resume_failure_next_at'],5)
        self.runner.operation(result,1,False)
        self.assertEqual(self.store.fence,before)
        self.store.get=get
        result=self.runner.operation(get('e1'),5,False)
        self.assertEqual(result['resume_failure_event_id'],'failure')
    def test_cancelled_and_finalized_records_are_not_reclassified(self):
        for changes in (dict(explicit_cancel_request={'id':'cancel'}),dict(relocation_cancelled=True),
                        dict(state='RECOVERED',finalized=True)):
            record=dict(self.store.get('e1'),**changes)
            self.assertIsNone(reconcile(self.runner,record))
