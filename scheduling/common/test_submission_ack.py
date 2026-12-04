import copy
import json
import unittest
from submission_ack import ready, ANNOTATION, REQUEST


def objects():
    js={'metadata':{'name':'job-abc-g0002','namespace':'training','uid':'js-2',
         'labels':{'devoops/generation':'2'},'annotations':{'devoops/recovery-id':'r1',REQUEST:'rr'}}}
    rr={'metadata':{'name':'rr','namespace':'training','uid':'rr-uid','annotations':{
        'devoops/recovery-stop-recorded':'true',ANNOTATION:json.dumps(dict(version=1,recovery_id='r1',
          generation=2,jobset_name='job-abc-g0002',jobset_uid='js-2',rr_uid='rr-uid'))}},
        'spec':{'requestId':'r1','jobRef':'training/job-abc-g0001','toGeneration':2},
        'status':{'phase':'Executing','recoveryProgress':{'phase':'NEW_RUN_SUBMITTED','requestId':'r1',
           'fromGeneration':1,'toGeneration':2,'newJobSet':{'name':'job-abc-g0002','uid':'js-2'}}}}
    return js,rr


class SubmissionAckTests(unittest.TestCase):
    def test_current_recorded_identity_is_allowed(self):
        js,rr=objects();self.assertTrue(ready(js,rr,owner_uid='js-2'))
    def test_missing_invalid_and_true_only_ack_block(self):
        for value in (None,'','true','{}','not-json'):
            js,rr=objects();rr['metadata']['annotations'][ANNOTATION]=value
            self.assertFalse(ready(js,rr))
    def test_old_ack_cannot_authorize_other_execution(self):
        for field,value in [('generation',3),('jobset_uid','other'),('recovery_id','other'),
                            ('jobset_name','other'),('rr_uid','other'),('version',True)]:
            js,rr=objects();ack=json.loads(rr['metadata']['annotations'][ANNOTATION]);ack[field]=value
            rr['metadata']['annotations'][ANNOTATION]=json.dumps(ack)
            self.assertFalse(ready(js,rr),field)
    def test_recreated_jobset_and_old_workload_block(self):
        js,rr=objects();self.assertFalse(ready(js,rr,owner_uid='previous-js'))
        js['metadata']['uid']='recreated';self.assertFalse(ready(js,rr))
    def test_cancel_and_failed_rr_block(self):
        for phase in ('Cancelled','Duplicate','Failed'):
            js,rr=objects();rr['status']['phase']=phase;self.assertFalse(ready(js,rr))
        js,rr=objects();rr['metadata']['annotations']['devoops/recovery-cancel']='authority lost'
        self.assertFalse(ready(js,rr))
    def test_first_ack_is_not_second_ack(self):
        js,rr=objects();rr['status']['recoveryProgress']['phase']='OLD_RUN_STOPPED'
        self.assertFalse(ready(js,rr))
        js,rr=objects();rr['metadata']['annotations'].pop('devoops/recovery-stop-recorded')
        self.assertFalse(ready(js,rr))
    def test_rr_scope_and_generation_must_match(self):
        for mutate in (lambda j,r:r['spec'].update(requestId='other'),
                       lambda j,r:r['spec'].update(jobRef='training/job-abc-g0000'),
                       lambda j,r:r['metadata'].update(namespace='other'),
                       lambda j,r:j['metadata']['annotations'].update({REQUEST:'other'}),
                       lambda j,r:r['status']['recoveryProgress'].update(toGeneration=3)):
            js,rr=objects();mutate(js,rr);self.assertFalse(ready(js,rr))
    def test_inputs_are_not_mutated(self):
        js,rr=objects();before=copy.deepcopy((js,rr));ready(js,rr);self.assertEqual((js,rr),before)
