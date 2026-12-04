"""Dispatcher does not nominate a recovery before the controller's submission ACK."""
import copy
import json
import unittest
from unittest.mock import Mock, patch
import dispatcher as D
import keys as K
from test_dispatcher import wl, cl


class GateTests(unittest.TestCase):
    def setUp(self):
        self.w=wl('job-abc-g0002',1,'T1',priority=K.RECOVERY_PRIORITY_VALUE)
        self.w['metadata']['ownerReferences'][0]['uid']='js2'
        self.ann={K.ANN_RECOVERY_ID:'r1',K.ANN_RECOVERY_REQUEST:'rr'}
        self.js={'metadata':{'name':'job-abc-g0002','namespace':'training','uid':'js2',
                           'labels':{K.LABEL_GENERATION:'2'},'annotations':self.ann}}
        ack=dict(version=1,recovery_id='r1',generation=2,jobset_name='job-abc-g0002',jobset_uid='js2',rr_uid='rr1')
        self.rr={'metadata':{'name':'rr','namespace':'training','uid':'rr1','annotations':{
                      K.ANN_STOP_RECORDED:'true',K.ANN_SUBMISSION_RECORDED:json.dumps(ack)}},
                 'spec':{'requestId':'r1','jobRef':'training/job-abc-g0001','toGeneration':2},
                 'status':{'phase':'Executing','recoveryProgress':{'phase':'NEW_RUN_SUBMITTED','requestId':'r1',
                     'fromGeneration':1,'toGeneration':2,'newJobSet':{'name':'job-abc-g0002','uid':'js2'}}}}
        self.co=Mock();self.co.get_namespaced_custom_object.side_effect=lambda *a,**k:copy.deepcopy(self.js if a[3]=='jobsets' else self.rr)
    def dispatch(self):
        with patch.object(D.kube,'owner_annotations',return_value=self.ann),patch.object(D.kube,'kueue',return_value=self.co), \
             patch.object(D,'patch_nomination') as nominate,patch.object(D,'set_reserved') as reserve:
            D.dispatch_one(None,self.w,[cl('eks-a',4)],{'eks-a':cl('eks-a',4)},{})
            return nominate.call_count,reserve.call_count
    def test_ack_absent_blocks_nomination_even_with_free_gpu(self):
        self.rr['metadata']['annotations'].pop(K.ANN_SUBMISSION_RECORDED)
        self.assertEqual(self.dispatch(),(0,0))
    def test_recorded_ack_allows_nomination(self):
        self.assertEqual(self.dispatch(),(1,0))
    def test_changed_jobset_uid_blocks(self):
        self.js['metadata']['uid']='recreated';self.assertEqual(self.dispatch(),(0,0))
    def test_wrong_rr_uid_blocks(self):
        self.rr['metadata']['uid']='recreated';self.assertEqual(self.dispatch(),(0,0))
    def test_api_failure_never_nominates(self):
        self.co.get_namespaced_custom_object.side_effect=TimeoutError()
        with patch.object(D,'patch_nomination') as nominate,patch.object(D.kube,'owner_annotations',return_value=self.ann), \
             patch.object(D.kube,'kueue',return_value=self.co):
            with self.assertRaises(TimeoutError):D.dispatch_one(None,self.w,[],{}, {})
            nominate.assert_not_called()
    def test_normal_training_does_not_require_submission_ack(self):
        self.w['spec']['priority']=100;self.ann={}
        self.assertEqual(self.dispatch(),(1,0))
        self.co.get_namespaced_custom_object.assert_not_called()
    def test_cancelled_rr_is_not_authorized(self):
        self.rr['metadata']['annotations'][K.ANN_CANCEL]='authority lost'
        self.assertEqual(self.dispatch(),(0,0))
    def test_no_recovery_identity_cannot_bypass_gate(self):
        self.ann={};self.assertEqual(self.dispatch(),(0,0))
