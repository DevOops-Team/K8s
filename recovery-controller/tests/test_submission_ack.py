import copy
import json
import unittest
from unittest.mock import Mock
from integrations.relocation import RelocationClient, SUBMISSION_RECORDED_ANNOTATION as ACK
from integrations.relocation_status import RelocationStatusInput
from integrations.dynamodb import Store, RecoveryBlocked
from test_relocation_status import EVENT, request, Fence, NOW, ConditionalFailure


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.fence=Fence();self.store=Store(Mock(),self.fence)
        self.input=RelocationStatusInput(self.store,'training',lambda:NOW)
        self.rr=request();self.rr['metadata'].update(uid='rr-uid',annotations={})
        self.patches=[];self.fail_patch=False;self.cancel_after_stop=False
        def transport(method,path,document=None):
            if method=='PATCH':
                if self.fail_patch:raise TimeoutError()
                self.assertEqual(self.fence.item['recovery_phase'],self.rr['status']['recoveryProgress']['phase'])
                self.assertEqual(document['metadata']['resourceVersion'],self.rr['metadata']['resourceVersion'])
                self.patches.append(copy.deepcopy(document))
                self.rr['metadata']['annotations'].update(document['metadata']['annotations'])
                self.rr['metadata']['resourceVersion']=str(int(self.rr['metadata']['resourceVersion'])+1)
                if self.cancel_after_stop:self.rr['metadata']['annotations']['devoops/recovery-cancel']='cancel'
            return copy.deepcopy(self.rr)
        self.client=RelocationClient('training',transport,status_input=self.input)
    def test_db_commit_precedes_ack_and_replay_is_idempotent(self):
        self.client.refresh(EVENT,'rr')
        value=json.loads(self.rr['metadata']['annotations'][ACK])
        self.assertEqual(value,dict(version=1,recovery_id='r1',generation=2,jobset_name='job-abc-g0002',
                                    jobset_uid='manager-uid',rr_uid='rr-uid'))
        self.assertEqual(len(self.patches),2)
        self.client.refresh(EVENT,'rr');self.assertEqual(len(self.patches),2)
    def test_cancellation_fence_withholds_both_acks(self):
        self.client.authorize_submission = Mock(return_value=False)
        self.client.refresh(EVENT, 'rr')
        self.client.authorize_submission.assert_called_once_with(EVENT)
        self.assertEqual(self.patches, [])

    def test_db_failure_has_no_ack(self):
        self.fence.lose_authority=True
        with self.assertRaises(ConditionalFailure):self.client.refresh(EVENT,'rr')
        self.assertEqual(self.patches,[])
    def test_patch_failure_is_retryable_after_db_success(self):
        self.fail_patch=True
        with self.assertRaises(TimeoutError):self.client.refresh(EVENT,'rr')
        self.assertEqual(self.fence.item['new_jobset_uid'],'manager-uid')
        self.assertNotIn(ACK,self.rr['metadata']['annotations'])
        self.fail_patch=False;self.client.refresh(EVENT,'rr')
        self.assertIn(ACK,self.rr['metadata']['annotations'])
    def test_cancel_between_two_patches_blocks_submission_ack(self):
        self.cancel_after_stop=True;self.client.refresh(EVENT,'rr')
        self.assertNotIn(ACK,self.rr['metadata']['annotations'])
    def test_no_submission_progress_never_publishes_second_ack(self):
        self.rr['status']['recoveryProgress']['phase']='OLD_RUN_STOPPED'
        self.client.refresh(EVENT,'rr')
        self.assertNotIn(ACK,self.rr['metadata']['annotations'])
