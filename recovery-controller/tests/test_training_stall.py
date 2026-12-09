"""GPU-284: a fault alone requests stop; only verified termination authorizes ACKs."""
import copy
import hashlib
import io
import json
import unittest
from unittest.mock import Mock

from integrations.dynamodb import Store
from integrations.kafka import accept_message
from integrations.relocation import RelocationClient, STOP_RECORDED_ANNOTATION, SUBMISSION_RECORDED_ANNOTATION
from integrations.relocation_inputs import RelocationInputs
from integrations.relocation_status import RelocationStatusInput
from integrations.worker_stop import WorkerStopInput
from recovery.policy import plan
from recovery.retry_policy import Runner
from recovery.workflow import Workflow
from test_job_failed import FailedStore
from test_relocation_status import Fence, NOW, STAMP, ConditionalFailure

EVENT = dict(event_id='r1', job_id='abc', generation=1, cluster='eks-a', node=None,
             source='pod', category='app', suggested_action='restart_in_place', collector_healthy=True,
             dedup_key='eks-a/abc/g1|stall|2026-11-25T01:00:00Z',
             raw=dict(metric='train_current_step', exit_code=None, xid=None, log_line=None))


class StallStore(FailedStore):
    def __init__(self):
        super().__init__()
        self.table = Fence()
        self.table.item = dict(generation=1, owner='eks-a', approved_gen=1, approved_step=1000)
        self.fence = self.table.item
        self.phase_store = Store(Mock(), self.table)
        self.job['generation'] = 1
        self.nodes.update(recovery_id='r1', jobset_uid='manager-uid')
        self.nodes['progress'].update(recovery_id='r1', jobset_uid='manager-uid', observed_at=int(NOW), received_at=int(NOW))
        self.nodes['placement_evidence'].update(observed_at=int(NOW), received_at=int(NOW))
        self.original = json.dumps(dict(kind='JobSet', metadata=dict(name='job-abc-g0001'))).encode()
        self.old = dict(placement_generation=1, cluster='eks-a', active_nodes=['old-running-node'], gpu_count=1,
                        jobset_uri='s3://bucket/code/abc/jobset.json',
                        jobset_sha256=hashlib.sha256(self.original).hexdigest())

    def claim(self, event):
        already_claimed = self.job.get('recovery_id') == event['event_id']
        result = super().claim(event)
        if result is not None and not already_claimed:
            self.fence.update(recovery_from_gen=1, recovery_to_gen=2,
                              stop_wait_started_at=int(NOW), stop_wait_deadline=int(NOW)+900)
            self.fence.pop('new_jobset_uid', None)
        return result

    def placement(self, _):
        return copy.deepcopy(self.nodes if self.fence.get('recovery_phase') in
                             ('NEW_RUN_SUBMITTED', 'RESUMING') else self.old)

    def record_relocation_phase(self, *args, **kwargs):
        return self.phase_store.record_relocation_phase(*args, **kwargs)


class TrainingStallTests(unittest.TestCase):
    def setUp(self):
        self.store = StallStore()
        self.now = NOW
        self.rr, self.posts, self.patches = None, [], []
        s3 = Mock()
        s3.get_object.side_effect = lambda **kw: dict(Body=io.BytesIO(self.store.original))
        self.client = RelocationClient('training', self.transport,
            inputs=RelocationInputs(self.store, s3),
            status_input=RelocationStatusInput(self.store, 'training', clock=lambda: self.now))
        self.flow = Workflow(self.store, self.client, execute=True, clock=lambda: self.now)
        self.runner = Runner(self.store, self.flow, Mock(), 'recovery.action')
        self.consumer, self.message = Mock(), Mock()
        self.message.topic.return_value = 'gpu.fault'
        self.message.headers.return_value = []
        self.message.value.return_value = json.dumps(dict(type='fault.detected', occurred_at=STAMP, payload=EVENT)).encode()
        self.receive()

    def receive(self):
        self.assertTrue(accept_message(self.consumer, self.flow, self.message))

    def transport(self, method, path, document=None):
        if method == 'POST':
            self.posts.append(copy.deepcopy(document))
            self.rr = copy.deepcopy(document)
            self.rr['metadata'].update(uid='rr-uid', resourceVersion='1', creationTimestamp=STAMP, annotations={})
            self.rr['status'] = dict(phase='WaitingForStop')
        if method == 'PATCH':
            self.assertEqual(document['metadata']['resourceVersion'], self.rr['metadata']['resourceVersion'])
            annotations = document['metadata']['annotations']
            if STOP_RECORDED_ANNOTATION in annotations:
                self.assertIn(self.store.fence['recovery_phase'], ('OLD_RUN_STOPPED', 'NEW_RUN_SUBMITTED'))
                self.assertIn('old_run_stop_evidence', self.store.fence)
            if SUBMISSION_RECORDED_ANNOTATION in annotations:
                self.assertEqual(self.store.fence['recovery_phase'], 'NEW_RUN_SUBMITTED')
                self.assertEqual(self.store.fence['new_jobset_uid'], 'manager-uid')
            self.patches.append(copy.deepcopy(annotations))
            self.rr['metadata']['annotations'].update(annotations)
            self.rr['metadata']['resourceVersion'] = str(int(self.rr['metadata']['resourceVersion'])+1)
        return copy.deepcopy(self.rr)

    def tick(self, offset=0):
        self.now = NOW + offset
        return self.runner.operation(self.store.get('r1'), self.now, False)

    def stop_progress(self):
        self.rr['status'].update(phase='Executing', recoveryProgress=dict(schemaVersion=1, requestId='r1',
            jobId='abc', fromGeneration=1, toGeneration=2, phase='OLD_RUN_STOPPED',
            oldRunStopEvidence=dict(generation=1, namespace='training', jobset_name='job-abc-g0001',
                clusters=['eks-a'], kind='automatic', confirmed_at=STAMP,
                checks=[dict(cluster='eks-a', kind='automatic', detail='JobSet/Workload/Pods absent')])) )

    def test_fault_only_requests_restart_while_old_pod_can_still_be_running(self):
        result = self.tick()
        self.assertEqual((result['state'], result['action'], result['routing_reason']),
                         ('REQUESTED', 'RETRY_GROUP', 'training_stalled'))
        self.assertEqual(self.store.job['generation'], 2)
        self.assertEqual(len(self.store.events), 1)  # No job.failed input.
        spec = self.posts[0]['spec']
        self.assertEqual((spec['action'], spec['jobRef'], spec['nodes']),
                         ('restartInPlace', 'training/job-abc-g0001', [{'name':'old-running-node'}]))
        self.assertEqual((spec['toGeneration'], spec['stopDeadline']), (2, int(NOW)+900))
        self.assertEqual(self.tick(100)['state'], 'REQUESTED')
        self.assertEqual(self.patches, [])

    def test_running_worker_pod_is_not_termination_proof(self):
        self.tick()
        self.rr['status'].update(sourceCluster='eks-a', seenClusters=[])
        api = Mock()
        def response(cluster, path):
            if '/jobsets/' in path:
                return 404, dict(kind='Status', reason='NotFound', details={'name':'job-abc-g0001'})
            if path.endswith('/workloads'):
                return 200, dict(kind='WorkloadList', metadata={}, items=[])
            return 200, dict(kind='PodList', metadata={}, items=[dict(
                metadata=dict(name='old-trainer', uid='old-pod-uid'), status=dict(phase='Running'))])
        api.get.side_effect = response
        worker = WorkerStopInput(self.store, api, clock=lambda: self.now)
        self.client.worker_stop_input = worker
        self.client.status_input.worker_stop_input = worker
        self.assertEqual(self.tick(1)['state'], 'REQUESTED')
        self.assertEqual(api.get.call_count, 3)
        self.assertEqual(self.patches, [])
        self.assertEqual(self.store.fence['recovery_phase'], 'GENERATION_ADVANCED')

    def test_duplicate_and_runner_restart_keep_one_rr_and_original_stop_deadline(self):
        self.tick()
        self.receive()
        self.runner = Runner(self.store, self.flow, Mock(), 'recovery.action')
        self.assertEqual(self.tick(899)['state'], 'REQUESTED')
        result = self.tick(900)
        self.assertEqual((result['state'], result['reason']), ('HOLD', 'stage deadline exceeded: GENERATION_ADVANCED'))
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(self.store.job['generation'], 2)
        self.assertEqual(self.patches, [])

    def test_verified_stop_is_recorded_before_first_ack_then_new_uid_before_second_ack(self):
        self.tick()
        self.stop_progress()
        self.assertEqual(self.tick(1)['state'], 'REQUESTED')
        self.assertEqual(self.rr['metadata']['annotations'][STOP_RECORDED_ANNOTATION], 'true')
        self.assertNotIn(SUBMISSION_RECORDED_ANNOTATION, self.rr['metadata']['annotations'])
        progress = self.rr['status']['recoveryProgress']
        progress.update(phase='NEW_RUN_SUBMITTED', newJobSet=dict(name='job-abc-g0002', uid='manager-uid'))
        self.rr['status']['phase'] = 'Done'
        self.assertEqual(self.tick(2)['state'], 'RECOVERED')
        ack = json.loads(self.rr['metadata']['annotations'][SUBMISSION_RECORDED_ANNOTATION])
        self.assertEqual((ack['recovery_id'], ack['generation'], ack['jobset_uid'], ack['rr_uid']),
                         ('r1', 2, 'manager-uid', 'rr-uid'))
        self.assertEqual(len(self.posts), 1)

    def test_wrong_generation_evidence_or_db_failure_never_acknowledges(self):
        for bad_proof in (True, False):
            with self.subTest(bad_proof=bad_proof):
                self.setUp()
                self.tick()
                self.stop_progress()
                if bad_proof:
                    self.rr['status']['recoveryProgress']['oldRunStopEvidence']['generation'] = 9
                else:
                    self.store.table.update_item = Mock(side_effect=ConditionalFailure())
                self.tick(1)
                self.assertEqual(self.patches, [])
                self.assertEqual(self.store.fence['recovery_phase'], 'GENERATION_ADVANCED')

    def test_observe_unhealthy_or_stale_event_cannot_start_new_recovery(self):
        self.flow.execute = False
        self.assertEqual(self.tick()['state'], 'OBSERVED')
        self.assertEqual(self.posts, [])
        self.setUp()
        self.store.events['r1']['event']['collector_healthy'] = False
        self.assertEqual(self.tick()['state'], 'HOLD')
        self.assertEqual(self.posts, [])
        self.setUp()
        self.store.job['generation'] = 3
        self.assertEqual(self.tick()['state'], 'STALE')
        self.assertEqual(self.posts, [])

    def test_stall_tags_only_describe_routing_and_do_not_override_classifier_hold_or_refuse(self):
        for action, expected in [('hold', 'HOLD'), ('refuse', 'NEEDS_CONFIG_FIX'), ('none', 'NONE')]:
            self.assertEqual(plan(dict(EVENT, suggested_action=action))['suggested_action'], expected)
        for changes in (dict(raw=None), dict(raw={'metric':'other'}), dict(dedup_key='x|pod_exit|t')):
            result = plan(dict(EVENT, **changes))
            self.assertEqual((result['suggested_action'], result['reason']), ('RETRY_GROUP', 'pod_group_restart'))
