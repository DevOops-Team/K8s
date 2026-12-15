import copy
from datetime import datetime, timezone
import json
import unittest
from unittest.mock import Mock

from integrations.dynamodb import RecoveryBlocked
from integrations.relocation import RelocationClient, STOP_RECORDED_ANNOTATION
from integrations.relocation_status import RelocationStatusInput
from integrations.worker_stop import ANNOTATION, SOURCE, WorkerStopInput, worker_stop_config


class WorkerStopTests(unittest.TestCase):
    def setUp(self):
        self.now = 2_000_000_000
        self.event = dict(event_id='fault-1', job_id='j1', generation=2, cluster='eks-a')
        created = datetime.fromtimestamp(self.now - 10, timezone.utc).isoformat()
        self.request = dict(metadata=dict(uid='rr-uid', namespace='training', resourceVersion='3',
                                         creationTimestamp=created),
                            spec=dict(requestId='fault-1', jobRef='training/job-j1-g0002',
                                      toGeneration=3, stopDeadline=self.now + 20),
                            status=dict(phase='WaitingForStop', sourceCluster='eks-a', seenClusters=['eks-b']))
        self.fence = dict(recovery_id='fault-1', generation=3, recovery_from_gen=2, recovery_to_gen=3,
                          recovery_phase='GENERATION_ADVANCED', stop_wait_deadline=self.now + 20)
        self.store = Mock()
        self.store.fencing_record.return_value = self.fence
        self.api = Mock()
        self.api.get.side_effect = self.response
        self.input = WorkerStopInput(self.store, self.api, lambda: self.now)

    def response(self, cluster, path):
        if '/jobsets/' in path:
            return 404, dict(kind='Status', reason='NotFound', details={'name': 'job-j1-g0002'})
        kind = 'WorkloadList' if path.endswith('/workloads') else 'PodList'
        return 200, dict(kind=kind, metadata={}, items=[])

    def test_vpn_connection_probe_requires_authenticated_complete_lists(self):
        self.assertIsInstance(self.input.connection_ready(self.event), str)
        self.api.get.side_effect = lambda cluster, path: (403, None)
        self.assertIsNone(self.input.connection_ready(self.event))
        self.api.get.side_effect = lambda cluster, path: (200, dict(kind='PodList', metadata={'continue':'more'}, items=[]))
        self.assertIsNone(self.input.connection_ready(self.event))
        self.api.get.side_effect = TimeoutError
        self.assertIsNone(self.input.connection_ready(self.event))

    def echo(self, evidence):
        self.request['status']['recoveryProgress'] = dict(
            schemaVersion=1, requestId='fault-1', jobId='j1', fromGeneration=2, toGeneration=3,
            phase='OLD_RUN_STOPPED', oldRunStopEvidence=evidence)

    def test_cleanup_needs_trusted_stop_and_all_worker_resources_absent(self):
        self.assertFalse(self.input.cleanup_confirmed(self.event, self.request))
        self.fence.update(recovery_phase='OLD_RUN_STOPPED', old_run_stop_evidence='trusted')
        self.assertTrue(self.input.cleanup_confirmed(self.event, self.request))
        self.api.get.side_effect = lambda cluster, path: (200, dict(kind='PodList', metadata={}, items=[{}]))
        self.assertFalse(self.input.cleanup_confirmed(self.event, self.request))
        self.api.get.side_effect = TimeoutError
        self.assertFalse(self.input.cleanup_confirmed(self.event, self.request))

    def test_cleanup_does_not_accept_authority_change_during_worker_reads(self):
        before = dict(self.fence, recovery_phase='OLD_RUN_STOPPED', old_run_stop_evidence='trusted')
        self.store.fencing_record.side_effect = [before, dict(before, recovery_id='other')]
        self.assertFalse(self.input.cleanup_confirmed(self.event, self.request))

    def test_publishes_worker_evidence_then_only_acks_echoed_status_after_storage(self):
        patches = []

        def manager(method, path, body=None):
            if method == 'PATCH':
                self.assertEqual(body['metadata']['resourceVersion'], '3')
                annotations = body['metadata']['annotations']
                if STOP_RECORDED_ANNOTATION in annotations:
                    self.store.record_relocation_phase.assert_called_once()
                self.request['metadata'].setdefault('annotations', {}).update(annotations)
                patches.append(annotations)
            return copy.deepcopy(self.request)

        consumer = RelocationStatusInput(self.store, 'training', clock=lambda: self.now, worker_stop_input=self.input)
        client = RelocationClient('training', manager, status_input=consumer, worker_stop_input=self.input)
        client.refresh(self.event, 'rr')
        self.store.record_relocation_phase.assert_not_called()
        self.assertEqual(self.api.get.call_count, 6)
        evidence = json.loads(patches[0][ANNOTATION])
        self.assertEqual((evidence['source'], evidence['kind'], evidence['clusters']),
                         (SOURCE, 'automatic', ['eks-a', 'eks-b']))
        self.assertEqual((evidence['requestId'], evidence['requestUid'], evidence['generation'],
                          evidence['toGeneration']), ('fault-1', 'rr-uid', 2, 3))
        self.echo(evidence)
        self.request['status']['phase'] = 'Executing'
        client.refresh(self.event, 'rr')
        self.assertEqual(patches[1], {STOP_RECORDED_ANNOTATION: 'true'})

    def test_waits_when_a_worker_cannot_be_checked_or_a_resource_remains(self):
        unhealthy = [
            (403, None),
            (404, dict(kind='Status', reason='NotFound', details={})),
            (200, dict(kind='PodList', metadata={'continue': 'next'}, items=[])),
            (200, dict(kind='PodList', metadata={}, items=[{'metadata': {'name': 'old'}}])),
            (200, dict(kind='WorkloadList', metadata={}, items=[{
                'metadata': {'ownerReferences': [{'kind': 'JobSet', 'name': 'job-j1-g0002'}]}}])),
        ]
        for reply in unhealthy:
            with self.subTest(reply=reply):
                def response(cluster, path):
                    status, result = self.response(cluster, path)
                    if cluster == 'eks-b' and (reply[0] in (403, 404) or result['kind'] == reply[1]['kind']):
                        return reply
                    return status, result

                self.api.get.side_effect = response
                self.assertIsNone(self.input(self.event, self.request))
        self.api.get.side_effect = TimeoutError
        self.assertIsNone(self.input(self.event, self.request))

    def test_no_publication_when_held_deadline_expires_or_authority_changes(self):
        self.request['status']['phase'] = 'Held'
        self.assertIsNone(self.input(self.event, self.request))
        self.request['status']['phase'] = 'WaitingForStop'
        self.fence['recovery_id'] = 'other'
        self.assertIsNone(self.input(self.event, self.request))
        self.api.get.assert_not_called()
        self.fence['recovery_id'] = 'fault-1'
        self.store.fencing_record.side_effect = [self.fence, dict(self.fence, recovery_id='other')]
        self.assertIsNone(self.input(self.event, self.request))
        self.store.fencing_record.side_effect = None
        self.now += 20
        self.assertIsNone(self.input(self.event, self.request))

    def test_old_proof_cannot_cover_new_worker_or_resume_after_deadline(self):
        raw = self.input(self.event, self.request)
        evidence = json.loads(raw)
        self.request['metadata']['annotations'] = {ANNOTATION: raw}
        self.echo(evidence)
        self.request['status']['seenClusters'].append('eks-c')
        with self.assertRaises(RecoveryBlocked):
            self.input.validate_status(self.event, self.request, evidence)
        self.request['status']['seenClusters'].pop()
        self.now += 20
        self.assertFalse(self.input.validate_status(self.event, self.request, evidence))
        self.fence['recovery_phase'] = 'OLD_RUN_STOPPED'
        self.assertTrue(self.input.validate_status(self.event, self.request, evidence))

    def test_default_disabled_and_requires_tls(self):
        self.assertFalse(worker_stop_config()['enabled'])
        with self.assertRaises(ValueError):
            worker_stop_config({'enabled': True})
        with self.assertRaises(ValueError):
            worker_stop_config({'enabled': True, 'workers': {'eks-a': {
                'server': 'http://worker', 'ca_file': '/tls/ca.crt', 'token_file': '/tls/token'}}})

    def delayed_stop(self):
        raw = self.input(self.event, self.request)
        evidence = json.loads(raw)
        self.request['metadata']['annotations'] = {ANNOTATION: raw}
        self.echo(evidence)
        self.request['status'].update(phase='Executing', stoppedAt=evidence['confirmed_at'])
        self.now += 30
        self.api.get.reset_mock()
        return evidence

    def test_delayed_predeadline_stop_requires_fresh_absence_on_every_worker(self):
        evidence = self.delayed_stop()
        self.assertTrue(self.input.validate_status(self.event, self.request, evidence))
        self.assertEqual(self.api.get.call_count, 6)
        self.api.get.side_effect = lambda cluster, path: (403, None)
        self.assertFalse(self.input.validate_status(self.event, self.request, evidence))

    def test_delayed_stop_rejects_late_missing_naive_and_held_stop(self):
        evidence = self.delayed_stop()
        original = copy.deepcopy(self.request['status'])
        for changes in (dict(phase='Held'), dict(phase='WaitingForStop'),
                        dict(stoppedAt=None), dict(stoppedAt='2033-05-18T03:33:20'),
                        dict(stoppedAt=datetime.fromtimestamp(self.fence['stop_wait_deadline'], timezone.utc).isoformat()),
                        dict(stoppedAt=datetime.fromtimestamp(1, timezone.utc).isoformat())):
            with self.subTest(changes=changes):
                self.request['status'] = original | changes
                self.assertFalse(self.input.validate_status(self.event, self.request, evidence))
        self.api.get.assert_not_called()

    def test_delayed_stop_rejects_incomplete_lists_remaining_resources_and_authority_change(self):
        evidence = self.delayed_stop()
        response = self.response
        for kind in ('PodList', 'WorkloadList'):
            def incomplete(cluster, path):
                code, doc = response(cluster, path)
                if doc['kind'] == kind:
                    doc['metadata']['continue'] = 'more'
                return code, doc
            self.api.get.side_effect = incomplete
            self.assertFalse(self.input.validate_status(self.event, self.request, evidence))
        self.api.get.side_effect = lambda cluster, path: (200, {})
        self.assertFalse(self.input.validate_status(self.event, self.request, evidence))
        self.api.get.side_effect = response
        self.store.fencing_record.side_effect = [self.fence, dict(self.fence, recovery_id='other')]
        self.assertFalse(self.input.validate_status(self.event, self.request, evidence))
