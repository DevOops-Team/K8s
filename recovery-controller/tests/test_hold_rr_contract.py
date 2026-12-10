"""Controller side of GPU-410: immutable cleanup RR + fresh, request-scoped evidence."""
import copy
import hashlib
import unittest
from unittest.mock import Mock
from urllib.error import HTTPError

from integrations.dynamodb import Store, RecoveryBlocked
from integrations.relocation import RelocationClient

EVENT = dict(event_id='init-hold', component='ckpt-init', exit_code=4,
    detail={'transient': False}, job_id='j1', generation=1, cluster='eks-a',
    jobset_uid='old-uid', pod_uid='pod-uid', category='app')


class HoldRequestTests(unittest.TestCase):
    def setUp(self):
        self.saved = None
        self.now = 10000
        self.prepared = []
        self.deadline = 1  # Deliberately expired old STOP request deadline.
        class Inputs:
            pass
        self.inputs = Inputs()
        self.inputs.prepare_stop_request = self.prepare
        self.inputs.__class__.__call__ = lambda _, event: dict(
            toGeneration=event['generation'] + 1, sourceCluster=event['cluster'], nodes=['old-node'],
            stopDeadline=self.deadline, jobSet={'kind': 'JobSet', 'spec': {}})
        self.client = RelocationClient('training', self.transport, inputs=self.inputs)

    def prepare(self, event):
        if not self.prepared:
            self.deadline = self.now + 900
        self.prepared.append(copy.deepcopy(event))

    def transport(self, method, path, document=None):
        if method == 'GET':
            if self.saved is None:
                raise HTTPError(path, 404, 'NotFound', {}, None)
            return copy.deepcopy(self.saved)
        if method == 'POST':
            self.saved = copy.deepcopy(document)
            return self.saved
        raise AssertionError(method)

    def test_new_cleanup_action_has_new_deadline_and_uses_already_advanced_generation(self):
        self.client.stop_for_hold(EVENT)
        spec = self.saved['spec']
        self.assertEqual(spec['action'], 'stopAndRelease')
        self.assertEqual(spec['jobRef'], 'training/job-j1-g0001')
        self.assertEqual(spec['toGeneration'], 2)
        self.assertEqual(spec['stopDeadline'], 10900)
        self.assertNotIn('excludeNodes', spec)
        self.assertNotIn('excludeClusters', spec)

    def test_response_lost_or_existing_legacy_rr_never_changes_immutable_spec(self):
        name = self.client.stop_for_hold(EVENT)
        self.saved['spec']['action'] = 'restartInPlace'  # Older controller's request.
        self.saved['spec']['stopDeadline'] = 1
        self.saved['status'] = {'phase': 'Held'}
        before = copy.deepcopy(self.saved)
        self.now += 100000
        self.assertEqual(self.client.stop_for_hold(EVENT), name)
        self.assertEqual(self.saved, before)
        self.assertEqual(len(self.prepared), 1)

    def test_precreation_database_identity_checks_and_deadline_are_idempotent(self):
        marker = dict(event_id=EVENT['event_id'], from_generation=1, jobset_uid='old-uid', cluster='eks-a')
        fence = dict(generation=2, recovery_id=EVENT['event_id'], recovery_from_gen=1,
            recovery_to_gen=2, recovery_phase='GENERATION_ADVANCED', init_failure_stop=marker)
        table = Mock()
        table.get_item.side_effect = lambda **_: {'Item': copy.deepcopy(fence)}
        def update(**request):
            values = request['ExpressionAttributeValues']
            fence.update(init_cleanup_rr_request_id=values[':rid'], stop_wait_started_at=values[':started'],
                         stop_wait_deadline=values[':deadline'])
            return {}
        table.update_item.side_effect = update
        store = Store(Mock(), table, clock=lambda: self.now)
        store.prepare_init_cleanup_request(EVENT)
        self.assertEqual(fence['stop_wait_deadline'], 10900)
        self.now += 100000
        store.prepare_init_cleanup_request(EVENT)
        self.assertEqual(table.update_item.call_count, 1)
        fence['recovery_id'] = 'other'
        with self.assertRaises(RecoveryBlocked):
            store.prepare_init_cleanup_request(EVENT)

    def test_repair_action_lookup_preserves_stop_and_release_rr(self):
        from recovery.workflow import Workflow
        executor = Mock()
        executor.action_for.return_value = 'stopAndRelease'
        record = dict(event=EVENT, state='HOLD', action='HOLD',
                      relocation_request='rr', init_stop_requested=True)
        self.assertEqual(Workflow(Mock(), executor, True).recovery_action(record), 'RETRY_GROUP')
        record['init_stop_requested'] = False
        with self.assertRaises(RecoveryBlocked):
            Workflow(Mock(), executor, True).recovery_action(record)

    def test_self_fence_is_not_republished_into_cleanup_or_vpn_resume_rr(self):
        for event, action in [(EVENT, 'stopAndRelease'), (EVENT, 'restartInPlace'),
            (dict(EVENT, component=None, source='site', category='network', suggested_action='hold',
                  site_evidence=dict(cause='management_path')), 'restartInPlace')]:
            with self.subTest(action=action):
                rr = dict(metadata=dict(namespace='training', uid='new-rr-uid', resourceVersion='1'),
                    spec=dict(requestId=event['event_id'], jobRef='training/job-j1-g0001',
                              toGeneration=2, action=action), status=dict(phase='WaitingForStop'))
                transport = Mock(return_value=rr)
                self_fence, worker = Mock(), Mock(return_value=None)
                client = RelocationClient('training', transport, status_input=Mock(return_value=False),
                    self_fence_input=self_fence, worker_stop_input=worker)
                client.refresh(event, 'rr')
                self_fence.assert_not_called()
                worker.assert_called_once()
                self.assertTrue(all(c.args[0] == 'GET' for c in transport.call_args_list))


if __name__ == '__main__':
    unittest.main()
