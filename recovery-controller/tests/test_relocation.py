import unittest
from urllib.error import HTTPError
from integrations.relocation import RelocationClient

EVENT = dict(event_id='event/123', job_id='3f9a1c2e', generation=1,
             cluster='eks-a', node='bad-node', category='hw')


class RequestTests(unittest.TestCase):
    def test_crd_contract_and_response_loss(self):
        saved = {}
        calls = []
        def transport(method, path, document=None):
            calls.append((method, path))
            if method == 'POST':
                if saved:
                    raise HTTPError(path, 409, 'AlreadyExists', {}, None)
                saved.update(document)
                return document
            return saved
        client = RelocationClient('training', transport)
        name = client.submit(EVENT, 'moveToSpare')
        self.assertEqual(client.submit(EVENT, 'moveToSpare'), name)
        self.assertEqual(saved['spec'], {
            'requestId':'event/123', 'jobRef':'training/job-3f9a1c2e-g0001',
            'action':'moveToSpare', 'reason':'hardware', 'excludeNodes':['bad-node']})
        self.assertNotIn('annotations', saved['metadata'])
        self.assertEqual(calls[-1][0], 'GET')
    def test_conflicting_existing_request_rejected(self):
        def transport(method, path, document=None):
            if method == 'POST':
                raise HTTPError(path, 409, 'AlreadyExists', {}, None)
            return {'spec': {'requestId':'other'}}
        with self.assertRaises(ValueError):
            RelocationClient('training', transport).submit(EVENT, 'restartInPlace')
    def test_evacuation_excludes_old_cluster_without_claiming_stop(self):
        saved = []
        client = RelocationClient('training', lambda m,p,d=None: saved.append(d))
        from recovery.policy import plan
        from recovery.workflow import RELOCATION_ACTIONS
        event = dict(EVENT, node=None, category='site', suggested_action='fence_evacuate')
        client.submit(event, RELOCATION_ACTIONS[plan(event)['suggested_action']])
        self.assertEqual(saved[0]['spec']['action'], 'evacuateCluster')
        self.assertEqual(saved[0]['spec']['excludeClusters'], ['eks-a'])
        self.assertNotIn('devoops/old-execution-stopped', str(saved))

    def test_preemptive_request_excludes_only_the_retiring_node(self):
        from recovery.policy import plan
        from recovery.workflow import RELOCATION_ACTIONS
        event = dict(EVENT, source='spot', suggested_action='evacuate_preemptive')
        saved = []
        action = RELOCATION_ACTIONS[plan(event)['suggested_action']]
        RelocationClient('training', lambda m,p,d=None: saved.append(d)).submit(event, action)
        self.assertEqual(saved[0]['spec']['action'], 'moveToSpare')
        self.assertEqual(saved[0]['spec']['reason'], 'spot')
        self.assertEqual(saved[0]['spec']['excludeNodes'], ['bad-node'])
        self.assertNotIn('excludeClusters', saved[0]['spec'])
        self.assertNotIn('annotations', saved[0]['metadata'])

    def test_node_infra_restart_preserves_reason_and_unpinned_placement(self):
        from recovery.policy import plan
        from recovery.workflow import RELOCATION_ACTIONS
        event = dict(EVENT, source='node', category='infra', suggested_action='restart_in_place')
        saved = {}
        def transport(method, path, document=None):
            if method == 'POST':
                if saved:
                    raise HTTPError(path, 409, 'AlreadyExists', {}, None)
                saved.update(document)
            return saved
        client = RelocationClient('training', transport, inputs=lambda _: {
            'sourceCluster': 'eks-b', 'nodes': [{'name': 'old-node-1'}, {'name': 'old-node-2'}]})
        action = RELOCATION_ACTIONS[plan(event)['suggested_action']]
        name = client.submit(event, action)
        self.assertEqual(saved['spec']['reason'], 'infra')
        self.assertEqual(saved['spec']['action'], 'restartInPlace')
        self.assertNotIn('nodes', saved['spec'])
        self.assertNotIn('excludeNodes', saved['spec'])
        self.assertIn('devoops/recovery-old-placement', saved['metadata']['annotations'])
        self.assertEqual(client.submit(event, action), name)

    def test_infra_retry_accepts_only_exact_historical_unknown_request(self):
        event = dict(EVENT, category='infra')
        original = {}
        RelocationClient('training', lambda m,p,d=None: original.update(d)).submit(event, 'restartInPlace')
        original['spec']['reason'] = 'unknown'
        def transport(method, path, document=None):
            if method == 'POST':
                raise HTTPError(path, 409, 'AlreadyExists', {}, None)
            return original
        client = RelocationClient('training', transport)
        client.submit(event, 'restartInPlace')
        self.assertEqual(original['spec']['reason'], 'unknown')
        for field, value in [('jobRef', 'training/other'), ('reason', 'hardware'), ('action', 'moveToSpare')]:
            previous = original['spec'][field]
            original['spec'][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                client.submit(event, 'restartInPlace')
            original['spec'][field] = previous

    def test_reason_mapping_does_not_change_hardware_spot_or_unknown(self):
        for category, source, expected in [('hw', 'node', 'hardware'), ('infra', 'spot', 'spot'),
                                            ('unrecognized', 'node', 'unknown'), ('app', 'pod', 'software')]:
            saved = {}
            event = dict(EVENT, category=category, source=source)
            RelocationClient('training', lambda m,p,d=None: saved.update(d)).submit(event, 'restartInPlace')
            self.assertEqual(saved['spec']['reason'], expected)

    def test_known_legacy_fault_type_does_not_accept_unknown_infra_rr(self):
        original = {}
        event = dict(EVENT, category='infra', fault_type='node_hardware')
        RelocationClient('training', lambda m,p,d=None: original.update(d)).submit(event, 'restartInPlace')
        original['spec']['reason'] = 'unknown'
        def transport(method, path, document=None):
            if method == 'POST':
                raise HTTPError(path, 409, 'AlreadyExists', {}, None)
            return original
        with self.assertRaises(ValueError):
            RelocationClient('training', transport).submit(event, 'restartInPlace')
