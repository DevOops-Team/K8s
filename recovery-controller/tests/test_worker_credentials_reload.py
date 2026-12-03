"""Exercise Kubernetes Secret AtomicWriter rotation without a controller restart."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from integrations.worker_stop import WorkerAPI, WorkerStopInput
import test_worker_stop as fixtures


class ReloadTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.rotate('v1', 'https://first.example.test', 'token-one', 'ca-one')
        self.api = WorkerAPI({'eks-a': {
            'server': 'https://stale-config.example.test',
            'ca_file': str(self.root / 'ca.crt'),
            'token_file': str(self.root / 'token'),
        }})

    def rotate(self, version, server, token, ca):
        folder = self.root / version
        folder.mkdir()
        for name, value in [('server', server), ('token', token), ('ca.crt', ca)]:
            (folder / name).write_text(value)
        link = self.root / '..next'
        link.symlink_to(version)
        os.replace(link, self.root / '..data')

    def response(self):
        connection = Mock()
        connection.getresponse.return_value.status = 200
        connection.getresponse.return_value.read.return_value = b'{"kind":"PodList","metadata":{},"items":[]}'
        return connection

    def test_reloads_server_ca_token_without_new_client(self):
        with patch('integrations.worker_stop.ssl.create_default_context') as tls, patch(
                'integrations.worker_stop.HTTPSConnection') as connect:
            connect.return_value = self.response()
            self.api.get('eks-a', '/api/v1/pods')
            self.assertEqual(connect.call_args.args[0], 'first.example.test')
            self.assertEqual(tls.call_args.kwargs, {'cadata': 'ca-one'})
            self.assertEqual(connect.return_value.request.call_args.kwargs['headers'],
                             {'Authorization': 'Bearer token-one'})
            self.rotate('v2', 'https://new.example.test', 'token-two', 'ca-two')
            self.api.get('eks-a', '/api/v1/pods')
            self.assertEqual(connect.call_args.args[0], 'new.example.test')
            self.assertEqual(tls.call_args.kwargs, {'cadata': 'ca-two'})
            self.assertEqual(connect.return_value.request.call_args.kwargs['headers'],
                             {'Authorization': 'Bearer token-two'})

    def test_missing_server_never_falls_back_to_static_endpoint(self):
        (self.root / 'v1/server').unlink()
        with patch('integrations.worker_stop.HTTPSConnection') as connect:
            with self.assertRaises(OSError):
                self.api.get('eks-a', '/api/v1/pods')
            connect.assert_not_called()

    def test_plain_files_or_mismatched_volumes_are_not_combined(self):
        (self.root / '..data').unlink()
        with self.assertRaises(ValueError):
            self.api.get('eks-a', '/api/v1/pods')
        self.api.workers['eks-a']['ca_file'] = '/different/ca.crt'
        with self.assertRaises(ValueError):
            self.api.get('eks-a', '/api/v1/pods')

    def test_malformed_mounted_endpoints_are_rejected_before_network(self):
        for i, server in enumerate(('http://bad.test', 'https://u:p@bad.test',
                                    'https://bad.test/path', 'https://bad.test?x=1',
                                    'https://bad.test#fragment', 'https://bad.test:bad')):
            with self.subTest(server=server):
                self.rotate('bad' + str(i), server, 'token', 'ca')
                with patch('integrations.worker_stop.HTTPSConnection') as connect:
                    with self.assertRaises(ValueError):
                        self.api.get('eks-a', '/api/v1/pods')
                    connect.assert_not_called()

    def test_empty_or_embedded_newline_token_is_rejected(self):
        for i, token in enumerate(('', 'one\ntwo')):
            self.rotate('token' + str(i), 'https://ok.test', token, 'ca')
            with self.assertRaises(ValueError):
                self.api.get('eks-a', '/api/v1/pods')

    def test_invalid_ca_does_not_disable_tls(self):
        with patch('integrations.worker_stop.HTTPSConnection') as connect:
            with self.assertRaises(Exception):
                self.api.get('eks-a', '/api/v1/pods')
            connect.assert_not_called()

    def test_rotation_during_request_rejects_response_and_next_try_uses_new(self):
        with patch('integrations.worker_stop.ssl.create_default_context'), patch(
                'integrations.worker_stop.HTTPSConnection') as connect:
            connection = self.response()
            connect.return_value = connection
            original = connection.getresponse.return_value
            def changed():
                self.rotate('v2', 'https://new.test', 'newtoken', 'newca')
                return original
            connection.getresponse.side_effect = changed
            with self.assertRaises(ValueError):
                self.api.get('eks-a', '/api/v1/pods')
            connection.close.assert_called_once()
            connection.getresponse.side_effect = None
            self.api.get('eks-a', '/api/v1/pods')
            self.assertEqual(connect.call_args.args[0], 'new.test')

    def test_rotation_while_reading_body_rejects_even_empty_response(self):
        with patch('integrations.worker_stop.ssl.create_default_context'), patch(
                'integrations.worker_stop.HTTPSConnection') as connect:
            connection = self.response()
            connect.return_value = connection
            def changed(*args):
                self.rotate('v2', 'https://new.test', 'newtoken', 'newca')
                return b'{"kind":"PodList","metadata":{},"items":[]}'
            connection.getresponse.return_value.read.side_effect = changed
            with self.assertRaises(ValueError):
                self.api.get('eks-a', '/api/v1/pods')

    def test_projection_change_during_file_read_is_rejected(self):
        original = Path.read_text
        switched = False
        def read(path, *args, **kwargs):
            nonlocal switched
            value = original(path, *args, **kwargs)
            if path.name == 'server' and not switched:
                switched = True
                self.rotate('v2', 'https://new.test', 'newtoken', 'newca')
            return value
        with patch.object(Path, 'read_text', read):
            with self.assertRaises(ValueError):
                self.api.get('eks-a', '/api/v1/pods')


class EvidenceRotationTests(unittest.TestCase):
    def test_rotation_between_resource_checks_never_publishes_proof(self):
        fixture = fixtures.WorkerStopTests()
        fixture.setUp()
        class RotatingAPI(WorkerAPI):
            def __init__(self):
                self.version = 1
            def credential_version(self, cluster):
                return self.version
            def get(self, cluster, path):
                reply = fixture.response(cluster, path)
                if '/pods?' in path:
                    self.version += 1
                return reply
        source = WorkerStopInput(fixture.store, RotatingAPI(), lambda: fixture.now)
        self.assertIsNone(source(fixture.event, fixture.request))

    def test_stable_generation_still_produces_same_scope_stop_evidence(self):
        fixture = fixtures.WorkerStopTests()
        fixture.setUp()
        class StableAPI(WorkerAPI):
            def __init__(self):
                pass
            def credential_version(self, cluster):
                return 1
            def get(self, cluster, path):
                return fixture.response(cluster, path)
        source = WorkerStopInput(fixture.store, StableAPI(), lambda: fixture.now)
        proof = json.loads(source(fixture.event, fixture.request))
        self.assertEqual(proof['clusters'], ['eks-a', 'eks-b'])
        self.assertEqual(proof['requestId'], 'fault-1')
