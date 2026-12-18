"""ADR-55: straggler criterion from Unleash, frozen per recovery, reported in recovery.action."""
import unittest
from unittest.mock import Mock

from integrations import feature_flags
from integrations.feature_flags import BASELINE, CANDIDATE, STRAGGLER_POLICY, Flags
from integrations.job_registration import submitted_original
from recovery.workflow import Workflow
from test_workflow import EVENT, MemoryStore, Requests

CANDIDATE_RULES = {'min_duration_seconds': 120, 'min_gain_seconds': 1}
CRITERIA = feature_flags.straggler_criteria({'straggler_criteria': {
    CANDIDATE: CANDIDATE_RULES, 'fast': {'min_duration_seconds': 60, 'min_gain_seconds': 1}}})


def straggler(duration):
    return dict(EVENT, category='straggler', suggested_action='evacuate_preemptive', collector_healthy=True,
                straggler_evidence={'duration_seconds': duration, 'cause_node': EVENT['node'],
                                    'estimated_gain_seconds': 120})


class FakeClient:
    """Unleash answer per job: the test label or the listed job IDs match a strategy whose variant is
    ``variant`` (None = a strategy without variants, as flags made before GPU-439)."""
    def __init__(self, jobs=(), tests=('straggler-v2',), error=None, variant=CANDIDATE):
        self.jobs, self.tests, self.error, self.variant, self.calls = set(jobs), set(tests), error, variant, []

    def get_variant(self, key, context):
        self.calls.append((key, context))
        if self.error:
            raise self.error
        props = context['properties']
        if not (props['ffTest'] in self.tests or props['jobId'] in self.jobs):
            return {'name': 'disabled', 'enabled': False, 'feature_enabled': False}
        if self.variant is None:
            return {'name': 'disabled', 'enabled': False, 'feature_enabled': True}
        return {'name': self.variant, 'enabled': True, 'feature_enabled': True}


class FlagsTests(unittest.TestCase):
    def test_no_client_or_job_is_baseline(self):
        self.assertEqual(Flags().criterion(STRAGGLER_POLICY, 'j1', 'straggler-v2'), BASELINE)
        self.assertEqual(Flags(FakeClient(jobs={'j1'})).criterion(STRAGGLER_POLICY, None), BASELINE)

    def test_label_and_rollout_pick_candidate(self):
        flags = Flags(FakeClient(jobs={'j9'}))
        self.assertEqual(flags.criterion(STRAGGLER_POLICY, 'j1', 'straggler-v2'), CANDIDATE)
        self.assertEqual(flags.criterion(STRAGGLER_POLICY, 'j9'), CANDIDATE)
        self.assertEqual(flags.criterion(STRAGGLER_POLICY, 'j1'), BASELINE)

    def test_variant_name_is_the_criterion(self):
        self.assertEqual(Flags(FakeClient(variant='fast')).criterion(STRAGGLER_POLICY, 'j1', 'straggler-v2'), 'fast')
        self.assertEqual(Flags(FakeClient(variant=BASELINE)).criterion(STRAGGLER_POLICY, 'j1', 'straggler-v2'),
                         BASELINE)
        self.assertEqual(Flags(FakeClient(variant=None)).criterion(STRAGGLER_POLICY, 'j1', 'straggler-v2'), CANDIDATE)
        self.assertEqual(Flags(FakeClient(variant='Bad Name!')).criterion(STRAGGLER_POLICY, 'j1', 'straggler-v2'),
                         BASELINE)

    def test_invalid_label_is_not_sent_and_sdk_error_is_baseline(self):
        client = FakeClient(tests={'Bad Label'})
        self.assertEqual(Flags(client).criterion(STRAGGLER_POLICY, 'j1', 'Bad Label'), BASELINE)
        self.assertEqual(client.calls[0][1]['properties']['ffTest'], '')
        self.assertEqual(Flags(FakeClient(error=RuntimeError('down'))).criterion(STRAGGLER_POLICY, 'j1', 'straggler-v2'),
                         BASELINE)

    def test_config_validation(self):
        self.assertEqual(feature_flags.config(None)['url'], '')
        self.assertEqual(feature_flags.config({'url': 'http://unleash.platform.svc:4242/api'})['refresh_seconds'], 15)
        for bad in ({'url': 'unleash'}, {'token': 'x'}, {'refresh_seconds': 1}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                feature_flags.config(bad)
        self.assertEqual(feature_flags.straggler_criteria({}), {BASELINE: feature_flags.STRAGGLER_BASELINE})
        legacy = feature_flags.straggler_criteria({'straggler_candidate': CANDIDATE_RULES})
        self.assertEqual(legacy[CANDIDATE], CANDIDATE_RULES)
        self.assertEqual(set(CRITERIA), {BASELINE, CANDIDATE, 'fast'})
        for bad in ({'straggler_candidate': {'min_duration_seconds': 0, 'min_gain_seconds': 1}},
                    {'straggler_criteria': {BASELINE: CANDIDATE_RULES}},
                    {'straggler_criteria': {'Bad Name': CANDIDATE_RULES}},
                    {'straggler_criteria': {'x': {'min_duration_seconds': 60}}},
                    {'straggler_criteria': {CANDIDATE: CANDIDATE_RULES}, 'straggler_candidate': CANDIDATE_RULES}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                feature_flags.straggler_criteria(bad)
        self.assertEqual(feature_flags.straggler_rules('unknown', CRITERIA), feature_flags.STRAGGLER_BASELINE)

    def test_missing_url_or_token_disables(self):
        self.assertIsNone(feature_flags.create({'url': 'http://u:4242/api'}, token='').client)
        self.assertIsNone(feature_flags.create(None, token='t').client)


class StragglerCriterionTests(unittest.TestCase):
    def run_flow(self, duration, client, ff_test=None, criteria=CRITERIA):
        store, requests = MemoryStore(), Requests()
        store.nodes['gpu_count'] = 4
        if ff_test:
            store.nodes['ff_test'] = ff_test
        capacity = Mock()
        capacity.check.return_value = True
        flow = Workflow(store, requests, execute=True, straggler_capacity=capacity,
                        flags=Flags(client), straggler_criteria=criteria)
        signal = straggler(duration)
        flow.accept(signal)
        return flow, store, requests, flow.tick(store.get(signal['event_id']))

    def test_test_label_uses_candidate_threshold(self):
        _, _, requests, result = self.run_flow(150, FakeClient(), ff_test='straggler-v2')
        self.assertEqual(result['criteria'], {STRAGGLER_POLICY: CANDIDATE})
        self.assertEqual(result['state'], 'REQUESTED')
        self.assertEqual(len(requests.calls), 1)

    def test_unlabelled_job_keeps_baseline_threshold(self):
        _, _, requests, result = self.run_flow(150, FakeClient())
        self.assertEqual(result['criteria'], {STRAGGLER_POLICY: BASELINE})
        self.assertEqual((result['state'], result['reason']), ('HOLD', 'straggler_evidence_incomplete'))
        self.assertEqual(requests.calls, [])

    def test_third_criterion_uses_its_threshold(self):
        _, _, requests, result = self.run_flow(90, FakeClient(variant='fast'), ff_test='straggler-v2')
        self.assertEqual(result['criteria'], {STRAGGLER_POLICY: 'fast'})
        self.assertEqual(result['state'], 'REQUESTED')

    def test_candidate_without_configured_thresholds_behaves_as_baseline(self):
        _, _, _, result = self.run_flow(150, FakeClient(), ff_test='straggler-v2', criteria=None)
        self.assertEqual(result['criteria'], {STRAGGLER_POLICY: CANDIDATE})
        self.assertEqual(result['reason'], 'straggler_evidence_incomplete')

    def test_frozen_criterion_survives_flag_change(self):
        client = FakeClient()
        flow, store, _, result = self.run_flow(150, client, ff_test='straggler-v2')
        client.tests = set()  # operator turns the test label off after the decision
        again = flow.freeze_straggler_criterion(result, result['event'])
        self.assertEqual(flow.straggler_criterion(again), CANDIDATE)
        self.assertEqual(len(client.calls), 1)

    def test_record_without_criteria_is_baseline(self):
        self.assertEqual(Workflow(MemoryStore(), Requests()).straggler_criterion({}), BASELINE)


class RegistrationTests(unittest.TestCase):
    def envelope(self, **payload):
        body = dict(jobset_name='job-abc-g0001', jobset_sha256='a' * 64,
                    jobset_uri='s3://ckpt/code/abc/jobset.json', gpus=2, **payload)
        return dict(schema_version=1, job_id='abc', generation=1, event_id='e1', source='backend', payload=body)

    def test_ff_test_is_registered_when_valid(self):
        self.assertEqual(submitted_original(self.envelope(ff_test='straggler-v2'))['ff_test'], 'straggler-v2')
        self.assertNotIn('ff_test', submitted_original(self.envelope()))
        with self.assertRaises(ValueError):
            submitted_original(self.envelope(ff_test='Straggler V2'))


class ResultPayloadTests(unittest.TestCase):
    def test_criteria_is_published(self):
        import json
        from recovery.retry_policy import Runner
        record = dict(event=dict(straggler(150), event_id='e9'), state='RECOVERED', finalized=True,
                      action='QUARANTINE_AND_RETRY', criteria={STRAGGLER_POLICY: CANDIDATE})
        producer = Mock()
        producer.flush.return_value = 0

        def produce(topic, key, value, on_delivery):
            produce.sent = json.loads(value)
            on_delivery(None, None)
        producer.produce.side_effect = produce
        runner = Runner(Mock(), Mock(), producer, 'recovery.action')
        runner._deliver_result(record, 1000.0, lambda **values: dict(record, **values))
        self.assertEqual(produce.sent['payload']['criteria'], {STRAGGLER_POLICY: CANDIDATE})
        self.assertEqual(produce.sent['criteria'], {STRAGGLER_POLICY: CANDIDATE})


if __name__ == '__main__':
    unittest.main()
