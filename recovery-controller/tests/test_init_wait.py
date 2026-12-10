import copy
import json
import unittest
from unittest.mock import Mock
from integrations.kafka import accept_message
from recovery.retry_policy import Runner
from recovery.workflow import Workflow
from test_init_failure import ConnectedStore, event
from test_workflow import Requests


class InboxStore(ConnectedStore):
    def accept(self, signal, digest):
        super().accept(signal, digest)
        self.events[signal['event_id']].setdefault('created_at', 1000)

    def records(self):
        return list(copy.deepcopy(self.events).values())


class InitClassifierWaitTests(unittest.TestCase):
    def setUp(self):
        self.store, self.requests = InboxStore(), Requests()
        self.flow = Workflow(self.store, self.requests, execute=True)
        self.runner = Runner(self.store, self.flow, Mock(), 'recovery.action')
        self.signal = event(4)
        self.flow.accept(self.signal)

    def tick(self, now):
        return self.runner.operation(self.store.get('e1'), now, False)

    def fault(self, **changes):
        signal = dict(event_id='classifier', job_id='j1', generation=1,
                      cluster='eks-a', source='pod', category='app',
                      suggested_action='restart_in_place',
                      classification_type='fault.detected')
        signal.update(changes)
        self.flow.accept(signal)
        return signal

    def test_wait_has_no_claim_generation_change_or_request(self):
        self.assertEqual(self.tick(1000)['init_failed_deadline'], 1300)
        self.assertEqual(self.tick(1299)['state'], 'RECEIVED')
        self.assertEqual(self.store.fencing.calls, [])
        self.assertEqual(self.requests.calls, [])

    def test_missing_uid_is_only_decided_after_wait_expires(self):
        self.store.events['e1']['event']['pod_uid'] = None
        self.assertEqual(self.tick(1000)['state'], 'RECEIVED')
        result = self.tick(1300)
        self.assertEqual((result['state'], result['failure_class']),
                         ('HOLD', 'INIT_IDENTITY_MISSING'))
        self.assertEqual(self.store.fencing.calls, [])

    def test_no_classifier_falls_back_to_bounded_group_recovery(self):
        self.assertEqual(self.tick(1300)['state'], 'CLAIMED')
        self.assertEqual(self.tick(1301)['state'], 'REQUESTED')
        self.assertEqual(self.requests.calls[0][1], 'restartInPlace')
        self.assertEqual(self.store.fencing.item['retry_count'], 1)

    def test_nontransient_holds_immediately_and_later_classifier_cannot_claim(self):
        self.store.events['e1']['event']['detail'] = {'transient': False}
        result = self.tick(1000)
        self.assertEqual((result['state'], result['failure_class']), ('HOLD', 'INIT_NON_TRANSIENT_FAILURE'))
        signal = self.fault()
        blocked = self.runner.operation(self.store.get(signal['event_id']), 1050, False)
        self.assertEqual((blocked['state'], blocked['related_event_id']), ('HOLD', 'e1'))
        self.assertEqual(len(self.store.fencing.calls), 1)
        self.assertEqual(self.store.fencing.item['generation'], 2)
        self.assertEqual(self.requests.calls, [])

    def test_late_job_placed_verifies_uid_without_restarting(self):
        self.store.events['e1']['event']['detail'] = {'transient': False}
        self.store.nodes.pop('placement_generation')
        signal = self.fault()
        # Controller may scan the classifier before the earlier init report.
        result = self.runner.operation(self.store.get(signal['event_id']), 1000, False)
        self.assertEqual(result['state'], 'HOLD')
        self.assertEqual(self.tick(1001)['failure_class'], 'INIT_IDENTITY_UNVERIFIED')
        self.store.nodes['initial_jobset_identity'] = dict(generation=1, cluster='eks-a', jobset_uid='wrong')
        self.assertEqual(self.tick(1002)['failure_class'], 'INIT_IDENTITY_UNVERIFIED')
        self.store.nodes['initial_jobset_identity']['jobset_uid'] = 'initial-uid'
        self.assertEqual(self.tick(1003)['failure_class'], 'INIT_NON_TRANSIENT_FAILURE')
        self.assertEqual(self.requests.calls, [])

    def test_missing_init_uid_blocks_restart_without_borrowing_registered_uid(self):
        self.store.events['e1']['event'].update(detail={'transient': False}, jobset_uid=None)
        self.assertEqual(self.tick(1000)['failure_class'], 'INIT_IDENTITY_MISSING')
        signal = self.fault()
        self.assertEqual(self.runner.operation(self.store.get(signal['event_id']), 1001, False)['state'], 'HOLD')
        self.assertEqual(self.requests.calls, [])

    def test_classifier_before_or_during_wait_delegates_without_init_claim(self):
        for kind in ('fault.detected', 'fault.held', 'fault.reclassified'):
            with self.subTest(kind=kind):
                self.setUp()
                self.tick(1000)
                self.fault(classification_type=kind)
                result = self.tick(1050)
                self.assertEqual(result['state'], 'IGNORED')
                self.assertEqual(result['related_event_id'], 'classifier')
                self.assertEqual(self.store.fencing.calls, [])
                self.assertEqual(self.requests.calls, [])

    def test_classifier_already_present_before_first_reconcile(self):
        self.fault()
        self.assertEqual(self.tick(1300)['state'], 'IGNORED')

    def test_unrelated_job_generation_cluster_are_not_used(self):
        for change in (dict(job_id='other'), dict(generation=2), dict(cluster='eks-b')):
            with self.subTest(change=change):
                self.setUp()
                self.fault(**change)
                self.assertEqual(self.tick(1300)['state'], 'CLAIMED')

    def test_lifecycle_and_other_init_are_not_classifier_evidence(self):
        self.store.events['other'] = dict(state='RECEIVED', event=dict(
            self.signal, event_id='other'))
        self.assertEqual(self.tick(1299)['state'], 'RECEIVED')

    def test_stale_ignored_observed_classifications_do_not_suppress_fallback(self):
        for state in ('STALE', 'IGNORED', 'OBSERVED'):
            with self.subTest(state=state):
                self.setUp()
                self.fault()
                self.store.events['classifier']['state'] = state
                self.assertEqual(self.tick(1300)['state'], 'CLAIMED')

    def test_duplicate_and_restart_keep_original_deadline(self):
        self.tick(1000)
        self.flow.accept(self.signal)
        self.runner = Runner(self.store, self.flow, Mock(), 'recovery.action',
                             {'init_failed_wait_seconds': 999})
        self.assertEqual(self.tick(1299)['init_failed_deadline'], 1300)
        self.assertEqual(self.tick(1300)['state'], 'CLAIMED')

    def test_failed_scan_never_means_classifier_absent(self):
        def records():
            yield dict(state='RECEIVED', event=self.fault())
            raise OSError('second page unavailable')
        self.store.records = records
        with self.assertRaises(OSError):
            self.tick(1300)
        self.assertEqual(self.store.fencing.calls, [])

    def test_superseded_generation_does_not_wait_or_claim(self):
        self.store.fencing.item['generation'] = 2
        self.assertEqual(self.tick(1000)['state'], 'STALE')
        self.assertEqual(self.store.fencing.calls, [])

    def test_committed_claim_replays_without_wait_or_delegation(self):
        self.store.adapter.claim(self.signal)
        self.fault()
        self.assertEqual(self.tick(1000)['state'], 'REQUESTED')
        self.assertEqual(self.store.fencing.item['retry_count'], 1)

    def test_observe_never_waits_or_executes(self):
        self.flow.execute = False
        self.assertEqual(self.tick(1000)['state'], 'OBSERVED')
        self.assertEqual(self.store.fencing.calls, [])

    def test_late_fault_never_undoes_an_init_claim(self):
        self.assertEqual(self.tick(1300)['state'], 'CLAIMED')
        self.fault()
        self.assertEqual(self.tick(1301)['state'], 'REQUESTED')
        self.assertEqual(self.store.fencing.item['retry_count'], 1)

    def test_configurable_wait_does_not_spend_api_retry_budget(self):
        self.runner.policy['init_failed_wait_seconds'] = 60
        self.assertEqual(self.tick(1059)['state'], 'RECEIVED')
        self.assertNotIn('api_attempts', self.store.get('e1'))
        self.assertEqual(self.tick(1060)['state'], 'CLAIMED')

    def test_kafka_init_is_durable_before_offset_commit(self):
        consumer, message = Mock(), Mock()
        message.topic.return_value = 'job.lifecycle'
        message.headers.return_value = []
        message.value.return_value = json.dumps(dict(
            schema_version=1, type='job.init_failed', event_id='kafka-init',
            job_id='j1', generation=1, cluster='eks-a',
            payload=dict(exit_code=4, pod_uid='pod-uid', jobset_uid='initial-uid'))).encode()
        consumer.commit.side_effect = lambda **kw: self.assertIn('kafka-init', self.store.events)
        accept_message(consumer, self.flow, message)
        consumer.commit.assert_called_once()
        result = self.runner.operation(self.store.get('kafka-init'), 1001, False)
        self.assertEqual(result['state'], 'RECEIVED')

    def test_classifier_path_creates_one_request_and_init_never_restarts(self):
        self.tick(1000)
        self.fault()
        self.assertEqual(self.runner.operation(self.store.get('classifier'), 1001, False)['state'], 'CLAIMED')
        self.assertEqual(self.tick(1002)['state'], 'IGNORED')
        self.assertEqual(self.runner.operation(self.store.get('classifier'), 1003, False)['state'], 'REQUESTED')
        self.assertEqual(self.tick(1400)['state'], 'IGNORED')
        self.assertEqual(len(self.requests.calls), 1)
        self.assertEqual(self.store.fencing.item['retry_count'], 1)

    def test_classifier_hold_is_not_bypassed_by_init_retry(self):
        self.fault(suggested_action='hold')
        self.assertEqual(self.runner.operation(self.store.get('classifier'), 1001, False)['state'], 'HOLD')
        self.assertEqual(self.tick(1300)['state'], 'IGNORED')
        self.assertEqual(self.store.fencing.calls, [])

    def test_terminal_hold_is_not_released_by_late_classifier(self):
        self.store.events['e1']['event']['detail'] = {'transient': False}
        self.assertEqual(self.tick(1300)['state'], 'HOLD')
        self.fault()
        self.assertEqual(self.tick(1400)['state'], 'HOLD')
