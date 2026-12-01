"""GPU-219: unresolved Spot notices are durable HOLD inputs, never guessed relocations."""
import copy
import json
import unittest
from unittest.mock import Mock

from integrations.kafka import accept_message
from recovery.policy import plan
from recovery.workflow import Workflow
from recovery.retry_policy import Runner
from test_workflow import MemoryStore, Requests
from test_checkpoint_contract import WarningProducer


EVENT = dict(event_id='spot-e1', cluster='eks-b', source='spot', category='infra',
             suggested_action='evacuate_preemptive', node='spot-node-1', job_id=None,
             generation=None, collector_healthy=True)


class SpotIdentityTests(unittest.TestCase):
    def workflow(self, execute=True):
        self.memory, self.executor = MemoryStore(), Requests()
        self.store = Mock(wraps=self.memory)
        self.flow = Workflow(self.store, self.executor, execute=execute)
        return self.flow

    def process(self, event):
        self.flow.accept(event)
        return self.flow.tick(self.store.get(event['event_id']))

    def assert_no_recovery_side_effects(self):
        self.store.claim.assert_not_called()
        self.store.placement.assert_not_called()
        self.store.fencing_record.assert_not_called()
        self.assertEqual(self.executor.calls, [])
        self.assertEqual(self.memory.job['generation'], 1)
        self.assertEqual(self.memory.fence, {})

    def test_missing_job_or_generation_is_explicit_hold_with_no_state_changes(self):
        for changes in [{}, {'job_id':''}, {'job_id':'j1'}, {'generation':1},
                        {'collector_healthy':False}, {'suggested_action':'hold'}]:
            with self.subTest(changes=changes):
                self.workflow()
                signal = dict(EVENT, **changes)
                decision = plan(signal)
                self.assertEqual(decision['suggested_action'], 'HOLD')
                self.assertEqual(decision['reason'], 'job_identity_unresolved')
                result = self.process(signal)
                self.assertEqual((result['state'], result['action'], result['reason']),
                                 ('HOLD', 'HOLD', 'job_identity_unresolved'))
                self.assert_no_recovery_side_effects()

    def test_missing_node_for_identified_job_is_hold_not_poison_message(self):
        for node in (None, '', ' '):
            with self.subTest(node=node):
                self.workflow()
                result = self.process(dict(EVENT, job_id='j1', generation=1, node=node))
                self.assertEqual(result['state'], 'HOLD')
                self.assertEqual(result['reason'], 'node_identity_unresolved')
                self.assert_no_recovery_side_effects()

    def test_existing_job_registration_is_not_used_to_guess_unknown_notice(self):
        self.workflow()
        self.memory.nodes.update(cluster='eks-b', active_nodes=['spot-node-1'], placement_generation=1)
        result = self.process(EVENT)
        self.assertIsNone(result['event']['job_id'])
        self.assertIsNone(result['event']['generation'])
        self.assert_no_recovery_side_effects()

    def test_kafka_unresolved_notice_is_saved_before_commit_and_emits_hold(self):
        self.workflow()
        consumer, message = Mock(), Mock()
        message.topic.return_value = 'gpu.fault'
        message.headers.return_value = []
        message.value.return_value = json.dumps({'type':'fault.detected','payload':EVENT}).encode()
        accept_message(consumer, self.flow, message)
        consumer.commit.assert_called_once_with(message=message, asynchronous=False)
        self.assertEqual(self.store.get(EVENT['event_id'])['state'], 'RECEIVED')
        result = self.flow.tick(self.store.get(EVENT['event_id']))
        producer = WarningProducer()
        Runner(self.store, self.flow, producer, 'recovery.action').deliver(result, 0)
        self.assertEqual(producer.payload['type'], 'recovery.held')
        self.assertEqual(producer.payload['action'], 'HOLD')
        self.assertEqual(producer.payload['reason_code'], 'job_identity_unresolved')
        self.assert_no_recovery_side_effects()

    def test_duplicate_or_repeated_poll_does_not_create_a_relocation(self):
        self.workflow()
        result = self.process(EVENT)
        self.flow.accept(copy.deepcopy(EVENT))
        self.assertEqual(self.flow.tick(self.store.get(EVENT['event_id']))['state'], 'HOLD')
        self.assertEqual(len(self.memory.events), 1)
        self.assertEqual(result['reason'], 'job_identity_unresolved')
        self.assert_no_recovery_side_effects()

    def test_observe_retains_unresolved_reason_without_claiming(self):
        self.workflow(execute=False)
        result = self.process(EVENT)
        self.assertEqual((result['state'], result['action'], result['reason']),
                         ('OBSERVED', 'HOLD', 'job_identity_unresolved'))
        self.assert_no_recovery_side_effects()

    def test_identified_running_job_keeps_spare_relocation_path(self):
        self.workflow()
        signal = dict(EVENT, job_id='j1', generation=1, cluster='eks-a')
        self.assertEqual(plan(signal)['suggested_action'], 'QUARANTINE_AND_RETRY')
        result = self.process(signal)
        self.assertEqual(result['state'], 'REQUESTED')
        self.assertEqual(self.executor.calls[0][1], 'moveToSpare')
        self.assertEqual(self.memory.job['generation'], 2)
        self.store.claim.assert_called_once()

    def test_legacy_spot_missing_identity_also_holds(self):
        signal = dict(EVENT, fault_type='spot_interruption')
        signal.pop('source')
        signal.pop('suggested_action')
        self.assertEqual(plan(signal)['suggested_action'], 'HOLD')
        self.assertEqual(plan(signal)['reason'], 'job_identity_unresolved')

    def test_explicit_none_refuse_and_unknown_cluster_keep_their_meaning(self):
        for recommendation, expected in [('none','NONE'), ('refuse','NEEDS_CONFIG_FIX')]:
            self.assertEqual(plan(dict(EVENT, suggested_action=recommendation))['suggested_action'], expected)
        self.assertEqual(plan(dict(EVENT, cluster='other'))['reason'], 'unknown_cluster')

    def test_other_failure_domains_are_unchanged(self):
        signal = dict(EVENT, source='dcgm', job_id='j1', generation=1, category='hw', raw={'xid':79})
        self.assertEqual(plan(signal)['suggested_action'], 'QUARANTINE_AND_RETRY')
