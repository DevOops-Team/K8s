import copy
import unittest
from decimal import Decimal
from integrations.hold_control import snapshot
from recovery.vpn_hold import config
from runtime.scheduling import Schedule, recheckable
from test_vpn_hold import NOW, outage, normalization
import test_vpn_hold as vpn_examples
import test_snapshot_delivery as snapshot_examples


class RetiredVPNHistoryTests(unittest.TestCase):
    setUp = vpn_examples.VPNTests.setUp
    step = vpn_examples.VPNTests.step
    receive = vpn_examples.VPNTests.receive

    def retire(self):
        self.flow.vpn_policy = config()
        self.receive(outage())
        return self.store.save('vpn-down', hold_recheck_retired=True,
                               hold_recheck_retired_reason='job.cancelled')

    def test_cancelled_legacy_hold_closes_from_old_decimal_evidence_without_restart(self):
        held = self.retire()
        event = normalization()
        for key in ('vpn_tunnels_up', 'vpn_tunnels_total', 'instances_running', 'instances_impaired'):
            event['site_evidence'][key] = Decimal(event['site_evidence'][key])
        self.flow.accept(normalization())
        self.store.events['vpn-up']['event'] = event
        self.store.save('vpn-up', state='IGNORED', reason='vpn_recovery_evidence_invalid')
        before = copy.deepcopy(self.store.fencing.item)
        self.assertTrue(recheckable(held, NOW+10000))
        selected = Schedule().operations([held], {}, NOW+10000, True)
        self.assertEqual(len(selected), 1)
        self.assertIsNone(selected[0][1])  # Do not just retire it again forever.
        result = self.step(now=NOW+10000)
        self.assertEqual(result['state'], 'IGNORED')
        self.assertEqual(result['reason'], 'management_path_recovered_without_restart')
        self.assertFalse(snapshot(result)['serviceInterruption']['blocked'])
        self.assertEqual(self.store.fencing.item, before)
        self.assertEqual(self.requests.calls, [])

    def test_retirement_never_fabricates_normalization_or_execution_authority(self):
        held = self.retire()
        result = self.step(now=NOW+10000)
        self.assertEqual(result['state'], 'HOLD')
        self.assertNotIn('vpn_recovery_event_id', result)
        self.assertEqual(self.requests.calls, [])
        self.assertFalse(snapshot(result)['serviceInterruption']['blocked'])
        active = dict(held, hold_recheck_retired=False)
        self.assertTrue(snapshot(active)['serviceInterruption']['blocked'])
        unknown = dict(held, hold_recheck_retired_reason='manual_pause')
        self.assertTrue(snapshot(unknown)['serviceInterruption']['blocked'])

    def test_wrong_execution_normalization_does_not_close_legacy_history(self):
        self.retire()
        event = normalization(); event['job_id'] = 'unrelated'
        self.flow.accept(event)
        self.store.save('vpn-up', state='IGNORED', reason='vpn_recovery_evidence_invalid')
        self.assertEqual(self.step(now=NOW+10000)['state'], 'HOLD')
        self.assertEqual(self.requests.calls, [])


class RetiredVPNProjectionTests(unittest.TestCase):
    setUp = snapshot_examples.SnapshotDeliveryTests.setUp
    publish = snapshot_examples.SnapshotDeliveryTests.publish

    def test_cancellation_republishes_false_with_a_new_version_without_cache_expiry(self):
        record = self.table.items['event#e']
        record['event'] = dict(outage(), event_id='e')
        record['reason'] = 'collector_unhealthy'
        self.publish(1000)
        self.assertTrue(self.messages[-1]['payload']['serviceInterruption']['blocked'])
        record.update(hold_recheck_retired=True, hold_recheck_retired_reason='job.cancelled')
        self.publish(1001)
        self.assertEqual(len(self.messages), 2)
        self.assertEqual(self.messages[-1]['payload']['stateVersion'], 2)
        self.assertFalse(self.messages[-1]['payload']['serviceInterruption']['blocked'])
