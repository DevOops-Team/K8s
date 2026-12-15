import copy
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import Mock

from integrations.dynamodb import RecoveryBlocked, RetryLimitReached
from recovery.vpn_hold import config, down, recovered
from recovery.retry_policy import Runner
from recovery.workflow import Workflow
from runtime.scheduling import Schedule, recheckable
from test_init_wait import InboxStore
from test_workflow import Requests

NOW = 2_000_000_000


def iso(at):
    return datetime.fromtimestamp(at, timezone.utc).isoformat()


def outage(rid='vpn-down', at=NOW):
    return dict(event_id=rid, source='site', category='network', suggested_action='hold',
        collector_healthy=False, cluster='eks-a', job_id='j1', generation=1, node=None,
        site_evidence=dict(state='down', cause='management_path', observed_at=iso(at),
            aws_observed_at=iso(at), vpn_tunnels_up=0, vpn_tunnels_total=2,
            instances_running=5, instances_impaired=0))


def normalization(rid='vpn-up', target='vpn-down', at=NOW+60):
    event = outage(rid, at)
    event.update(category='site', suggested_action='none', collector_healthy=True)
    event['site_evidence'].update(state='recovered', recovers_event_id=target, vpn_tunnels_up=2, job_running=False)
    event['site_evidence'].pop('cause')
    return event


class VPNTests(unittest.TestCase):
    def setUp(self):
        self.now = NOW
        self.store, self.requests = InboxStore(), Requests()
        self.store.adapter.clock = lambda: self.now
        self.requests.vpn_worker_ready = Mock(return_value='credential-1')
        self.flow = Workflow(self.store, self.requests, True,
            vpn_policy=dict(enabled=True, contracts_confirmed=True, stable_seconds=30))
        self.runner = Runner(self.store, self.flow, Mock(), 'recovery.action')

    def receive(self, event):
        self.flow.accept(event)
        return self.step(event['event_id'])

    def step(self, rid='vpn-down', now=None):
        if now is not None:
            self.now = now
        return self.runner.operation(self.store.get(rid), self.now, False)

    def restore(self):
        self.now = NOW + 60
        self.receive(normalization())
        return self.step()

    def test_stop_has_no_rr_no_retry_consumption_and_is_idempotent(self):
        record = self.receive(outage())
        self.assertEqual(record['state'], 'HOLD')
        self.assertTrue(record['vpn_stop_requested'])
        self.assertEqual(self.store.fencing.item['generation'], 2)
        self.assertNotIn('owner', self.store.fencing.item)
        self.assertNotIn('retry_count', self.store.fencing.item)
        self.assertEqual(self.requests.calls, [])
        self.assertEqual(self.requests.stop_calls, [])
        self.assertTrue(recheckable(record, NOW))
        self.step()
        self.assertEqual(len(self.store.fencing.calls), 1)

    def test_recovery_requires_link_stable_real_connection_then_uses_same_generation(self):
        self.receive(outage())
        self.assertEqual(self.restore()['state'], 'HOLD')
        self.assertEqual(self.step(now=NOW+89)['state'], 'HOLD')
        record = self.step(now=NOW+90)
        self.assertEqual(record['state'], 'REQUESTED')
        self.assertTrue(record['vpn_resume_approved'])
        self.assertEqual(self.requests.calls[0][1], 'restartInPlace')
        self.assertEqual(self.store.fencing.item['generation'], 2)
        self.assertEqual(self.store.fencing.item['retry_count'], 1)
        self.store.claim(outage())
        self.assertEqual(self.store.fencing.item['retry_count'], 1)

    def test_connection_failure_and_credential_rotation_reset_stability(self):
        self.receive(outage())
        self.restore()
        self.requests.vpn_worker_ready.return_value = None
        self.assertIsNone(self.step(now=NOW+80)['vpn_stable_since'])
        self.requests.vpn_worker_ready.return_value = 'credential-2'
        self.assertEqual(self.step(now=NOW+90)['vpn_stable_since'], NOW+90)
        self.requests.vpn_worker_ready.return_value = 'credential-3'
        self.assertEqual(self.step(now=NOW+110)['vpn_stable_since'], NOW+110)
        self.assertEqual(self.requests.calls, [])

    def test_stability_timer_completes_without_new_evidence_amid_historical_holds(self):
        self.receive(outage())
        self.restore()  # The linked normalization has already started the timer.
        history = [dict(event=dict(event_id=f'a-history-{i}', job_id=f'history-{i}', generation=1),
                        state='HOLD', published=True,
                        reason='registered recovery job metadata missing') for i in range(71)]
        scheduler = Schedule()
        for now in range(NOW + 60, NOW + 91, 5):
            records = history + [self.store.get('vpn-down'), self.store.get('vpn-up')]
            for record, _ in scheduler.operations(records, {}, now, True):
                if record['event']['event_id'] == 'vpn-down':
                    self.step(now=now)
        self.assertEqual(self.store.get('vpn-down')['state'], 'REQUESTED')
        self.assertEqual(len(self.requests.calls), 1)
        self.assertEqual(self.requests.calls[0][1], 'restartInPlace')
        self.assertEqual(self.store.fencing.item['generation'], 2)

    def test_wrong_link_generation_cluster_or_stale_recovery_cannot_resume(self):
        self.receive(outage())
        for field, value in [('generation', 2), ('cluster', 'eks-b'), ('job_id', 'other')]:
            signal = normalization(rid='bad-'+field)
            signal[field] = value
            self.assertEqual(self.receive(signal)['reason'], 'vpn_recovery_evidence_invalid')
        self.now = NOW+1000
        self.assertEqual(self.receive(normalization(rid='stale'))['reason'], 'vpn_recovery_evidence_invalid')
        self.assertNotIn('vpn_recovery_event_id', self.store.get('vpn-down'))

    def test_legacy_hold_closes_history_without_touching_spot_recovery(self):
        self.flow.vpn_policy = config()
        held = self.receive(outage())
        self.assertEqual(held['reason'], 'collector_unhealthy')
        self.store.fencing.item.update(generation=2, recovery_id='spot-recovery')
        before = copy.deepcopy(self.store.fencing.item)
        self.now = NOW+60
        self.receive(normalization())
        self.assertEqual(self.store.get('vpn-down')['reason'], 'management_path_recovered_without_restart')
        self.assertEqual(self.store.get('vpn-down')['state'], 'IGNORED')
        self.assertEqual(self.store.get('vpn-down')['pending_results'][0]['state'], 'HOLD')
        self.assertEqual(self.store.fencing.item, before)
        self.assertEqual(self.requests.calls, [])

    def test_already_ignored_historical_normalization_closes_only_legacy_hold(self):
        self.flow.vpn_policy = config()
        self.receive(outage())
        self.flow.accept(normalization())
        self.store.save('vpn-up', state='IGNORED', action='NONE', reason='NONE')
        # The old version already consumed none; no new signal or approval arrives.
        before = copy.deepcopy(self.store.fencing.item)
        self.assertTrue(recheckable(self.store.get('vpn-down'), NOW + 10000))
        result = self.step(now=NOW + 10000)
        self.assertEqual(result['state'], 'IGNORED')
        self.assertEqual(result['vpn_recovery_event_id'], 'vpn-up')
        self.assertTrue(result['hold_recheck_retired'])
        self.assertEqual(self.store.fencing.item, before)
        self.assertEqual(self.requests.calls, [])

    def test_historical_normalization_never_releases_stop_hold_or_wrong_execution(self):
        for wrong in ({'generation': 2}, {'cluster': 'eks-b'}, {'job_id': 'other'}):
            self.setUp()
            self.flow.vpn_policy = config()
            self.receive(outage())
            event = normalization()
            event.update(wrong)
            self.flow.accept(event)
            self.store.save('vpn-up', state='IGNORED', action='NONE', reason='NONE')
            self.assertEqual(self.step(now=NOW + 10000)['state'], 'HOLD')
        self.setUp()
        self.receive(outage())  # This policy stopped the old run: history closure is insufficient.
        self.flow.accept(normalization())
        self.store.save('vpn-up', state='IGNORED', action='NONE', reason='NONE')
        self.assertEqual(self.step(now=NOW + 10000)['state'], 'HOLD')
        self.assertFalse(self.store.get('vpn-down').get('hold_recheck_retired', False))

    def test_unrelated_s3_hold_not_closed_by_normalization(self):
        self.flow.accept(outage())
        self.store.save('vpn-down', state='HOLD', reason='init failure is not transient; verify permissions and configuration before retry')
        self.receive(normalization())
        self.assertEqual(self.store.get('vpn-down')['state'], 'HOLD')

    def test_user_cancel_and_changed_authority_block_auto_resume(self):
        for change in ('cancel', 'authority'):
            self.setUp()
            self.receive(outage())
            self.restore()
            if change == 'cancel':
                self.store.nodes['user_stop_generation'] = 1
            else:
                self.store.fencing.item['recovery_id'] = 'other'
            self.assertEqual(self.step(now=NOW+90)['state'], 'HOLD')
            self.assertEqual(self.requests.calls, [])

    def test_no_checkpoint_and_exhausted_retry_budget_never_restart(self):
        self.receive(outage())
        self.restore()
        self.store.fencing.item['recovery_resume_gen'] = None
        self.assertEqual(self.step(now=NOW+90)['state'], 'HOLD')
        self.assertEqual(self.requests.calls, [])
        self.store.fencing.item['recovery_resume_gen'] = 1
        self.store.fencing.item['retry_count'] = 3
        self.assertEqual(self.step(now=NOW+91)['state'], 'HOLD')
        self.assertEqual(self.requests.calls, [])

    def test_down_again_invalidates_old_normalization_without_new_generation(self):
        self.receive(outage())
        self.restore()
        self.now = NOW+70
        self.receive(outage('down-again', self.now))
        self.assertIsNone(self.store.get('vpn-down')['vpn_recovery_event_id'])
        self.assertEqual(self.step(now=NOW+100)['state'], 'HOLD')
        self.assertEqual(self.store.fencing.item['generation'], 2)
        self.receive(normalization('up-again', 'down-again', NOW+100))
        self.step()
        self.assertEqual(self.step(now=NOW+130)['state'], 'REQUESTED')

    def test_restart_after_fence_write_recovers_without_another_increment(self):
        signal = outage()
        scoped = dict(signal, jobset_uid='initial-uid')
        self.flow.accept(signal)
        self.store.stop_vpn_execution(scoped)
        self.store.save('vpn-down', state='HOLD', reason='vpn_management_path_down', vpn_stop_pending=True)
        self.assertTrue(self.step()['vpn_stop_requested'])
        self.assertEqual(len(self.store.fencing.calls), 1)

    def test_dynamodb_integral_decimal_site_counts_are_valid_but_bool_and_fraction_are_not(self):
        signal = outage()
        for key in ('vpn_tunnels_up', 'vpn_tunnels_total', 'instances_running', 'instances_impaired'):
            signal['site_evidence'][key] = Decimal(signal['site_evidence'][key])
        self.assertTrue(down(signal, NOW))
        restored = normalization()
        for key in ('vpn_tunnels_up', 'vpn_tunnels_total', 'instances_running', 'instances_impaired'):
            restored['site_evidence'][key] = Decimal(restored['site_evidence'][key])
        self.assertTrue(recovered(restored, signal, NOW + 60))
        for invalid in (True, Decimal('0.5'), '2'):
            restored['site_evidence']['vpn_tunnels_up'] = invalid
            self.assertFalse(recovered(restored, signal, NOW + 60))

    def test_evidence_and_config_fail_closed(self):
        self.assertFalse(config()['enabled'])
        for value in (dict(enabled=True), dict(enabled=1), dict(stable_seconds=0), dict(extra=True)):
            with self.assertRaises(ValueError):
                config(value)
        for evidence in (dict(cause='undetermined'), dict(vpn_tunnels_up=1),
                         dict(aws_observed_at=iso(NOW-400)), dict(instances_running=0)):
            signal = outage()
            signal['site_evidence'].update(evidence)
            self.assertFalse(down(signal, NOW))

    def test_observe_never_stops_or_closes_holds(self):
        self.flow.execute = False
        self.assertEqual(self.receive(outage())['state'], 'OBSERVED')
        self.assertEqual(self.store.fencing.calls, [])

    def test_unverified_placement_never_advances_execution_authority(self):
        for change in ({'jobset_uid': None}, {'placement_generation': 0}, {'cluster': 'eks-b'}):
            self.setUp()
            self.store.nodes.update(change)
            result = self.receive(outage())
            self.assertEqual(result['state'], 'HOLD')
            self.assertFalse(result.get('vpn_stop_requested', False))
            self.assertEqual(self.store.fencing.item['generation'], 1)

    def test_long_outage_starts_stop_deadline_only_when_rr_is_authorized(self):
        self.receive(outage())
        self.assertNotIn('stop_wait_deadline', self.store.fencing.item)
        self.now = NOW+3600
        self.receive(normalization(at=self.now))
        self.step()
        self.assertEqual(self.step(now=NOW+3630)['state'], 'REQUESTED')
        deadline = self.store.fencing.item['stop_wait_deadline']
        self.assertEqual(deadline, NOW+3630+self.store.adapter.stop_timeout_seconds)
        self.store.claim(outage())
        self.assertEqual(self.store.fencing.item['stop_wait_deadline'], deadline)

    def test_normalization_delivered_before_down_is_retained_for_link_retry(self):
        self.now = NOW+60
        self.assertEqual(self.receive(normalization())['state'], 'RECEIVED')
        self.receive(outage())
        self.now += 30
        self.assertEqual(self.step('vpn-up')['reason'], 'vpn_recovery_linked')
        self.assertEqual(self.store.get('vpn-down')['vpn_recovery_event_id'], 'vpn-up')

    def test_dependency_error_backs_off_without_a_restart(self):
        self.receive(outage())
        self.restore()
        self.requests.vpn_worker_ready.side_effect = TimeoutError
        result = self.step(now=NOW+70)
        self.assertEqual(result['state'], 'HOLD')
        self.assertEqual(result['vpn_poll_error'], 'TimeoutError')
        count = self.requests.vpn_worker_ready.call_count
        self.step(now=NOW+71)
        self.assertEqual(self.requests.vpn_worker_ready.call_count, count)
        self.assertEqual(self.requests.calls, [])

    def test_runner_restart_preserves_connection_stability_and_stop_identity(self):
        self.receive(outage())
        self.restore()
        self.runner = Runner(self.store, self.flow, Mock(), 'recovery.action')
        self.assertEqual(self.step(now=NOW+90)['state'], 'REQUESTED')
        self.assertEqual(self.store.fencing.item['generation'], 2)
        self.assertEqual(len(self.requests.calls), 1)

    def test_expired_restoration_does_not_resume_after_controller_downtime(self):
        self.receive(outage())
        self.restore()
        self.assertEqual(self.step(now=NOW+500)['state'], 'HOLD')
        self.assertEqual(self.requests.calls, [])

    def test_missing_vpn_owner_or_execution_rejection_never_stops(self):
        for changes in ({'owner':'eks-b'}, {'owner':None}, {'rejected_generation':1}):
            self.setUp()
            self.store.fencing.item.update(changes)
            self.receive(outage())
            self.assertEqual(self.store.fencing.item['generation'], 1)
            self.assertEqual(self.requests.calls, [])

    def test_vpn_recovery_does_not_override_a_related_code_or_init_failure(self):
        for changes in (dict(suggested_action='refuse', category='app', source='pod'),
                        dict(component='ckpt-init', exit_code=4, detail={'transient':False},
                             jobset_uid='initial-uid', pod_uid='pod-uid')):
            self.setUp()
            self.receive(outage())
            self.restore()
            signal = dict(outage('another-failure'), **changes)
            self.flow.accept(signal)
            self.assertEqual(self.step(now=NOW+90)['state'], 'HOLD')
            self.assertEqual(self.requests.calls, [])


if __name__ == '__main__':
    unittest.main()
