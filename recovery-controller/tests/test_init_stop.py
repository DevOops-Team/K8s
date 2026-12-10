import copy
import unittest
from unittest.mock import Mock

from integrations.dynamodb import RecoveryBlocked, RetryLimitReached
from recovery.init_stop import enforce
from recovery.retry_policy import Runner
from recovery.workflow import Workflow
from runtime.scheduling import recheckable
from test_init_failure import event
from test_init_wait import InboxStore
from test_workflow import Requests


class InitStopTests(unittest.TestCase):
    def setUp(self):
        self.store = InboxStore()
        self.requests = Requests()
        self.flow = Workflow(self.store, self.requests, True)
        self.runner = Runner(self.store, self.flow, Mock(), 'recovery.action')
        self.signal = event(4, detail={'transient': False})
        self.flow.accept(self.signal)

    def tick(self):
        return self.runner.operation(self.store.get('e1'), 1000, False)

    def confirm_cleanup(self):
        self.store.fencing.item.update(recovery_phase='OLD_RUN_STOPPED', old_run_stop_evidence='verified')
        self.store.save('e1', init_cleanup_state='STOP_CONFIRMED')

    def test_missing_or_wrong_uid_never_fences(self):
        for key, value in [('jobset_uid', 'other'), ('pod_uid', None)]:
            with self.subTest(key=key):
                self.setUp()
                self.store.events['e1']['event'][key] = value
                self.assertEqual(self.tick()['state'], 'HOLD')
                self.assertEqual(self.store.fencing.item['generation'], 1)
                self.assertEqual(self.store.fencing.calls, [])

    def test_config_is_immediate_and_observe_never_writes_authority(self):
        self.store.events['e1']['event']['exit_code'] = 5
        self.assertTrue(self.tick()['init_stop_requested'])
        self.assertNotIn('init_failed_deadline', self.store.get('e1'))
        self.setUp()
        self.flow.execute = False
        self.assertEqual(self.tick()['state'], 'OBSERVED')
        self.assertEqual(self.store.fencing.calls, [])

    def test_crash_after_stop_before_inbox_update_replays_without_increment(self):
        held = self.store.save('e1', state='HOLD', failure_class='INIT_NON_TRANSIENT_FAILURE',
                               reason='init failure is not transient; verify permissions and configuration before retry',
                               init_stop_pending=True)
        self.store.stop_init_execution(self.signal)
        self.assertTrue(recheckable(held, 1000))
        result = enforce(self.flow, held)
        self.assertEqual(result['init_stop_generation'], 2)
        self.assertFalse(result['init_stop_pending'])
        self.assertEqual(len(self.store.fencing.calls), 1)
        self.assertEqual(self.requests.calls, [])

    def test_stop_survives_exhausted_retry_budget_but_resume_does_not_bypass_limit(self):
        self.store.fencing.item['retry_count'] = 3
        self.tick()
        self.assertEqual(self.store.fencing.item['generation'], 2)
        self.assertEqual(self.store.fencing.item['retry_count'], 3)
        self.confirm_cleanup()
        self.store.save('e1', hold_configuration_retry=True)
        with self.assertRaises(RetryLimitReached):
            self.store.claim(self.signal)
        self.assertEqual(self.requests.calls, [])

    def test_repair_recheck_reuses_advanced_generation_and_normal_rr_barriers(self):
        held = self.tick()
        self.confirm_cleanup()
        self.store.save('e1', hold_recheck_request=dict(id='approval', generation=1, reason=held['reason'],
            actor='operator', note='verified S3 access using the training role', expires_at=1100))
        result = self.runner.poll_held(self.store.get('e1'), 1000, False)
        self.assertTrue(result['hold_configuration_retry'])
        result = self.flow.tick(result)
        self.assertEqual(result['state'], 'REQUESTED')
        self.assertEqual(result['generation'], 2)
        self.assertEqual(self.store.fencing.item['generation'], 2)
        self.assertEqual(self.store.fencing.item['retry_count'], 1)
        self.assertEqual(self.store.fencing.item['stop_wait_started_at'],
                         self.store.fencing.item['init_failure_stop']['requested_at'])
        self.assertEqual(self.requests.calls[0][1], 'restartInPlace')
        self.store.claim(self.signal)
        self.assertEqual(self.store.fencing.item['retry_count'], 1)

    def test_cleanup_is_requested_without_new_submission_or_approval(self):
        result = self.tick()
        self.assertEqual(result['state'], 'HOLD')
        self.assertEqual(result['init_cleanup_state'], 'STOP_REQUESTED')
        self.assertEqual(len(self.requests.stop_calls), 1)
        self.assertEqual(self.requests.calls, [])
        self.assertTrue(recheckable(result, 1000))
        self.runner.poll_held(result, 1000, False)
        self.assertEqual(len(self.requests.stop_calls), 1)
        self.assertEqual(self.requests.calls, [])

    def test_approval_before_termination_does_not_release_hold(self):
        held = self.tick()
        self.store.save('e1', hold_recheck_request=dict(id='early', generation=1, reason=held['reason'],
            actor='operator', note='S3 access repaired', expires_at=1100))
        result = self.runner.poll_held(self.store.get('e1'), 1000, False)
        self.assertEqual(result['state'], 'HOLD')
        self.assertFalse(result.get('hold_configuration_retry', False))
        self.assertEqual(self.requests.calls, [])

    def test_no_approved_checkpoint_never_restarts_from_scratch(self):
        self.tick()
        self.confirm_cleanup()
        self.store.fencing.item['recovery_resume_gen'] = None
        self.store.save('e1', hold_configuration_retry=True)
        with self.assertRaisesRegex(RecoveryBlocked, 'approved checkpoint'):
            self.store.claim(self.signal)

    def test_unapproved_claim_is_blocked_after_stop(self):
        self.tick()
        with self.assertRaisesRegex(RecoveryBlocked, 'explicit repair'):
            self.store.claim(self.signal)
        self.assertNotIn('retry_count', self.store.fencing.item)

    def test_cleanup_request_error_retries_without_another_generation_advance(self):
        self.requests.fail = True
        with self.assertRaises(TimeoutError):
            self.flow.tick(self.store.get('e1'))
        self.assertEqual(self.store.fencing.item['generation'], 2)
        self.assertTrue(self.store.get('e1')['init_stop_requested'])
        self.requests.fail = False
        self.runner.poll_held(self.store.get('e1'), 1000, False)
        self.assertEqual(self.store.get('e1')['relocation_request'], 'recovery-stable')
        self.assertEqual(self.store.fencing.item['generation'], 2)
        self.assertEqual(self.requests.calls, [])

    def test_metadata_and_straggler_holds_never_request_cleanup(self):
        from recovery.init_cleanup import reconcile
        for reason in ('registered recovery job metadata missing', 'straggler_capacity_insufficient'):
            record = self.store.save('e1', state='HOLD', reason=reason)
            self.assertEqual(reconcile(self.flow, record), record)
        self.assertEqual(self.requests.stop_calls, [])
        self.assertEqual(self.store.fencing.item['generation'], 1)

    def test_different_active_recovery_or_owner_is_not_overwritten(self):
        for changes in [dict(recovery_id='other', recovery_from_gen=1, recovery_phase='CLAIMED'),
                        dict(owner='eks-b')]:
            with self.subTest(changes=changes):
                self.setUp()
                self.store.fencing.item.update(changes)
                before = copy.deepcopy(self.store.fencing.item)
                with self.assertRaises(RecoveryBlocked):
                    self.store.stop_init_execution(self.signal)
                self.assertEqual(self.store.fencing.item, before)

    def test_failed_new_run_can_be_fenced_without_using_parent_submission_as_stop_proof(self):
        self.signal.update(generation=2, jobset_uid='new-uid')
        self.store.fencing.item.update(generation=2, owner='eks-a', recovery_id='parent',
            recovery_from_gen=1, recovery_phase='NEW_RUN_SUBMITTED', new_jobset_uid='new-uid')
        result = self.store.stop_init_execution(self.signal)
        self.assertEqual(result['generation'], 3)
        self.assertNotIn('new_jobset_uid', self.store.fencing.item)
        self.assertEqual(self.store.fencing.item['recovery_id'], 'e1')
        self.assertEqual(self.requests.calls, [])


if __name__ == '__main__':
    unittest.main()
