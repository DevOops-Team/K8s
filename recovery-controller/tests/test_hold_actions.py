import unittest
from integrations.hold_control import snapshot


class HoldActionsTests(unittest.TestCase):
    def record(self, reason='ambiguous_job_failure', **fields):
        return dict(event=dict(event_id='failure', job_id='job', cluster='eks-a', generation=1),
                    state='HOLD', reason=reason, hold_diagnostic=dict(recorded_at=1000), **fields)

    def test_every_scoped_hold_has_a_safe_recheck(self):
        for reason in ('ambiguous_job_failure','classifier_hold','site_heartbeat_alive',
                       'another recovery holds job lock','new unsupported reason'):
            with self.subTest(reason=reason):
                self.assertEqual(snapshot(self.record(reason))['availableActions'],['recheck_fault'])

    def test_stage_deadline_rechecks_the_controller_evidence_path(self):
        self.assertEqual(snapshot(self.record('stage deadline exceeded: REQUESTED'))['availableActions'],['recheck_after_repair'])

    def test_missing_original_template_can_request_verified_repair(self):
        for reason in ('submitted jobset.json URI and sha256 are required',
                       'verified original JobSet URI/digest missing'):
            with self.subTest(reason=reason):
                result = snapshot(self.record(reason))
                self.assertEqual(result['reasonCode'], 'original_jobset_missing')
                self.assertEqual(result['availableActions'], ['recheck_after_repair'])
                retired = snapshot(self.record(reason, hold_recheck_retired=True))
                self.assertEqual(retired['availableActions'], ['recheck_fault'])

    def test_incomplete_cleanup_or_retirement_only_allows_read_only_lookup(self):
        for fields in (dict(init_stop_requested=True,init_cleanup_state='PENDING'),
                       dict(hold_recheck_retired=True),dict(relocation_cancelled=False)):
            self.assertEqual(snapshot(self.record('init failure is not transient; verify permissions and configuration before retry',**fields))['availableActions'],['recheck_fault'])

    def test_missing_scope_or_non_hold_never_authorizes_a_command(self):
        for field in ('job_id','cluster','generation'):
            record=self.record();record['event'].pop(field)
            self.assertEqual(snapshot(record)['availableActions'],[])
        record=self.record();record['state']='RECOVERED'
        self.assertEqual(snapshot(record)['availableActions'],[])
