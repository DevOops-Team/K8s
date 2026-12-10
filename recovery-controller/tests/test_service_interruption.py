import unittest
from integrations.hold_control import snapshot, WATCH


class ServiceInterruptionTests(unittest.TestCase):
    def record(self, **changes):
        value = dict(event=dict(event_id='vpn',job_id='job1',generation=1,cluster='eks-a',
            source='site',category='network',suggested_action='hold',
            site_evidence=dict(state='down',cause='management_path')), state='HOLD',reason='collector_unhealthy')
        value.update(changes)
        return value

    def test_known_vpn_hold_blocks_even_when_stop_policy_is_disabled(self):
        self.assertEqual(snapshot(self.record())['serviceInterruption'],dict(kind='vpn',blocked=True))

    def test_all_recovery_stages_remain_blocked_until_final_completion(self):
        for state in ('HOLD','CLAIMED','REQUESTED','SUBMITTED','RESUMING','RECOVERED'):
            self.assertTrue(snapshot(self.record(state=state))['serviceInterruption']['blocked'])
        self.assertFalse(snapshot(self.record(state='RECOVERED',finalized=True))['serviceInterruption']['blocked'])
        self.assertIn('finalized',WATCH)

    def test_resolved_history_clears_but_unrelated_hold_never_becomes_vpn(self):
        self.assertFalse(snapshot(self.record(state='IGNORED'))['serviceInterruption']['blocked'])
        record=self.record()
        record['event']=dict(event_id='init',job_id='job1',generation=1,cluster='eks-a',component='ckpt-init')
        self.assertNotIn('serviceInterruption',snapshot(record))
        record=self.record()
        record['event']['site_evidence']['cause']='undetermined'
        self.assertNotIn('serviceInterruption',snapshot(record))


if __name__=='__main__':unittest.main()
