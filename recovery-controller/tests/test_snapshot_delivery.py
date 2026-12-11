import copy
import json
import unittest
from unittest.mock import Mock
from integrations.hold_control import HoldControl, config
from test_vpn_recheck import Table

class SnapshotDeliveryTests(unittest.TestCase):
    def setUp(self):
        self.table=Table()
        self.table.items['event#e']=dict(pk='event#e',kind='event',
            event=dict(event_id='e',job_id='j',cluster='eks-a',generation=1),state='HOLD')
        self.messages=[]
        self.producer=Mock()
        def emit(topic,key,value,on_delivery):
            self.messages.append(json.loads(value)); on_delivery(None,None)
        self.producer.produce.side_effect=emit
        self.producer.flush.return_value=0
        self.control=HoldControl(Mock(table=self.table),self.producer,'recovery.action',{})
    def publish(self,now):
        self.control.publish_snapshot(copy.deepcopy(self.table.items['event#e']),now)
    def test_hold_heartbeat_preserves_version_and_freshness(self):
        self.publish(1000); self.publish(1029)
        self.assertEqual(len(self.messages),1)
        self.publish(1030)
        self.assertEqual(len(self.messages),2)
        self.assertEqual([m['payload']['stateVersion'] for m in self.messages],[1,1])
        self.assertNotEqual(self.messages[0]['payload']['observedAt'],self.messages[1]['payload']['observedAt'])
    def test_terminal_is_quiet_until_long_resync(self):
        self.table.items['event#e']['state']='STALE'
        self.publish(1000)
        for now in (1005,1030,1060,1899):self.publish(now)
        self.assertEqual(len(self.messages),1)
        self.publish(1900)
        self.assertEqual(len(self.messages),2)
        self.assertEqual(self.messages[-1]['payload']['stateVersion'],1)
    def test_terminal_change_bypasses_resync_interval(self):
        self.table.items['event#e']['state']='STALE';self.publish(1000)
        self.table.items['event#e']['reason']='execution_generation_superseded'
        self.publish(1005)
        self.assertEqual(len(self.messages),2)
        self.assertEqual(self.messages[-1]['payload']['stateVersion'],2)
    def test_failed_delivery_retries_without_waiting_for_heartbeat(self):
        self.producer.flush.return_value=1
        with self.assertRaises(RuntimeError):self.publish(1000)
        self.assertEqual(self.control.sent,{})
        self.producer.flush.return_value=0;self.publish(1005)
        self.assertEqual(len(self.messages),2)
        self.assertEqual([m['payload']['stateVersion'] for m in self.messages],[1,1])
    def test_restart_replays_unchanged_terminal_state(self):
        self.table.items['event#e']['state']='IGNORED';self.publish(1000)
        self.control=HoldControl(Mock(table=self.table),self.producer,'recovery.action',{})
        self.publish(1005)
        self.assertEqual(len(self.messages),2)
        self.assertEqual(self.messages[-1]['payload']['stateVersion'],1)
    def test_recovered_stays_active_until_finalized(self):
        self.table.items['event#e']['state']='RECOVERED';self.publish(1000);self.publish(1030)
        self.assertEqual(len(self.messages),2)
        self.table.items['event#e']['finalized']=True;self.publish(1035);self.publish(1065)
        self.assertEqual(len(self.messages),3)
    def test_resync_timing_validation(self):
        for value in (True,0,299,86401):
            with self.assertRaises(ValueError):config({'resync_seconds':value})
        self.assertTrue(config({'enabled':False})['enabled'])
