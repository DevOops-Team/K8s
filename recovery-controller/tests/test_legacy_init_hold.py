import copy
import unittest
from unittest.mock import Mock, patch
from recovery.legacy_init_hold import eligible, source, refresh
from runtime.scheduling import recheckable
from test_hold_correlation import init, classifier

REASON='init failure is not transient; verify permissions and configuration before retry'

def held(event, **extra):
 return dict(event=event,state='HOLD',reason='HOLD' if event.get('source')=='pod' else REASON,created_at=1,**extra)

class LegacyInitTests(unittest.TestCase):
 def test_all_old_ranks_and_classifier_are_scheduled_without_restarting(self):
  for event in [init(),classifier()]:
   r=held(event)
   self.assertTrue(eligible(r));self.assertTrue(recheckable(r,100))
  self.assertFalse(eligible(held(classifier(),hold_recheck_retired=True)))
 def test_multiple_ranks_same_jobset_have_deterministic_source(self):
  r=held(classifier());r['event']['node']=None
  a=held(init());b=held(dict(init(),event_id='rank2',pod_uid='pod2',node='node2'))
  self.assertEqual(source(r,[b,a])['event_id'],'init')
  b['event']['jobset_uid']='other'
  self.assertIsNone(source(r,[a,b]))
 def test_different_execution_or_node_and_missing_uid_are_not_borrowed(self):
  r=held(classifier())
  for change in [{'generation':2},{'job_id':'other'},{'cluster':'eks-a'},{'node':'other'},{'pod_uid':None},{'jobset_uid':None}]:
   self.assertIsNone(source(r,[held(dict(init(),**change))]))
 def flow(self, records, fence=None, placement=None):
  store=Mock();store.fencing_record.return_value=fence or {'generation':1,'owner':'eks-b'}
  store.placement.return_value=placement or {'placement_generation':1,'jobset_uid':'js','cluster':'eks-b'}
  store.records.return_value=records
  store.save.side_effect=lambda rid,**v: dict(self.r,**{k:x for k,x in v.items() if k!='expected_state'})
  flow=Mock();flow.store=store;return flow
 def test_verified_classifier_links_init_and_requires_existing_stop_barrier(self):
  self.r=held(classifier());flow=self.flow([held(init())])
  result,progress=refresh(flow,self.r,100)
  self.assertIsNone(progress);self.assertTrue(result['init_stop_pending'])
  self.assertEqual(result['hold_reason_code'],'init_non_transient_failure')
  self.assertEqual(result['event'],self.r['event'])
  flow.store.stop_init_execution.assert_not_called()
  flow.executor.submit.assert_not_called()
 def test_unverified_identity_and_no_evidence_never_stop(self):
  self.r=held(classifier())
  for rows,placement in [([],None),([held(init())],{'placement_generation':1,'cluster':'eks-b','jobset_uid':'wrong'})]:
   flow=self.flow(rows,placement=placement);result,_=refresh(flow,self.r,100)
   self.assertNotIn('init_stop_pending',result)
   flow.store.stop_init_execution.assert_not_called()
 def test_cancelled_execution_is_retired_without_stop_or_retry(self):
  self.r=held(init());flow=self.flow([],placement={'user_stop_generation':1,'user_stop_jobset_uid':'js'})
  result,_=refresh(flow,self.r,100)
  self.assertTrue(result['hold_recheck_retired']);flow.store.stop_init_execution.assert_not_called()
 def test_scan_failure_has_no_partial_link(self):
  self.r=held(classifier());flow=self.flow([])
  def fail():
   yield held(init())
   raise TimeoutError()
  flow.store.records.return_value=fail()
  with self.assertRaises(TimeoutError):refresh(flow,self.r,100)
  flow.store.save.assert_not_called()
 def test_existing_stop_owner_links_other_rank_without_second_stop(self):
  self.r=held(init());flow=self.flow([],fence={'generation':2,'recovery_id':'root','init_failure_stop':{'event_id':'root','from_generation':1,'jobset_uid':'js','cluster':'eks-b'}})
  flow.store.get.return_value=held(dict(init(),event_id='root'),init_stop_requested=True)
  result,progress=refresh(flow,self.r,100)
  self.assertEqual(progress['disposition']['related_event_id'],'root')
  flow.store.stop_init_execution.assert_not_called()

class LegacyInitIntegrationTests(unittest.TestCase):
 def setUp(self):
  from test_init_wait import InboxStore
  from test_init_failure import event
  from test_workflow import Requests
  from recovery.workflow import Workflow
  from recovery.retry_policy import Runner
  self.store=InboxStore();self.requests=Requests()
  self.flow=Workflow(self.store,self.requests,True)
  self.runner=Runner(self.store,self.flow,Mock(),'recovery.action')
  self.event=event(4,detail={'transient':False})
  self.flow.accept(self.event)
  self.store.save('e1',state='HOLD',reason=REASON,failure_class='INIT_NON_TRANSIENT_FAILURE',published=True)
 def test_old_hold_stops_once_without_retrying_even_with_exhausted_budget(self):
  self.store.fencing.item['retry_count']=3
  result=self.runner.poll_held(self.store.get('e1'),1000,False)
  self.assertTrue(result['init_stop_requested'])
  self.assertEqual(self.store.fencing.item['generation'],2)
  self.assertEqual(self.store.fencing.item['retry_count'],3)
  self.assertEqual(self.requests.calls,[])
  self.assertEqual(len(self.requests.stop_calls),1)
  self.runner.poll_held(self.store.get('e1'),1030,False)
  self.assertEqual(len(self.store.fencing.calls),1)
  self.assertEqual(len(self.requests.stop_calls),1)
 def test_missing_uid_is_not_guessed_or_stopped(self):
  self.store.events['e1']['event']['pod_uid']=None
  result=self.runner.poll_held(self.store.get('e1'),1000,False)
  self.assertEqual(result['state'],'HOLD')
  self.assertEqual(self.store.fencing.item['generation'],1)
  self.assertEqual(self.requests.calls,[])
  self.assertEqual(self.requests.stop_calls,[])
 def test_classified_hold_without_init_remains_scheduled_without_execution(self):
  signal=dict(event_id='fault',classification_type='fault.detected',source='pod',category='infra',suggested_action='hold',job_id='j1',generation=1,cluster='eks-a')
  self.flow.accept(signal)
  self.store.events.pop('e1')
  self.store.save('fault',state='HOLD',reason='HOLD',published=True)
  result=self.runner.poll_held(self.store.get('fault'),1000,False)
  self.assertEqual(result['hold_recheck_last_at'],1000)
  self.assertEqual(self.store.fencing.item['generation'],1)
  self.assertEqual(self.requests.calls,[])
