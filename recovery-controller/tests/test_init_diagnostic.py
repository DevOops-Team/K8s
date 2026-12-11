import unittest
from recovery.init_failure import failure_detail, diagnostic_code, decision
from runtime.tracing import business_event

class InitDiagnosticTests(unittest.TestCase):
 def event(self, detail, reason='download_failed'):
  return dict(component='ckpt-init',exit_code=4,job_id='j',cluster='eks-a',generation=1,
              pod_uid='p',jobset_uid='js',init_reason=reason,detail=failure_detail(detail))
 def test_error_detail_is_allowlisted_not_raw(self):
  e=self.event({'transient':False,'error':'S3 ClientError: 403 AccessDenied https://secret/key?token=hidden','elapsed':1.5})
  self.assertEqual(e['detail'],{'transient':False,'error_code':'access_denied'})
  self.assertEqual(diagnostic_code(e),'init_s3_access_denied')
  self.assertEqual(decision(e)['action'],'HOLD')
 def test_error_kind_requires_service_context(self):
  e=self.event({'transient':False,'error':'AccessDenied'},'ddb_unreachable')
  self.assertEqual(diagnostic_code(e),'init_ddb_connection_failed')
 def test_unknown_and_transient_are_not_called_permission_errors(self):
  self.assertEqual(diagnostic_code(self.event({'transient':False})),'init_nontransient_unknown')
  e=self.event({'transient':True,'error':'ReadTimeoutError'})
  self.assertEqual(diagnostic_code(e),'init_s3_connection_failed')
  self.assertEqual(decision(e)['action'],'RETRY_GROUP')
 def test_display_diagnostic_does_not_change_business_identity(self):
  old=self.event({'transient':False})
  new=self.event({'transient':False,'error':'AccessDenied'})
  self.assertEqual(business_event(old),business_event(new))
  self.assertIn('error_code',new['detail'])
 def test_precise_config_and_download_reasons(self):
  for reason,code in [('world_size_mismatch','init_world_size_mismatch'),('config_mismatch','init_config_mismatch'),
                      ('download_stalled','init_download_stalled'),('download_too_slow','init_download_too_slow')]:
   event=self.event({},reason)
   if reason in ('world_size_mismatch','config_mismatch'):event['exit_code']=5
   self.assertEqual(diagnostic_code(event),code)
 def test_existing_classifier_hold_is_canonicalized_in_dynamodb_snapshot(self):
  from unittest.mock import Mock
  from integrations.hold_control import HoldControl
  from test_vpn_recheck import Table
  from test_hold_correlation import init, classifier
  table=Table();source=init();source.update(init_reason='download_failed',detail={'transient':False,'error_code':'access_denied'})
  original=classifier()
  table.items['event#classifier']=dict(pk='event#classifier',kind='event',state='HOLD',reason='HOLD',
      event=original,related_init_failure=source,hold_diagnostic={'recorded_at':100})
  control=HoldControl(Mock(table=table),Mock(),'recovery.action',{})
  control._emit=Mock()
  control.publish_snapshot(table.get_item(Key={'pk':'event#classifier'})['Item'],200)
  row=table.items['event#classifier']
  self.assertEqual(row['hold_reason_code'],'init_non_transient_failure')
  self.assertEqual(row['event'],original)
  self.assertEqual(row['previous_hold_reason'],'HOLD')
  self.assertEqual(row['hold_control_snapshot']['initFailureCode'],'init_s3_access_denied')
  self.assertEqual(row['hold_control_snapshot']['initFailureSourceEventId'],'init')
  self.assertEqual(row['hold_control_snapshot']['reasonCode'],'init_non_transient_failure')
 def test_unrelated_or_transient_init_does_not_override_classifier_reason(self):
  from recovery.hold_correlation import canonical_init_hold
  from test_hold_correlation import init,classifier
  for change in ({'job_id':'other'},{'generation':2},{'detail':{'transient':True}}):
   source=init();source.update(change)
   self.assertEqual(canonical_init_hold(dict(state='HOLD',reason='HOLD',event=classifier(),related_init_failure=source)),{})

 def test_existing_init_cleanup_can_normalize_but_normal_rr_cannot(self):
  from recovery.hold_correlation import canonical_init_hold
  from test_hold_correlation import init,classifier
  record=dict(state='HOLD',reason='HOLD',event=classifier(),related_init_failure=init(),relocation_request='rr')
  self.assertEqual(canonical_init_hold(record),{})
  self.assertEqual(canonical_init_hold(dict(record,init_stop_requested=True))['hold_reason_code'],'init_non_transient_failure')
  self.assertEqual(canonical_init_hold(dict(record,init_stop_requested=True,hold_configuration_retry=True)),{})
