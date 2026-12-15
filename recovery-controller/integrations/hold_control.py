"""HOLD UI: Kafka commands and replayable state snapshots. No Backend DB authority."""
import hashlib
import hmac
import os
import json
import re
import time
from datetime import datetime, timezone
from recovery.hold_reason import hold_reason_code

REQUEST_TOPIC = 'recovery.evidence.request'
RESULT_TOPIC = 'recovery.evidence.result'
REPAIR = 'recheck_after_repair'
from integrations.vpn_recheck import ACTION as VPN_RECHECK
ACTIONS = {
 'old_placement_mismatch':'recheck_fault', 'unclassified_job_failure':'recheck_fault',
 'init_non_transient_failure':REPAIR, 'config_mismatch':REPAIR, 'registration_missing':REPAIR,
 'api_attempts_exhausted':REPAIR, 'operation_error':REPAIR,
 'original_jobset_missing':REPAIR,
 'straggler_capacity_insufficient':REPAIR, 'straggler_capacity_unknown':REPAIR, 'stage_timeout':REPAIR,
}
CAPACITY = {'straggler_capacity_insufficient','straggler_capacity_unknown'}
IDENTITY = re.compile(r'^[A-Za-z0-9][A-Za-z0-9:_.-]{0,191}$')
UUID = re.compile(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
WATCH = ('operation_error','state','reason','related_event_id','event','hold_diagnostic','stopped_stage','waiting_phase','stage','budget_stage',
 'hold_recheck_request','hold_recheck_consumed','hold_recheck_retired','hold_recheck_retired_reason','relocation_request','relocation_cancelled',
 'related_init_failure','init_stop_pending','init_stop_requested','init_stop_generation','init_cleanup_state',
 'vpn_stop_pending','vpn_stop_requested','vpn_recovery_event_id','vpn_resume_approved','finalized','vpn_recheck_request')

def iso(now):
 return datetime.fromtimestamp(float(now),timezone.utc).isoformat().replace('+00:00','Z')

def config(value=None):
 value={} if value is None else value
 if not isinstance(value,dict) or set(value)-{'enabled','request_topic','result_topic','snapshot_seconds','resync_seconds'}:
  raise ValueError('invalid hold_control configuration')
 out=dict(dict(enabled=True,request_topic=REQUEST_TOPIC,result_topic=RESULT_TOPIC,snapshot_seconds=30,resync_seconds=900),**value)
 if type(out['enabled']) is not bool or type(out['snapshot_seconds']) is not int or not 5<=out['snapshot_seconds']<=60:
  raise ValueError('invalid hold_control timing or enabled flag')
 if type(out['resync_seconds']) is not int or not 300<=out['resync_seconds']<=86400:
  raise ValueError('hold_control.resync_seconds must be 300..86400')
 if any(not isinstance(out[k],str) or not out[k].strip() for k in ('request_topic','result_topic')) or out['request_topic']==out['result_topic']:
  raise ValueError('HOLD request/result topics must be distinct')
 # Accept legacy configuration without allowing it to disable this runtime.
 out['enabled']=True
 return out

def snapshot(record):
 event=record['event'];diagnostic=record.get('hold_diagnostic') or {}
 reason=hold_reason_code(record.get('reason',''))
 allowed=[]
 if (record.get('state')=='HOLD' and event.get('job_id') and event.get('cluster')
     and type(event.get('generation')) is int and event['generation']>0 and diagnostic.get('recorded_at')):
  action=ACTIONS.get(reason,'recheck_fault')
  from recovery.hold_correlation import linked_init
  if linked_init(record):action=REPAIR
  if (record.get('relocation_cancelled') is not None or record.get('hold_recheck_retired')
      or (reason in CAPACITY and record.get('relocation_request'))
      or (record.get('init_stop_requested') and record.get('init_cleanup_state')!='STOP_CONFIRMED')):
   action='recheck_fault'  # Read-only evidence lookup cannot bypass a stop/cancel barrier.
  allowed=[action]
  from integrations.vpn_recheck import target
  if target(record):allowed=[] if (record.get('vpn_recheck_request') or {}).get('pending') else [VPN_RECHECK]
 result = dict(sourceEventId=event['event_id'],jobId=event.get('job_id') or '',cluster=event.get('cluster') or '',
  generation=int(event.get('generation') or 0),state=record['state'],stage=record.get('stopped_stage') or record.get('stage') or record.get('waiting_phase') or record.get('budget_stage') or record['state'],
  reasonCode=reason,holdRecordedAt=int(diagnostic.get('recorded_at') or 0),
  blockingEvidence=diagnostic.get('blocking_evidence') or '',lastCheck=str(diagnostic.get('last_check') or ''),
  relocationRequest=record.get('relocation_request') or '',availableActions=allowed)
 from recovery.operation_error import public
 error=public(record.get('operation_error'))
 if error:result['operationError']=error
 from recovery.init_failure import record_diagnostic_code
 init_code=record_diagnostic_code(record)
 if init_code:
  result['initFailureCode']=init_code
  from recovery.hold_correlation import linked_init
  result['initFailureSourceEventId']=(linked_init(record) or record['event'])['event_id']
 if record['state']=='RECOVERED':result['finalized']=record.get('finalized') is True
 if record.get('related_event_id'):result['relatedEventId']=record['related_event_id']
 evidence=event.get('site_evidence') or {}
 if (event.get('source')=='site' and event.get('category')=='network'
     and event.get('suggested_action')=='hold' and isinstance(evidence,dict)
     and evidence.get('state')=='down' and evidence.get('cause')=='management_path'):
  ended=(record.get('hold_recheck_retired') is True and record.get('hold_recheck_retired_reason') in (
   'job.completed','job.cancelled','user_stop_confirmed'))
  result['serviceInterruption']=dict(kind='vpn',blocked=(not ended and (record['state'] in (
   'RECEIVED','HOLD','CLAIMED','FENCED','REQUESTED','SUBMITTED','RESUMING')
   or (record['state']=='RECOVERED' and record.get('finalized') is not True))))
 if record.get('vpn_recheck_request'):
  pending=record['vpn_recheck_request']
  result['vpnRecheck']=dict(requestId=pending['id'],pending=bool(pending.get('pending')),
   expiresAt=int(pending['expires_at']),resultCode=pending.get('result_code'))
 return result

def condition(record, fields):
 names={};values={};clauses=['attribute_exists(pk)']
 for i,key in enumerate(fields):
  name='#c'+str(i);names[name]=key
  if key in record:
   marker=':c'+str(i);values[marker]=record[key];clauses.append(name+'='+marker)
  else:clauses.append('attribute_not_exists('+name+')')
 return ' AND '.join(clauses),names,values

class HoldControl:
 def __init__(self,store,producer,result_topic,settings,execute=True,signing_key=None):
  self.store,self.producer,self.topic,self.settings,self.execute=store,producer,result_topic,config(settings),execute
  self.signing_key=signing_key or os.environ.get('HOLD_COMMAND_SIGNING_KEY','')
  self.sent={}
 def _emit(self,topic,key,event):
  errors=[]
  self.producer.produce(topic,key=key,value=json.dumps(event),on_delivery=lambda err,msg:errors.append(err))
  if self.producer.flush(2) or not errors or errors[0]:raise RuntimeError('HOLD Kafka delivery unconfirmed')
 def publish_snapshot(self,record,now):
  rid=record['event']['event_id']
  from recovery.hold_correlation import canonical_init_hold
  changes=canonical_init_hold(record)
  if changes:
   expected,names,values=condition(record,WATCH+('hold_configuration_retry',))
   updates=[]
   for i,(field,value) in enumerate(changes.items()):
    name,marker='#primary'+str(i),':primary'+str(i)
    names[name]=field;values[marker]=value;updates.append(name+'='+marker)
   self.store.table.update_item(Key={'pk':'event#'+rid},UpdateExpression='SET '+','.join(updates),
    ConditionExpression=expected,ExpressionAttributeNames=names,ExpressionAttributeValues=values)
   record=dict(record,**changes)
  state=snapshot(record)
  if record.get('hold_control_snapshot')!=state:
   expected,names,values=condition(record,WATCH+('hold_control_version',))
   version=int(record.get('hold_control_version',0))+1
   values.update({':snapshot':state,':version':version})
   self.store.table.update_item(Key={'pk':'event#'+rid},
    UpdateExpression='SET hold_control_snapshot=:snapshot,hold_control_version=:version',
    ConditionExpression=expected,ExpressionAttributeNames=names,ExpressionAttributeValues=values)
  else:version=int(record.get('hold_control_version',0))
  if version<1:return
  last=self.sent.get(rid)
  # Active states retain freshness heartbeats. Immutable final states only need
  # a slower anti-entropy replay; a changed version always bypasses the timer.
  terminal=(record['state'] in ('IGNORED','STALE','REJECTED','OBSERVED')
            or (record['state']=='RECOVERED' and record.get('finalized') is True))
  interval=self.settings['resync_seconds'] if terminal else self.settings['snapshot_seconds']
  if last and last[0]==version and 0<=now-last[1]<interval:return
  payload=dict(state,stateVersion=version,observedAt=iso(now))
  envelope=dict(event_id=rid+':control:'+str(version)+':'+str(int(now)//self.settings['snapshot_seconds']),
   schema_version=1,type='recovery.state',source='recovery-controller',occurred_at=iso(now),
   job_id=state['jobId'] or None,generation=state['generation'] or None,cluster=state['cluster'] or None,
   payload=payload)
  self._emit(self.topic,state['jobId'] or rid,envelope)
  # Advance delivery memory only after confirmed Kafka delivery. Failure leaves
  # this version eligible on the next scan, including after a leader restart.
  self.sent[rid]=(version,now)
 def snapshot_loop(self,stop):
  # Separate from urgent recovery operations: a slow Kafka projection never delays STOP/ACK.
  while not stop.is_set():
   try:
    args={'ConsistentRead':True}
    while not stop.is_set():
     page=self.store.table.scan(**args)
     for raw in page.get('Items',[]):
      if stop.is_set():return
      try:
       if raw.get('kind')=='hold-command':
        if raw.get('state') in ('pending','accepted') or not raw.get('published'):
         self.deliver(self.process(raw,int(time.time())))
       elif raw.get('kind')=='event':
        from integrations.dynamodb import inbox_record
        self.publish_snapshot(inbox_record(raw),int(time.time()))
      except Exception as exc:print(json.dumps(dict(component='hold-control',error_type=type(exc).__name__)),flush=True)
     if not page.get('LastEvaluatedKey'):break
     args['ExclusiveStartKey']=page['LastEvaluatedKey']
   except Exception as exc:print(json.dumps(dict(component='hold-state-scan',error_type=type(exc).__name__)),flush=True)
   stop.wait(5)
 def receive(self,envelope,key):
  if envelope.get('type')!='recovery.evidence_recheck_requested':return
  p=envelope.get('payload',{})
  if not isinstance(p,dict):raise ValueError('invalid HOLD payload')
  if p.get('action') not in (REPAIR,VPN_RECHECK):return  # Classifier retains the read-only evidence request contract.
  if len(self.signing_key)<32:raise ValueError('HOLD command signing key required')
  if (envelope.get('schema_version')!=1 or envelope.get('source')!='backend'
      or not isinstance(p,dict) or not UUID.fullmatch(str(p.get('request_id','')))
      or not IDENTITY.fullmatch(str(p.get('source_event_id','')))
      or envelope.get('event_id')!='hold-recheck-'+str(p.get('source_event_id'))+'-'+str(p.get('request_id'))
      or not envelope.get('job_id') or key!=envelope['job_id'] or not envelope.get('cluster')
      or type(envelope.get('generation')) is not int or envelope['generation']<1
      or any(type(p.get(k)) is not int or p[k]<1 for k in ('state_version','hold_recorded_at','requested_at','expires_at'))
      or not 0<p['expires_at']-p['requested_at']<=900
      or not isinstance(p.get('actor'),str) or not p['actor'].strip() or len(p['actor'])>160
      or not isinstance(p.get('note'),str) or not p['note'].strip() or len(p['note'])>1000):
   raise ValueError('invalid operator HOLD request')
  fields=[envelope['event_id'],envelope.get('occurred_at',''),p['source_event_id'],p['request_id'],p['action'],
   envelope['job_id'],str(envelope['generation']),envelope['cluster'],str(p['state_version']),str(p['hold_recorded_at']),
   p.get('reason_code',''),p['actor'],p['note'],str(p['requested_at']),str(p['expires_at'])]
  canonical=json.dumps(fields,ensure_ascii=False,separators=(',',':')).replace(chr(0x2028),'\\u2028').replace(chr(0x2029),'\\u2029').encode()
  signature=hmac.new(self.signing_key.encode(),canonical,hashlib.sha256).hexdigest()
  if not isinstance(p.get('signature'),str) or not hmac.compare_digest(signature,p['signature']):
   raise ValueError('invalid HOLD command signature')
  stable={k:v for k,v in p.items() if k not in ('requested_at','expires_at','signature')}
  digest=hashlib.sha256(json.dumps([envelope['job_id'],envelope['generation'],envelope['cluster'],stable],sort_keys=True).encode()).hexdigest()
  receipt=dict(pk='hold-command#'+p['request_id'],kind='hold-command',command=envelope,digest=digest,
               state='pending',published=False,created_at=int(time.time()))
  try:self.store.table.put_item(Item=receipt,ConditionExpression='attribute_not_exists(pk)')
  except Exception as exc:
   if getattr(exc,'response',{}).get('Error',{}).get('Code')!='ConditionalCheckFailedException':raise
   old=self.store.table.get_item(Key={'pk':receipt['pk']},ConsistentRead=True)['Item']
   if old.get('digest')!=digest:raise ValueError('HOLD request UUID reused with a different scope')
 def receive_result(self,envelope,key):
  from integrations.vpn_recheck import receive_result
  return receive_result(self,envelope,key,int(time.time()))
 def _decision(self,item,state,code,now):
  self.store.table.update_item(Key={'pk':item['pk']},UpdateExpression='SET #s=:next,result_code=:code,result_at=:now,published=:false',
   ConditionExpression='#s=:previous',ExpressionAttributeNames={'#s':'state'},
   ExpressionAttributeValues={':next':state,':code':code,':now':now,':false':False,':previous':item['state']})
  return dict(item,state=state,result_code=code,result_at=now,published=False)
 def process(self,item,now):
  command=item['command'];p=command['payload']
  current=self.store.table.get_item(Key={'pk':'event#'+p['source_event_id']},ConsistentRead=True).get('Item')
  if p['action']==VPN_RECHECK:
   from integrations.vpn_recheck import process
   return process(self,item,current,now)
  if item['state']=='accepted':
   if current and current.get('hold_recheck_consumed')==p['request_id']:return self._decision(item,'consumed','recheck_consumed',now)
   if (not current or (current.get('hold_recheck_request') or {}).get('id')!=p['request_id']
       or current.get('state')!='HOLD'
       or (current.get('hold_recheck_request') or {}).get('reason')!=current.get('reason')):
    return self._decision(item,'rejected','hold_changed',now)
   if now>=p['expires_at']:return self._decision(item,'expired','request_expired',now)
   return item
  if item['state']!='pending':return item
  if not self.execute:return self._decision(item,'rejected','execute_mode_required',now)
  if now>=p['expires_at'] or p['requested_at']>now+30:return self._decision(item,'expired','request_expired',now)
  if not current:return self._decision(item,'rejected','source_not_found',now)
  from integrations.dynamodb import inbox_record
  current=inbox_record(current)
  prior=current.get('hold_recheck_request') or {}
  if prior.get('id')==p['request_id']:return self._decision(item,'accepted','recheck_recorded',now)
  status=snapshot(current)
  if (status['state']!='HOLD' or status['jobId']!=command['job_id'] or status['generation']!=command['generation']
      or status['cluster']!=command['cluster'] or status['reasonCode']!=p.get('reason_code')
      or status['holdRecordedAt']!=p['hold_recorded_at'] or REPAIR not in status['availableActions']
      or current.get('hold_control_version')!=p['state_version']
      or current.get('hold_control_snapshot')!=status):
   return self._decision(item,'rejected','hold_changed',now)
  if (prior.get('id')!=current.get('hold_recheck_consumed') and prior.get('expires_at',0)>now
      and prior.get('reason')==current.get('reason') and prior.get('generation')==command['generation']):
   return self._decision(item,'rejected','request_already_pending',now)
  expected,names,values=condition(current,WATCH+('hold_control_version','hold_control_snapshot'))
  request=dict(id=p['request_id'],actor=p['actor'],note=p['note'],reason=current['reason'],
   generation=command['generation'],requested_at=p['requested_at'],expires_at=p['expires_at'])
  values.update({':request':request,':zero':0})
  self.store.table.update_item(Key={'pk':'event#'+p['source_event_id']},
   UpdateExpression='SET hold_recheck_request=:request,hold_poll_next_at=:zero',
   ConditionExpression=expected,ExpressionAttributeNames=names,ExpressionAttributeValues=values)
  return self._decision(item,'accepted','recheck_recorded',now)
 def deliver(self,item):
  if item.get('published') or item['state']=='pending':return
  e=item['command'];p=e['payload']
  result=dict(event_id='hold-recheck-controller/'+p['request_id']+'/'+item['state'],
   schema_version=1,type='recovery.hold_recheck_result',source='recovery-controller',occurred_at=iso(item['result_at']),
   job_id=e['job_id'],generation=int(e['generation']),cluster=e['cluster'],
   payload=dict(request_id=p['request_id'],source_event_id=p['source_event_id'],action=p['action'],
    request_state=item['state'],result_code=item['result_code'],state_version=int(p['state_version']),
    hold_recorded_at=int(p['hold_recorded_at']),reason_code=p['reason_code']))
  if (item.get('vpn_result') or {}).get('new_event_id'):
   result['payload']['new_event_id']=item['vpn_result']['new_event_id']
  self._emit(self.settings['result_topic'],e['job_id'],result)
  self.store.table.update_item(Key={'pk':item['pk']},UpdateExpression='SET published=:true',
   ConditionExpression='#s=:state',ExpressionAttributeNames={'#s':'state'},
   ExpressionAttributeValues={':true':True,':state':item['state']})
