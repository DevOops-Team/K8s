"""Explicit stop intent, distinct from authority loss and observe-mode changes."""
import copy
from datetime import datetime
from recovery.evidence import whole

REASONS = {'user_stop', 'operator_cancel'}
LIFECYCLE = {'job.cancelled', 'job.stopped'}


def lifecycle_stop(envelope):
    payload = envelope.get('payload')
    payload = payload if isinstance(payload, dict) else {}
    event = {key: envelope.get(key) for key in ('event_id', 'job_id', 'generation', 'cluster')}
    conflict = False
    for key in ('job_id', 'generation', 'cluster'):
        if key in payload:
            if event.get(key) is not None and event[key] != payload[key]:
                conflict = True
            event[key] = payload[key]
    if envelope.get('type') == 'job.cancelled' and isinstance(event['cluster'], str) and not event['cluster'].strip():
        event['cluster'] = None
    event.update(component='job-stop', lifecycle_type=envelope.get('type'), category='app', suggested_action='hold',
                 lifecycle_source=envelope.get('source'), stop_reason=payload.get('reason'),
                 jobset_uid=payload.get('jobset_uid'), recovery_id=payload.get('recovery_id'),
                 requested_at=payload.get('requested_at'), stop_schema_valid=(
                    type(envelope.get('schema_version')) is int and envelope['schema_version'] == 1 and not conflict))
    return event


def validate_stop_input(event):
    if not isinstance(event.get('event_id'), str) or not event['event_id'].strip():
        raise ValueError('stop event_id must be a nonempty string')
    cluster = event.get('cluster')
    if isinstance(cluster, str) and cluster.strip():
        return
    if (cluster is not None or event.get('lifecycle_type') != 'job.cancelled'
            or not event.get('stop_schema_valid')
            or event.get('lifecycle_source') not in ('job-watcher', 'backend')
            or event.get('stop_reason') not in ('user', 'user_stop')
            or (event.get('recovery_id') is not None and
                (not isinstance(event['recovery_id'], str) or not event['recovery_id'].strip()))
            or not isinstance(event.get('job_id'), str) or not event['job_id'].strip()
            or type(event.get('generation')) is not int or event['generation'] < 1):
        raise ValueError('cluster is required except for a pre-placement user cancellation')


def valid_user_stop(event):
    if (not event.get('stop_schema_valid') or event.get('lifecycle_source') not in ('job-watcher', 'backend')
            or event.get('stop_reason') not in ('user', 'user_stop') or not event.get('job_id')
            or not whole(event.get('generation')) or event['generation'] < 1
            or not isinstance(event.get('jobset_uid'), str) or not event['jobset_uid']):
        return False
    try:
        stamp = datetime.fromisoformat(event['requested_at'].replace('Z', '+00:00'))
        return stamp.tzinfo is not None and stamp.utcoffset() is not None
    except (KeyError, AttributeError, TypeError, ValueError):
        return False


def receive(runner, record, now):
    store, event = runner.store, record['event']
    rid = event['event_id']
    if record['state'] not in ('RECEIVED', 'HOLD') or now < int(record.get('stop_input_next_at', 0)):
        return record
    if not valid_user_stop(event):
        return store.save(rid,state='IGNORED',action='NONE',reason='stop_intent_or_identity_unverified')
    try:
        fence = store.fencing_record(event['job_id'])
        placement = store.placement(event['job_id'])
        active = fence.get('recovery_id')
        if event['cluster'] is None:
            # A watcher can cancel the exact new manager JobSet before dispatch
            # assigns it a worker. Bind that intent to persisted recovery/UID
            # evidence; never infer a worker or accept a bare clusterless stop.
            target = store.get(active) if active and event.get('recovery_id') == active else {}
            old = target.get('event', {}).get('generation')
            unplaced_recovery = (
                whole(old) and target['event'].get('job_id') == event['job_id']
                and event['generation'] == old + 1
                and fence.get('generation') == old + 1
                and fence.get('recovery_from_gen') == old
                and fence.get('recovery_to_gen') == old + 1
                and fence.get('new_jobset_uid') == event['jobset_uid']
                and fence.get('recovery_phase') == 'NEW_RUN_SUBMITTED'
                and not fence.get('owner')
                and target.get('relocation_request')
                and (not whole(placement.get('placement_generation'))
                     or placement['placement_generation'] < event['generation']))
            if unplaced_recovery:
                pass  # The common new-run identity checks below still apply.
            elif (active or event.get('recovery_id')
                    or (fence.get('generation') == event['generation'] and fence.get('owner'))
                    or (whole(placement.get('placement_generation'))
                        and placement['placement_generation'] >= event['generation'])):
                return store.save(rid, state='STALE', action='NONE', reason='stop_requires_worker_cluster')
            else:
                return store.save(rid, state='IGNORED', action='NONE', reason='user_cancelled_before_placement')
        if active:
            target = store.get(active)
            old = target['event']['generation']
            if (target['event'].get('job_id') != event['job_id']
                    or fence.get('generation') not in (old, old+1)
                    or (event.get('recovery_id') and event['recovery_id'] != active)
                    or (record.get('stop_target_recovery_id') and record['stop_target_recovery_id'] != active)):
                return store.save(rid,state='STALE',action='NONE',reason='stop_recovery_identity_changed')
            old_match = (event['generation'] == old and placement.get('placement_generation') == old
                         and placement.get('jobset_uid') == event['jobset_uid']
                         and (not event.get('cluster') or placement.get('cluster') == event['cluster']))
            new_match = (event['generation'] == old+1 and fence.get('generation') == old+1
                         and fence.get('new_jobset_uid') == event['jobset_uid']
                         and event.get('recovery_id') == active
                         and (not event.get('cluster') or not fence.get('owner') or fence['owner'] == event['cluster']))
            if not (old_match or new_match):
                return store.save(rid,state='STALE',action='NONE',reason='stop_execution_identity_mismatch')
            if old_match:
                store.remember_user_stop(event)
            if not target.get('relocation_request'):
                return store.save(rid,stop_target_recovery_id=active,stop_input_next_at=now+5,
                                  reason='waiting for current recovery RR registration')
            request = dict(id=rid,reason='user_stop',actor=event['lifecycle_source'],note='explicit user stop lifecycle',
                           job_id=event['job_id'],recovery_id=active,from_generation=old,to_generation=old+1,
                           rr_name=target['relocation_request'],requested_at=event['requested_at'],
                           source_jobset_uid=event['jobset_uid'])
            store.queue_explicit_cancel(target,request)
            return store.save(rid,state='IGNORED',action='NONE',reason='user_stop_linked_to_recovery',related_event_id=active)
        if (fence.get('generation') == event['generation']
                and placement.get('placement_generation') == event['generation']
                and placement.get('jobset_uid') == event['jobset_uid']
                and (not event.get('cluster') or placement.get('cluster') == event['cluster'])):
            store.remember_user_stop(event)
            return store.save(rid,state='IGNORED',action='NONE',reason='user_stop_recorded_without_active_rr')
        return store.save(rid,state='STALE',action='NONE',reason='stop_execution_identity_mismatch')
    except Exception as exc:
        failures = int(record.get('stop_input_errors', 0)) + 1
        return store.save(rid,stop_input_errors=failures,stop_input_error=type(exc).__name__,
                          stop_input_next_at=now+min(300,5*2**min(failures-1,6)))


def apply_fencing_stop(runner, record, now):
    """Use the Backend's accepted stop before waiting for a watcher event."""
    event = record['event']
    old = event.get('generation')
    if not event.get('job_id') or not whole(old) or record['state'] in ('IGNORED', 'STALE', 'OBSERVED', 'REJECTED'):
        return None
    if record.get('explicit_cancel_request'):
        return None  # The existing CAS path owns retries and audit.
    if event.get('source') == 'site' and event.get('suggested_action') == 'none':
        return None  # A VPN normalization signal links to the original recovery record.
    fence = runner.store.fencing_record(event['job_id'])
    stopped = fence.get('user_stop_requested_generation')
    if not whole(stopped) or stopped != fence.get('generation'):
        return None
    owns = fence.get('recovery_id') == event['event_id']
    if stopped != old and not (owns and stopped == old + 1 and fence.get('recovery_from_gen') == old
                               and fence.get('recovery_to_gen') == stopped):
        return None
    if not owns and record.get('relocation_request'):
        return None  # Obsolete RR cannot stop a different recovery.
    if owns and stopped == old + 1 and not record.get('relocation_request'):
        lookup = getattr(runner.workflow.executor, 'existing_request', None)
        name = lookup(event) if lookup else None
        if name:
            record = runner.store.save(event['event_id'], relocation_request=name, generation=stopped)
    if record.get('relocation_request') and stopped == old + 1:
        request = dict(id=f"backend-stop:{event['job_id']}:{stopped}", reason='user_stop',
                       actor='backend', note='durable user stop intent', job_id=event['job_id'],
                       recovery_id=event['event_id'], from_generation=old, to_generation=stopped,
                       rr_name=record['relocation_request'], requested_at=int(fence['user_stop_requested_at']))
        updated = runner.store.queue_explicit_cancel(record, request)
        return apply(runner, updated, now)
    if owns and fence.get('recovery_phase') == 'CLAIMED':
        runner.store.release_stopped_claim(event)
    # There is no submission ACK without a recorded RR. Leave fencing monotonic.
    return runner.store.save(event['event_id'], state='IGNORED', action='NONE', reason='user_stop')


def apply(runner, record, now):
    """Honor an explicit persisted request even in observe; never infer one from mode."""
    request = record.get('explicit_cancel_request')
    if request is None:
        return None
    if not isinstance(request, dict):
        return runner.store.save(record['event']['event_id'],state='HOLD',action='HOLD',reason='invalid explicit cancel request')
    event = record['event']
    if (request.get('reason') not in REASONS or not request.get('id') or not request.get('actor')
            or request.get('job_id') != event.get('job_id') or request.get('recovery_id') != event['event_id']
            or request.get('from_generation') != event.get('generation')
            or request.get('to_generation') != event['generation']+1
            or request.get('rr_name') != record.get('relocation_request')):
        return runner.store.save(event['event_id'],state='HOLD',action='HOLD',reason='invalid explicit cancel request')
    fence = runner.store.fencing_record(event['job_id'])
    if (fence.get('recovery_id') != event['event_id'] or fence.get('generation') != request['to_generation']
            or fence.get('recovery_from_gen') != request['from_generation']
            or fence.get('recovery_to_gen') != request['to_generation']):
        return record if record.get('explicit_cancel_applied') == request['id'] else None
    if record.get('explicit_cancel_applied') == request['id']:
        return runner.workflow.retry_cancel(record,now)
    pending = copy.deepcopy(record.get('pending_results', []))
    publishable = record['state'] in ('HOLD', 'REJECTED') or (record['state'] == 'RECOVERED' and record.get('finalized'))
    if publishable and not record.get('published'):
        snapshot = copy.deepcopy(record);snapshot.pop('pending_results',None);pending.append(snapshot)
    audit = list(record.get('cancel_history', []))
    audit.append(dict(request_id=request['id'],reason=request['reason'],actor=request['actor'],at=now,
                      prior_state=record['state'],prior_reason=record.get('reason')))
    stopped = runner.store.save(event['event_id'],state='IGNORED',action='NONE',reason=request['reason'],
        explicit_cancel_applied=request['id'],cancel_history=audit,pending_results=pending,
        result_sequence=int(record.get('result_sequence',0))+1,published=False,publish_attempts=0,
        publish_next_at=0,result_occurred_at=None)
    return runner.workflow.request_cancel(stopped,request['reason'])
