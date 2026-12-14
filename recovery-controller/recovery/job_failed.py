"""Correlate job.failed observations without giving them recovery authority."""
from recovery.evidence import whole


def is_fault(event):
    # Lifecycle inputs and internal watchdog results are not classifier decisions.
    return (not event.get('lifecycle_type') and event.get('component') != 'ckpt-init'
            and bool(event.get('job_id')) and whole(event.get('generation')))


def matches(fault, failure, window):
    event, failed = fault['event'], failure['event']
    fault_at, failed_at = fault.get('created_at'), failure.get('created_at')
    return (is_fault(event) and fault.get('state') not in ('STALE', 'IGNORED')
            and all(event.get(key) == failed.get(key) for key in ('job_id', 'generation', 'cluster'))
            and whole(fault_at) and whole(failed_at) and failed_at < fault_at + window
            and fault_at < failure.get('job_failed_deadline', failed_at + window))


def ordered_candidates(records, failure, window):
    # DynamoDB scan order is undefined; durable first receipt, then event ID.
    return sorted((other for other in records if matches(other, failure, window)),
                  key=lambda other: (other['created_at'], other['event']['event_id']))


FAILURE_HOLDS = frozenset({'ambiguous_job_failure', 'unclassified_job_failure'})


def rechecked_fault(fault, failure):
    """Explicit classifier back-reference, independent of the expired join window.

    This only closes a history row. The new fault retains its own normal policy,
    fencing, stop evidence and retry-budget checks; it gains no authority here.
    """
    event, failed = fault['event'], failure['event']
    request = event.get('recheck_request_id')
    return (is_fault(event) and fault.get('state') not in ('STALE', 'IGNORED')
            and event.get('classification_type') in ('fault.detected', 'fault.held', 'fault.reclassified')
            and event.get('source_event_id') == failed['event_id']
            and isinstance(request, str) and bool(request.strip()) and len(request) <= 200
            and all(event.get(key) == failed.get(key) for key in ('job_id', 'generation', 'cluster'))
            and bool(failed.get('cluster'))
            and whole(fault.get('created_at')) and whole(failure.get('job_failed_deadline'))
            and fault['created_at'] >= failure['job_failed_deadline'])


def completed_late_fault(fault, failure):
    """A completed old-group recovery can resolve a no-classification HOLD.

    Use the durable completion snapshot, not today's fencing recovery_id (finish
    removes it and later recoveries may advance it). RECOVERED alone is not proof:
    the normal workflow must have verified progress and finalized the recovery.
    """
    event, failed = fault['event'], failure['event']
    return (is_fault(event)
            and event.get('classification_type') in ('fault.detected', 'fault.reclassified')
            and event.get('source_event_id') is None and event.get('recheck_request_id') is None
            and bool(failed.get('cluster'))
            and all(event.get(key) == failed.get(key) for key in ('job_id', 'generation', 'cluster'))
            and not (failed.get('jobset_uid') and event.get('jobset_uid')
                     and failed['jobset_uid'] != event['jobset_uid'])
            and whole(fault.get('created_at')) and whole(failure.get('job_failed_deadline'))
            and fault['created_at'] >= failure['job_failed_deadline']
            and fault.get('state') == 'RECOVERED' and fault.get('stage') == 'COMPLETED'
            and fault.get('finalized') is True
            and fault.get('generation') == failed['generation'] + 1
            and (fault.get('recovery_action') or fault.get('action')) in (
                'RETRY_GROUP', 'QUARANTINE_AND_RETRY', 'FENCE_AND_EVACUATE')
            and bool(fault.get('relocation_request'))
            and fault.get('relocation_cancelled') is None and not fault.get('explicit_cancel_request')
            and not fault.get('init_stop_requested') and not fault.get('vpn_stop_pending')
            and fault.get('target_cluster') in ('eks-a', 'eks-b', 'eks-c')
            and all(isinstance(fault.get(key), str) and bool(fault[key]) for key in (
                'evidence_jobset_uid', 'evidence_progress_id', 'evidence_placement_id'))
            and whole(fault.get('evidence_completed_step')) and fault['evidence_completed_step'] > 0)


def recheck_ambiguous(workflow, record):
    if (record.get('state') != 'HOLD' or record.get('reason') not in FAILURE_HOLDS
            or record['event'].get('lifecycle_type') != 'job.failed'
            or record.get('relocation_request') or record.get('explicit_cancel_request')
            or record.get('relocation_cancelled') is not None
            or not whole(record.get('job_failed_deadline'))):
        return None
    window = record['job_failed_deadline'] - record['created_at']
    if window <= 0:
        return None
    records = list(workflow.store.records())
    candidates = sorted((other for other in records if rechecked_fault(other, record)),
                        key=lambda other: (other['created_at'], other['event']['event_id']))
    if not candidates and record['reason'] == 'ambiguous_job_failure':
        candidates = ordered_candidates(records, record, window)
    if not candidates and record['reason'] == 'unclassified_job_failure':
        completed = [other for other in records if completed_late_fault(other, record)]
        # Conflicting successful histories are not resolved by scan order.
        if len(completed) == 1:
            candidates = completed
    if not candidates:
        return None
    # Historical HOLDs have their own published result. Preserve their event ID
    # and history, closing via the regular HOLD result outbox rather than hiding
    # the row as a new receipt or claiming execution authority.
    return dict(disposition=dict(state='IGNORED', action='NONE', reason='existing_recovery_linked',
                                 related_event_id=candidates[0]['event']['event_id']))


def reconcile(runner, record, now):
    store, event = runner.store, record['event']
    rid = event['event_id']
    if record['state'] != 'RECEIVED':
        return record
    if not runner.workflow.execute:
        return store.save(rid, expected_state='RECEIVED', state='OBSERVED', action='NONE',
                          reason='job.failed safety net observe mode')
    window = runner.policy['job_failed_wait_seconds']
    # Freeze the deadline on the first durable receipt, even across leader changes.
    if 'job_failed_deadline' not in record:
        received = record.get('created_at')
        if not whole(received) or received < 0:
            raise ValueError('durable job.failed receipt timestamp required')
        record = store.save(rid, expected_state='RECEIVED', job_failed_deadline=int(received) + window,
                            stage='WAITING_FOR_FAULT', action='NONE')
    records = list(store.records())  # Complete, consistent pagination before choosing a match.
    candidates = ordered_candidates(records, record, window)
    if candidates and store.link_job_failure(candidates[0], record):
        return store.get(rid)
    if now < record['job_failed_deadline']:
        return record
    fence = store.fencing_record(event['job_id'])
    if whole(fence.get('generation')) and fence['generation'] > event['generation']:
        return store.save(rid, expected_state='RECEIVED', state='STALE', action='NONE',
                          reason='job.failed generation already superseded')
    if (fence.get('recovery_id') and fence.get('recovery_from_gen') == event['generation']
            and fence.get('owner', event['cluster']) == event['cluster']):
        return store.save(rid, expected_state='RECEIVED', state='IGNORED', action='NONE',
                          reason='related recovery already recorded', related_event_id=fence['recovery_id'])
    # An init failure can still suppress the safety-net HOLD, but is not paired.
    for other in records:
        source = other['event']
        if (source.get('component') == 'ckpt-init'
                and all(source.get(key) == event[key] for key in ('job_id', 'generation', 'cluster'))
                and other.get('state') not in ('STALE', 'IGNORED')):
            return store.save(rid, expected_state='RECEIVED', state='IGNORED', action='NONE',
                              reason='related init failure received', related_event_id=source['event_id'])
    if candidates:
        # A legacy result may already have been frozen, or another failure owns the link.
        return store.save(rid, expected_state='RECEIVED', state='IGNORED', action='NONE',
                          reason='related fault already recorded',
                          related_event_id=candidates[0]['event']['event_id'])
    return store.save(rid, expected_state='RECEIVED', state='HOLD', action='HOLD',
                      reason='unclassified_job_failure', failure_class='UNCLASSIFIED_JOB_FAILURE',
                      stopped_stage='WAITING_FOR_FAULT')


def result_record(runner, record, now):
    """Allow the final classifier result to carry a late job.failed without changing its outbox ID."""
    window = runner.policy['job_failed_wait_seconds']
    if (not getattr(runner.workflow, 'execute', False) or not is_fault(record['event'])
            or record.get('job_failed_event_id') or record.get('result_occurred_at')
            or not whole(record.get('created_at'))):
        return record
    if now < record['created_at'] + window:
        return None
    # At the boundary a failure may already be persisted but not yet polled by the worker.
    for failure in runner.store.records():
        if (failure['event'].get('lifecycle_type') == 'job.failed' and failure['state'] == 'RECEIVED'
                and matches(record, failure, window)):
            reconcile(runner, failure, now)
    return runner.store.get(record['event']['event_id'])
