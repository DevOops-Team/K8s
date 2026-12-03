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
    candidates = [other for other in records if matches(other, record, window)]
    if len(candidates) == 1 and store.link_job_failure(candidates[0], record):
        return store.get(rid)
    if now < record['job_failed_deadline']:
        return record
    if len(candidates) > 1:
        return store.save(rid, expected_state='RECEIVED', state='HOLD', action='HOLD',
                          reason='ambiguous_job_failure', stopped_stage='WAITING_FOR_FAULT')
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
