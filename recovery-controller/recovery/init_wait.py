"""Classifier-first wait for ckpt-init failures; keep the original inbox event immutable."""
from recovery.evidence import whole


CLASSIFICATIONS = {'fault.detected', 'fault.held', 'fault.reclassified'}
INACTIVE = {'STALE', 'IGNORED', 'OBSERVED'}


def same_execution(left, right):
    return (isinstance(left.get('job_id'), str) and bool(left['job_id'])
            and whole(left.get('generation')) and left['generation'] >= 1
            and all(left.get(key) == right.get(key)
                    for key in ('cluster', 'job_id', 'generation')))


def classifier_event(event):
    return (event.get('classification_type') in CLASSIFICATIONS
            and event.get('component') != 'ckpt-init'
            and not event.get('lifecycle_type'))


def before_init(runner, record, now):
    """Return a waiting/terminal record, or None to run the normal init policy."""
    if record.get('state') != 'RECEIVED':
        return None
    store, event = runner.store, record['event']
    rid = event['event_id']
    if not runner.workflow.execute:
        # Normal Workflow owns observe-mode behavior and never executes recovery.
        return None
    fence = store.fencing_record(event['job_id'])
    if fence.get('recovery_id') == rid:
        # A previous claim may have committed before its inbox response was saved.
        return None
    if whole(fence.get('generation')) and fence['generation'] > event['generation']:
        return store.save(rid, state='STALE', action='NONE',
                          reason='init generation already superseded')
    if 'init_failed_deadline' not in record:
        received = record.get('created_at')
        if not whole(received) or received < 0:
            raise ValueError('durable init failure receipt timestamp required')
        record = store.save(rid,
            init_failed_deadline=int(received) + runner.policy['init_failed_wait_seconds'],
            stage='WAITING_FOR_FAULT', action='NONE')
    # Materialize the whole paginated scan: failure on a later page is not absence.
    records = list(store.records())
    related = sorted((other for other in records
                      if other['event'].get('event_id') != rid
                      and classifier_event(other['event'])
                      and same_execution(event, other['event'])
                      and other.get('state') not in INACTIVE),
                     key=lambda other: other['event']['event_id'])
    if related:
        return store.save(rid, state='IGNORED', action='NONE',
                          reason='init failure delegated to classifier',
                          related_event_id=related[0]['event']['event_id'])
    if now < record['init_failed_deadline']:
        return record
    if not record.get('init_fallback_ready'):
        store.save(rid, init_fallback_ready=True, stage='CKPT_INIT',
                   init_fallback_at=now)
    return None
