"""Classifier-first wait for ckpt-init failures; keep the original inbox event immutable."""
from recovery.evidence import whole
from recovery.init_failure import decision, nontransient, verified_identity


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
    pending_identity = record.get('state') == 'HOLD' and record.get('init_identity_pending') is True
    if record.get('state') != 'RECEIVED' and not pending_identity:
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
        if pending_identity:
            return None  # HOLD reconciliation can link the recovery that replaced this generation.
        return store.save(rid, state='STALE', action='NONE',
                          reason='init generation already superseded')
    if record.get('hold_configuration_retry') is True:
        return None
    if nontransient(event):
        result = decision(event)
        reason, failure_class = result['reason'], result['failure_class']
        if failure_class == 'INIT_NON_TRANSIENT_FAILURE':
            matched = verified_identity(event, fence, store.placement(event['job_id']))
            if not matched:
                failure_class = 'INIT_IDENTITY_UNVERIFIED'
                reason = 'verified current init JobSet identity required'
            if pending_identity and not matched:
                return record
        return store.save(rid, state='HOLD', action='HOLD', stopped_stage='CKPT_INIT',
                          exit_code=event['exit_code'], failure_class=failure_class, reason=reason,
                          init_failure_class='INIT_NON_TRANSIENT_FAILURE',
                          init_identity_pending=failure_class == 'INIT_IDENTITY_UNVERIFIED')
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


def block_classifier_restart(store, event, action):
    """A received non-transient report can stop a restart, never grant execution authority."""
    if action != 'RETRY_GROUP' or not classifier_event(event):
        return None
    for record in store.records():
        other = record['event']
        if (nontransient(other) and same_execution(event, other)
                and record.get('state') not in ('STALE', 'OBSERVED', 'RECOVERED')
                and not record.get('hold_configuration_retry')):
            return record
    return None
