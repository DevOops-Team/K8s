"""Fail-closed init fencing followed by RR cleanup with submission ACK withheld."""
from recovery.init_failure import decision, stop_required, verified_identity
from recovery.hold_correlation import linked_init


def enforce(workflow, record):
    if (not workflow.execute or record.get('state') != 'HOLD'
            or (not record.get('init_stop_pending') and not (linked_init(record) and not record.get('init_stop_requested')))
            or record.get('hold_configuration_retry')):
        return record
    event = linked_init(record) or record['event']
    if not stop_required(event) or decision(event)['failure_class'] not in (
            'INIT_NON_TRANSIENT_FAILURE', 'CONFIG_MISMATCH'):
        return record
    root = dict(event, event_id=record['event']['event_id'])
    result = workflow.store.stop_init_execution(root)
    record = workflow.store.save(record['event']['event_id'], init_stop_generation=result['generation'],
        init_stop_event_id=result['stop_event_id'], generation=result['generation'],
        init_stop_requested=True, init_stop_pending=False)
    from recovery.init_cleanup import reconcile
    return reconcile(workflow, record)


def hold(workflow, record, init):
    event = record['event']
    fence = workflow.store.fencing_record(event['job_id'])
    marker = fence.get('init_failure_stop') or {}
    replay = (marker.get('from_generation') == event['generation']
              and marker.get('jobset_uid') == event.get('jobset_uid')
              and marker.get('cluster') == event['cluster'] and fence.get('generation') == event['generation'] + 1)
    failure, reason = init['failure_class'], init['reason']
    if not replay and failure in ('INIT_NON_TRANSIENT_FAILURE', 'CONFIG_MISMATCH'):
        if not verified_identity(event, fence, workflow.store.placement(event['job_id'])):
            failure, reason = 'INIT_IDENTITY_UNVERIFIED', 'verified current init JobSet identity required'
    if (record.get('state') == 'HOLD' and record.get('init_identity_pending')
            and failure == 'INIT_IDENTITY_UNVERIFIED'):
        return record
    held = workflow.store.save(event['event_id'], state='HOLD', action='HOLD', stopped_stage='CKPT_INIT',
        exit_code=event['exit_code'], failure_class=failure, reason=reason,
        init_failure_class=init['failure_class'], init_identity_pending=failure == 'INIT_IDENTITY_UNVERIFIED',
        init_stop_pending=failure in ('INIT_NON_TRANSIENT_FAILURE', 'CONFIG_MISMATCH'))
    # A classifier-first HOLD keeps its ID/reason. Stop against the root recovery
    # ID so an explicit repair recheck can continue the same recovery later.
    root = workflow.store.get(held['related_event_id']) if held.get('reason') == 'related_hold_evidence' else held
    if failure in ('INIT_NON_TRANSIENT_FAILURE', 'CONFIG_MISMATCH'):
        if root['event']['event_id'] != event['event_id']:
            root = workflow.store.save(root['event']['event_id'], init_stop_pending=True)
        enforce(workflow, root)
    return workflow.store.get(event['event_id'])
