"""Stop-only use of the existing RR/first-ACK barrier, never worker mutations."""
from integrations.dynamodb import RecoveryBlocked
from recovery.hold_correlation import linked_init


def reconcile(workflow, record):
    if (not workflow.execute or record.get('state') != 'HOLD'
            or not record.get('init_stop_requested') or record.get('hold_configuration_retry')
            or record.get('explicit_cancel_request') or record.get('relocation_cancelled') is not None):
        return record
    original = linked_init(record) or record['event']
    event = dict(original, event_id=record['event']['event_id'])
    fence = workflow.store.fencing_record(event['job_id'])
    marker = fence.get('init_failure_stop') or {}
    if (fence.get('recovery_id') != event['event_id']
            or fence.get('generation') != event['generation'] + 1
            or marker.get('event_id') != event['event_id']
            or marker.get('jobset_uid') != event.get('jobset_uid')
            or marker.get('from_generation') != event['generation']
            or marker.get('cluster') != event['cluster']):
        raise RecoveryBlocked('init cleanup authority mismatch')
    # Relocator's immutable request contains the old placement and original.
    # Its existing first ACK gate prevents submission while this HOLD persists.
    name = record.get('relocation_request')
    if not name:
        name = workflow.executor.stop_for_hold(event)
        record = workflow.store.save(event['event_id'], relocation_request=name,
                                     init_cleanup_state='STOP_REQUESTED')
    resources_gone = workflow.executor.refresh_for_hold(event, name)
    fence = workflow.store.fencing_record(event['job_id'])
    if (resources_gone is True and fence.get('recovery_id') == event['event_id']
            and fence.get('generation') == event['generation'] + 1
            and fence.get('recovery_phase') == 'OLD_RUN_STOPPED'
            and fence.get('old_run_stop_evidence')):
        if record.get('init_cleanup_state') != 'STOP_CONFIRMED':
            record = workflow.store.save(event['event_id'], init_cleanup_state='STOP_CONFIRMED')
    return record
