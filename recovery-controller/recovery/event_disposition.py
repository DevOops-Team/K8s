"""Close only provably duplicate or superseded, unclaimed fault events."""
from recovery.evidence import whole

LOCK_REASON = 'another recovery holds job lock'
LINKED = 'existing_recovery_linked'
STALE = 'execution_generation_superseded'
ACTIVE = {'CLAIMED', 'FENCED', 'REQUESTED', 'SUBMITTED', 'RESUMING'}


def disposition(store, record):
    event = record['event']
    if (not event.get('job_id') or not whole(event.get('generation'))
            or event['generation'] < 1 or record.get('relocation_request')
            or record.get('vpn_stop_pending') or record.get('init_stop_pending')):
        return None
    fence = store.fencing_record(event['job_id'])
    active = fence.get('recovery_id')
    if active == event['event_id'] or not whole(fence.get('generation')):
        return None  # Own-generation advance is not a stale input.
    if fence['generation'] > event['generation']:
        return dict(state='STALE', action='NONE', reason=STALE)
    if (fence['generation'] != event['generation'] or not active
            or fence.get('recovery_from_gen') != event['generation']):
        return None
    try:
        other = store.get(active)
    except KeyError:
        return None
    source = other.get('event', {})
    if (other.get('state') not in ACTIVE or other.get('relocation_cancelled') is not None
            or source.get('event_id') != active
            or not all(source.get(k) == event.get(k) for k in ('job_id', 'cluster', 'generation'))
            or not event.get('cluster')
            or any(source.get(k) != event.get(k) for k in (
                'source', 'category', 'suggested_action', 'component', 'node', 'gpu_uuid',
                'pod_uid', 'jobset_uid', 'exit_code', 'detail', 'fault_type', 'raw'))):
        return None
    # A shared job lock alone does not prove that this fault is already covered.
    same_signal = bool(event.get('dedup_key') and event['dedup_key'] == source.get('dedup_key'))
    same_pod_failure = bool(event.get('pod_uid') and event.get('jobset_uid')
                            and (event.get('exit_code') is not None or event.get('raw')))
    if not (same_signal or same_pod_failure):
        return None
    return dict(state='IGNORED', action='NONE', reason=LINKED, related_event_id=active)
