"""Link faults covered by an existing old-group recovery, or close stale inputs."""
from recovery.evidence import whole

LOCK_REASON = 'another recovery holds job lock'
LINKED = 'existing_recovery_linked'
STALE = 'execution_generation_superseded'
ACTIVE = {'CLAIMED', 'FENCED', 'REQUESTED', 'SUBMITTED', 'RESUMING'}
GROUP_ACTIONS = {'RETRY_GROUP', 'QUARANTINE_AND_RETRY', 'FENCE_AND_EVACUATE'}
GROUP_PHASES = {'CLAIMED', 'GENERATION_ADVANCED', 'OLD_RUN_STOPPED', 'NEW_RUN_SUBMITTED', 'RESUMING'}


def covers_group(other, event, fence):
    source = other.get('event', {})
    old = event['generation']
    return (other.get('state') in ACTIVE
            and other.get('relocation_cancelled') is None
            and not other.get('explicit_cancel_request')
            and not other.get('init_stop_requested') and not other.get('vpn_stop_pending')
            and (other.get('recovery_action') or other.get('action')) in GROUP_ACTIONS
            and fence.get('recovery_phase') in GROUP_PHASES
            and fence.get('recovery_from_gen') == old
            and fence.get('recovery_to_gen') == old + 1
            and fence['generation'] in (old, old + 1)
            and source.get('event_id') == fence.get('recovery_id')
            and bool(event.get('cluster'))
            and all(source.get(k) == event.get(k) for k in ('job_id', 'cluster', 'generation'))
            # A known different JobSet is not covered just because a producer reused a generation.
            and not (event.get('jobset_uid') and source.get('jobset_uid')
                     and event['jobset_uid'] != source['jobset_uid']))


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
    other = None
    if active:
        try:
            other = store.get(active)
        except KeyError:
            pass
        if other and covers_group(other, event, fence):
            return dict(state='IGNORED', action='NONE', reason=LINKED, related_event_id=active)
    if fence['generation'] > event['generation']:
        return dict(state='STALE', action='NONE', reason=STALE)
    if (fence['generation'] != event['generation'] or not active
            or fence.get('recovery_from_gen') != event['generation']):
        return None
    if not other:
        return None
    source = other.get('event', {})
    if (other.get('state') not in ACTIVE or other.get('relocation_cancelled') is not None
            or other.get('explicit_cancel_request')
            or other.get('init_stop_requested') or other.get('vpn_stop_pending')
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
