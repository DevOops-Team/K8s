"""Attach an authority-verified refusal of the new run to its parent recovery."""
from recovery.evidence import whole


def reconcile(runner, record):
    if (record.get('state') not in ('REQUESTED', 'SUBMITTED', 'RESUMING', 'HOLD')
            or not record.get('relocation_request') or record.get('resume_failure_event_id')
            or record.get('explicit_cancel_request') or record.get('relocation_cancelled') is not None):
        return None
    event = record['event']
    generation = record.get('generation')
    if not whole(generation) or not whole(event.get('generation')) or generation != event['generation'] + 1:
        return None
    fence = runner.store.fencing_record(event['job_id'])
    if (fence.get('recovery_id') != event['event_id'] or fence.get('generation') != generation
            or fence.get('recovery_from_gen') != event['generation'] or fence.get('recovery_to_gen') != generation
            or fence.get('recovery_phase') not in ('NEW_RUN_SUBMITTED', 'RESUMING')
            or fence.get('rejected_generation') != generation or not fence.get('rejected_event_id')
            or not fence.get('new_jobset_uid')):
        return None
    placement = runner.store.placement(event['job_id'])
    if (placement.get('placement_generation') != generation
            or placement.get('jobset_uid') != fence['new_jobset_uid']
            or placement.get('cluster') != fence.get('owner')):
        return None
    try:
        rejected = runner.store.get(fence['rejected_event_id'])
    except KeyError:
        return None  # The authority marker can commit before its inbox result.
    source = rejected.get('event', {})
    if (rejected.get('state') != 'REJECTED' or source.get('job_id') != event['job_id']
            or source.get('generation') != generation or source.get('cluster') != fence.get('owner')
            or (source.get('jobset_uid') and source['jobset_uid'] != fence['new_jobset_uid'])):
        return None
    import copy
    pending = copy.deepcopy(record.get('pending_results', []))
    if record['state'] == 'HOLD' and not record.get('published'):
        prior = copy.deepcopy(record)
        prior.pop('pending_results', None)
        pending.append(prior)
    return runner.store.save(event['event_id'], state='HOLD', action='HOLD', stage='RESUMING',
        stopped_stage='RESUMING', reason='trusted restore/training failure: resumed execution rejected: '
            + str(fence.get('rejected_reason', 'unspecified'))[:256],
        resume_failure_event_id=source['event_id'], resume_failure_generation=generation,
        resume_failure_jobset_uid=fence['new_jobset_uid'], pending_results=pending,
        published=False, publish_next_at=0, publish_attempts=0, result_occurred_at=None,
        result_sequence=int(record.get('result_sequence', 0)) + 1)
