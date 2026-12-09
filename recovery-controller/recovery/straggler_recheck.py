"""Connect fresh classifier decisions to an unstarted capacity HOLD, not a new recovery."""
from datetime import datetime
from recovery.policy import is_straggler
from recovery.evidence import whole

CAPACITY_HOLDS = {'straggler_capacity_insufficient', 'straggler_capacity_unknown'}
FRESH_SECONDS = 300


def timestamp(event):
    value = event.get('ts')
    if not isinstance(value, str):
        return None
    try:
        stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return stamp.timestamp() if stamp.tzinfo is not None else None
    except (ValueError, OverflowError):
        return None


def scope(event):
    return tuple(event.get(key) for key in ('cluster', 'job_id', 'generation', 'node'))


def effective_event(record):
    """Keep the original recovery ID/identity; only refresh classifier decision facts."""
    event = dict(record['event'])
    from recovery.hold_correlation import retry_event
    event = retry_event(record, event)
    source = record.get('straggler_recheck_source')
    if not isinstance(source, dict) or scope(source) != scope(event) or not is_straggler(source):
        return event
    for key in ('straggler_evidence', 'collector_healthy', 'suggested_action', 'ts',
                'classification_occurred_at', 'classification_type'):
        event.pop(key, None)
        if key in source:
            event[key] = source[key]
    facts = event.get('straggler_evidence')
    if isinstance(facts, dict):
        facts = dict(facts)
        for key in ('duration_seconds', 'estimated_gain_seconds'):
            if whole(facts.get(key)):
                facts[key] = int(facts[key])
        event['straggler_evidence'] = facts
    return event


def fresh_source(record, now):
    source = record.get('straggler_recheck_source')
    if (not isinstance(source, dict) or scope(source) != scope(record['event'])
            or not is_straggler(source) or source.get('suggested_action') != 'evacuate_preemptive'
            or not source.get('event_id') or source.get('event_id') == record.get('straggler_recheck_consumed')):
        return False
    stamp = timestamp(source)
    return stamp is not None and -30 <= now - stamp <= FRESH_SECONDS


def reconcile(runner, record, now):
    """Link a newly received event; no capacity check, claim, RR or fencing mutation."""
    event = record['event']
    if (not runner.workflow.execute or record.get('state') != 'RECEIVED' or not is_straggler(event)
            or not all(event.get(key) for key in ('cluster', 'job_id', 'generation', 'node'))):
        return None
    store = runner.store
    rid = event['event_id']
    fence = store.fencing_record(event['job_id'])
    active = fence.get('recovery_id')
    if active and active != rid:
        # A newer signal must never replace a claimed recovery, even after 10 minutes.
        return store.save(rid, state='IGNORED', action='NONE', reason='straggler_recovery_already_in_progress',
                          related_event_id=active, related_recovery_phase=fence.get('recovery_phase'))
    if active == rid:
        return None  # A claim response/state save may have been lost; replay normally.
    if fence.get('generation', event['generation']) > event['generation']:
        return store.save(rid, state='STALE', action='NONE', reason='straggler_execution_superseded')
    if fence.get('generation') != event['generation']:
        return None
    # Read the complete inbox before making any link (consistent, paginated scan).
    related = [other for other in store.records()
               if other['event']['event_id'] != rid and scope(other['event']) == scope(event)
               and is_straggler(other['event'])]
    pending = [other for other in related if other.get('state') in ('RECEIVED', 'CLAIMED', 'FENCED',
                 'REQUESTED', 'SUBMITTED', 'RESUMING')
               and (other.get('relocation_request') or other.get('straggler_recheck_source'))]
    if pending:
        target = min(pending, key=lambda x: x['event']['event_id'])
        return store.save(rid, state='IGNORED', action='NONE', reason='straggler_recovery_already_pending',
                          related_event_id=target['event']['event_id'])
    held = [other for other in related if other.get('state') == 'HOLD'
            and other.get('reason') in CAPACITY_HOLDS and not other.get('relocation_request')
            and other.get('relocation_cancelled') is None]
    if not held or event.get('suggested_action') != 'evacuate_preemptive':
        return None
    target = min(held, key=lambda x: (x.get('created_at', 0), x['event']['event_id']))
    prior = target.get('straggler_recheck_source', target['event'])
    stamp, previous = timestamp(event), timestamp(prior)
    if (stamp is None or not -30 <= now - stamp <= FRESH_SECONDS
            or previous is None or stamp <= previous):
        return store.save(rid, state='IGNORED', action='NONE', reason='straggler_recheck_not_newer_or_fresh',
                          related_event_id=target['event']['event_id'])
    attach = getattr(store, 'attach_straggler_recheck')
    attached = attach(target, event)
    if attached.get('straggler_recheck_source', {}).get('event_id') != rid:
        # A concurrent update/claim won: do not create an independent recovery.
        return store.save(rid, state='IGNORED', action='NONE', reason='straggler_recheck_link_conflicted',
                          related_event_id=target['event']['event_id'])
    return store.save(rid, state='IGNORED', action='NONE', reason='straggler_recheck_linked_to_hold',
                      related_event_id=target['event']['event_id'])
