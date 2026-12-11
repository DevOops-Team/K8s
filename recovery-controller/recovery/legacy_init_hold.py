"""Revisit pre-upgrade init/infra HOLDs without granting permission to restart."""
from recovery.evidence import whole
from recovery.hold_correlation import family, canonical_init_hold
from recovery.init_failure import decision, stop_required
from recovery.init_wait import same_execution

INIT_REASONS = frozenset({
    'init failure is not transient; verify permissions and configuration before retry',
    'init configuration mismatch requires correction',
})


def eligible(record):
    if (record.get('state') != 'HOLD' or record.get('relocation_request')
            or record.get('relocation_cancelled') is not None
            or record.get('hold_configuration_retry') or record.get('hold_recheck_retired')
            or record.get('init_stop_requested') or record.get('init_stop_pending')):
        return False
    event = record.get('event') or {}
    if not event.get('job_id') or not whole(event.get('generation')) or event['generation'] < 1:
        return False
    if event.get('cluster') not in ('eks-a', 'eks-b', 'eks-c'):
        return False
    return ((stop_required(event) and record.get('reason') in INIT_REASONS)
            or (family(event) == 'classifier' and record.get('reason') in ('HOLD', 'classifier_hold')))


def source(record, records):
    event = record['event']
    if stop_required(event):
        return event
    candidates = []
    for other in records:
        e = other.get('event') or {}
        if (other.get('state') not in ('HOLD', 'IGNORED') or not stop_required(e)
                or not same_execution(event, e) or not e.get('pod_uid') or not e.get('jobset_uid')
                or family(e) != 'init'):
            continue
        if any(event.get(k) and e.get(k) and event[k] != e[k] for k in ('node', 'pod_uid', 'jobset_uid')):
            continue
        candidates.append(other)
    # Multiple ranks of the same JobSet are compatible, different JobSets are not.
    if not candidates or len({r['event']['jobset_uid'] for r in candidates}) != 1:
        return None
    return min(candidates, key=lambda r: (r.get('created_at', 0), r['event']['event_id']))['event']


def refresh(workflow, record, now):
    """Return (record, optional disposition); stop/cleanup retain existing identity/CAS gates."""
    from recovery.hold_recheck import approval
    if not eligible(record) or approval(record, now):
        return record, None
    store, event = workflow.store, record['event']
    fence = store.fencing_record(event['job_id'])
    placement = store.placement(event['job_id'])
    terminal = placement.get('terminal_execution') or {}
    if ((placement.get('user_stop_generation') == event['generation'] and placement.get('user_stop_jobset_uid'))
            or (terminal.get('generation') == event['generation'] and terminal.get('jobset_uid')
                and terminal.get('type') in ('job.cancelled', 'job.completed'))):
        return store.save(event['event_id'], expected_state='HOLD', hold_recheck_retired=True,
                          hold_recheck_retired_reason='execution_ended', hold_recheck_retired_at=now), None
    # Finish paginated reads before any write. Failed scans are retried by poll_held.
    evidence = source(record, list(store.records()) if family(event) == 'classifier' else ())
    if evidence is None:
        return store.save(event['event_id'], expected_state='HOLD',
                          hold_recheck_last_at=now, hold_recheck_result='matching_init_evidence_missing_or_ambiguous'), None
    marker = fence.get('init_failure_stop') or {}
    owner = marker.get('event_id')
    if (owner and owner != event['event_id'] and evidence.get('jobset_uid')
            and marker.get('jobset_uid') == evidence['jobset_uid']
            and marker.get('from_generation') == event['generation']
            and marker.get('cluster') == event['cluster']
            and fence.get('generation') == event['generation'] + 1 and fence.get('recovery_id') == owner):
        root = store.get(owner)
        if same_execution(event, root['event']) and root.get('init_stop_requested'):
            return record, dict(disposition=dict(state='IGNORED', action='NONE',
                reason='related_hold_evidence', related_event_id=owner,
                related_hold_reason=record.get('reason')))
    if fence.get('generation') != event['generation']:
        from recovery.event_disposition import disposition
        closed = disposition(store, record)
        return record, dict(disposition=closed) if closed else None
    if family(event) == 'classifier':
        # Only current authoritative placement can turn historical init input into stop intent.
        from recovery.init_failure import verified_identity
        if not verified_identity(evidence, fence, placement):
            return store.save(event['event_id'], expected_state='HOLD',
                hold_recheck_last_at=now, hold_recheck_result='init_execution_identity_unverified'), None
        changes = canonical_init_hold(dict(record, related_init_failure=evidence))
        record = store.save(event['event_id'], expected_state='HOLD', related_init_failure=evidence,
            init_stop_pending=True, hold_recheck_last_at=now,
            hold_recheck_result='verified_init_evidence_linked', **changes)
    else:
        from recovery.init_stop import hold
        record = hold(workflow, record, decision(event))
        record = store.save(event['event_id'], hold_recheck_last_at=now,
                            hold_recheck_result='init_stop_policy_rechecked')
    return record, None
