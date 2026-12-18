"""Reason-scoped HOLD rechecks. No claims, submissions or authority writes here."""
from integrations.relocation_inputs import PLACEMENT_MISMATCH, PLACEMENT_MISMATCH_REASONS, PLACEMENT_WAIT, placement_problem
from recovery.evidence import assess, whole
from recovery.policy import native_node_restart
from recovery.hold_correlation import linked_init

PLACEMENT_WAITS = frozenset({PLACEMENT_WAIT, 'complete placement for the old generation required for relocation'})
PLACEMENT_HOLDS = PLACEMENT_WAITS | PLACEMENT_MISMATCH_REASONS
INIT_IDENTITY_HOLDS = frozenset({
    'ckpt-init requires pod_uid and jobset_uid from the producer',
    'verified current init JobSet identity required',
})


def relocation_barrier(record):
    """An existing RR can be reread after a deadline or a repairable stage API failure."""
    stage = record.get('stopped_stage')
    budget = record.get('budget_stage')
    if not record.get('relocation_request'):
        return None
    if stage in ('REQUESTED', 'GENERATION_ADVANCED') and budget in ('REQUESTED', 'GENERATION_ADVANCED'):
        barrier = 'stop'
    elif stage == budget == 'OLD_RUN_STOPPED':
        barrier = 'submission'
    else:
        return None
    reason = record.get('reason', '')
    if reason == 'stage deadline exceeded: ' + stage:
        return barrier
    # The API budget stage can differ from the more specific displayed stop stage.
    for prefix in ('API attempt budget exhausted: ', 'operation error: '):
        expected = prefix + budget
        if reason == expected or (reason.startswith(expected + ' (') and reason.endswith(')')):
            return barrier
    return None


def replacement_recovery(store, record, event, fence):
    """A fresh fault is evaluated normally. Link only the recovery that actually won and submitted an RR."""
    active = fence.get('recovery_id')
    generation = event['generation']
    if (not active or active == event['event_id'] or fence.get('generation') != generation + 1
            or fence.get('recovery_from_gen') != generation or fence.get('recovery_to_gen') != generation + 1):
        return None
    replacement = store.get(active)
    incoming = replacement.get('event', {})
    if (incoming.get('event_id') == active and incoming.get('job_id') == event['job_id']
            and incoming.get('generation') == generation
            and replacement.get('created_at', 0) >= record.get('created_at', 0)
            and replacement.get('relocation_request') and replacement.get('relocation_cancelled') is None):
        return active
    return None

METADATA = {'registered recovery job metadata missing',
            'submitted jobset.json URI and sha256 are required',
            'GPU count must be 1..4', 'fencing job record missing',
            'verified current init JobSet identity required',
            'no approved checkpoint; explicit from-scratch policy required',
            'no usable checkpoint; restart from scratch is disabled'}


def approval(record, now):
    request = record.get('hold_recheck_request')
    return (isinstance(request, dict) and request.get('id') != record.get('hold_recheck_consumed')
            and isinstance(request.get('id'), str) and bool(request['id'])
            and request.get('reason') == record.get('reason')
            and request.get('generation') == record['event'].get('generation')
            and isinstance(request.get('actor'), str) and bool(request['actor'].strip())
            and isinstance(request.get('note'), str) and bool(request['note'].strip())
            and whole(request.get('expires_at'))
            and now < request['expires_at'] <= now + 3600)


def inspect(workflow, record, now):
    if not workflow.execute or record.get('relocation_cancelled') is not None:
        return None
    from recovery.job_failed import recheck_ambiguous
    linked_failure = recheck_ambiguous(workflow, record)
    if linked_failure:
        return linked_failure
    from recovery.event_disposition import LOCK_REASON, disposition
    if record.get('reason') == LOCK_REASON:
        closed = disposition(workflow.store, record)
        if closed:
            return dict(disposition=closed)
    from recovery.straggler_recheck import effective_event, fresh_source, CAPACITY_HOLDS
    event = effective_event(record)
    if not event.get('job_id') or type(event.get('generation')) is not int:
        return None  # Never guess the job or execution identity.
    fence = workflow.store.fencing_record(event['job_id'])
    rid, old = event['event_id'], event['generation']
    own = fence.get('recovery_id') == rid
    reason = record.get('reason', '')
    placement_hold = reason in PLACEMENT_HOLDS
    identity_hold = reason in INIT_IDENTITY_HOLDS and event.get('component') == 'ckpt-init'
    if (placement_hold or identity_hold) and not record.get('relocation_request'):
        active = replacement_recovery(workflow.store, record, event, fence)
        if active:
            return dict(replacement_recovery_id=active, replacement_reason=(
                'init_identity_recovery_superseded' if identity_hold else 'placement_recovery_superseded'))
    if fence.get('generation') != (old + 1 if own and fence.get('recovery_phase') != 'CLAIMED' else old):
        return None
    if fence.get('recovery_id') not in (None, '', rid):
        return None
    from recovery.site_guard import HOLDS as SITE_HOLDS, applies, reason as site_reason
    if reason in SITE_HOLDS and not record.get('relocation_request'):
        if (not applies(event) or fence.get('generation') != old
                or (own and fence.get('recovery_phase') != 'CLAIMED')):
            return None
        if site_reason(event, fence, now, workflow.store.site_guard):
            return None
        return dict(state='CLAIMED' if own else 'RECEIVED',
                    phase='CLAIMED' if own else 'RECEIVED',
                    action=workflow.recovery_action(record), generation=old,
                    basis='independent current-generation heartbeat expired; not stop proof')
    approved = approval(record, now)
    if record.get('init_stop_requested'):
        # Repair approval is not stop proof and must never release the first
        # ACK while cleanup is incomplete. Keep this ahead of generic RR resume.
        if (not approved or not own or record.get('init_cleanup_state') != 'STOP_CONFIRMED'
                or fence.get('recovery_phase') != 'OLD_RUN_STOPPED'
                or not fence.get('old_run_stop_evidence')
                or fence.get('recovery_resume_gen') is None):
            return None
        job = workflow.store.context(event, recovering=True)
        if not job:
            return None
        workflow.store.require_restart_policy(job, fence['recovery_resume_gen'])
        workflow.store.require_usable_checkpoint(event['job_id'], fence['recovery_resume_gen'],
                                               fence.get('recovery_resume_step', 0))
        return dict(state='CLAIMED', phase='CLAIMED', action='RETRY_GROUP', generation=old + 1,
                    basis='operator requested policy recheck after verified init cleanup',
                    configuration_retry=True)
    refreshed = reason in CAPACITY_HOLDS and fresh_source(record, now)
    if record.get('relocation_request'):
        # Existing stop-barrier handling remains authoritative. A timeout is not proof.
        if not own or fence.get('recovery_phase') not in ('NEW_RUN_SUBMITTED', 'RESUMING'):
            return None
        if reason.startswith('trusted restore/training failure:'):
            return None  # Failure evidence is latched; approval cannot erase it.
        if not (reason.startswith(('stage deadline exceeded:', 'API attempt budget exhausted:'))
                or approved):
            return None
        if workflow.refresh_relocation_inputs(record) is not None:
            return None
        fence = workflow.store.fencing_record(event['job_id'])
        if (fence.get('recovery_id') != rid or fence.get('generation') != old + 1
                or fence.get('recovery_from_gen') != old or fence.get('recovery_to_gen') != old + 1
                or fence.get('recovery_phase') not in ('NEW_RUN_SUBMITTED', 'RESUMING')):
            return None
        job = workflow.store.context(event, recovering=True)
        if not job:
            return None
        job = dict(job, resume_gen=fence.get('recovery_resume_gen'),
                   resume_step=fence.get('recovery_resume_step', 0),
                   allow_restart_from_scratch=fence.get('recovery_resume_gen') is None)
        target = fence.get('owner')
        action = workflow.recovery_action(record)
        if target not in ('eks-a', 'eks-b', 'eks-c') or (action == 'FENCE_AND_EVACUATE' and target == event['cluster']):
            return None
        verdict, _ = assess(workflow.store.placement(event['job_id']), fence, job, rid, old + 1,
                            target, action, event.get('node') if target == event['cluster'] else None,
                            now, workflow.evidence_policy)
        if verdict != 'ready':
            return None
        return dict(state='REQUESTED', phase=fence['recovery_phase'], action=action,
                    generation=old + 1, basis='verified current placement and training progress')
    # Before claim: retry only after actual dependencies validate, or a one-shot
    # operator request. All normal policy/identity/retry-limit checks run again.
    waiting_for_placement = reason in PLACEMENT_WAITS
    if reason not in METADATA and not approved and not refreshed and not waiting_for_placement:
        return None
    if own and fence.get('recovery_phase') not in ('CLAIMED', 'GENERATION_ADVANCED'):
        return None
    if placement_hold:
        action = workflow.recovery_action(record)
        placement = workflow.store.placement(event['job_id'])
        if placement.get('user_stop_generation') == old or (placement.get('terminal_execution') or {}).get('generation') == old:
            return None
        problem = placement_problem(event, placement, require_node=(
            action == 'QUARANTINE_AND_RETRY' or (action == 'RETRY_GROUP' and native_node_restart(event))))
        if problem:
            return dict(placement_conflict=True) if waiting_for_placement and problem == PLACEMENT_MISMATCH else None
    job = workflow.store.context(event, recovering=own)
    if job is None:
        return None
    if not approved:
        from recovery.init_failure import decision
        init = decision(event)
        if init and init['action'] == 'HOLD':
            return None
        workflow.store.require_restart_policy(job, fence.get('approved_gen'))
        workflow.store.require_usable_checkpoint(event['job_id'], fence.get('approved_gen'), fence.get('approved_step', 0))
    if reason == 'verified current init JobSet identity required':
        from recovery.init_failure import verified_identity
        placement = workflow.store.placement(event['job_id'])
        if (not event.get('pod_uid') or not event.get('jobset_uid')
                or not verified_identity(event, fence, placement)):
            return None
    if reason.startswith('straggler_'):
        # A capacity recovery alone does not prove that an old slowdown persists.
        # An operator can attest the current condition without a new Kafka event.
        if not (approved or refreshed) or workflow.straggler_hold_reason(event, workflow.straggler_criterion(record)):
            return None
    return dict(state='CLAIMED' if own else 'RECEIVED', phase='CLAIMED' if own else 'RECEIVED',
                action=workflow.recovery_action(record), generation=fence['generation'],
                basis=('fresh classifier straggler recheck' if refreshed else
                       'operator requested policy recheck' if approved else 'registered dependencies now valid'),
                straggler_source_id=record['straggler_recheck_source']['event_id'] if refreshed else None,
                configuration_retry=bool(approved and (record.get('failure_class') in (
                    'INIT_NON_TRANSIENT_FAILURE', 'CONFIG_MISMATCH', 'REGISTRATION_MISSING')
                    or linked_init(record))))
