"""Reason-scoped HOLD rechecks. No claims, submissions or authority writes here."""
from recovery.evidence import assess, whole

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
    from recovery.straggler_recheck import effective_event, fresh_source, CAPACITY_HOLDS
    event = effective_event(record)
    if not event.get('job_id') or type(event.get('generation')) is not int:
        return None  # Never guess the job or execution identity.
    fence = workflow.store.fencing_record(event['job_id'])
    rid, old = event['event_id'], event['generation']
    own = fence.get('recovery_id') == rid
    if fence.get('generation') != (old + 1 if own and fence.get('recovery_phase') != 'CLAIMED' else old):
        return None
    if fence.get('recovery_id') not in (None, '', rid):
        return None
    reason = record.get('reason', '')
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
    if reason not in METADATA and not approved and not refreshed:
        return None
    if own and fence.get('recovery_phase') not in ('CLAIMED', 'GENERATION_ADVANCED'):
        return None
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
        if not (approved or refreshed) or workflow.straggler_hold_reason(event):
            return None
    return dict(state='CLAIMED' if own else 'RECEIVED', phase='CLAIMED' if own else 'RECEIVED',
                action=workflow.recovery_action(record), generation=fence['generation'],
                basis=('fresh classifier straggler recheck' if refreshed else
                       'operator requested policy recheck' if approved else 'registered dependencies now valid'),
                straggler_source_id=record['straggler_recheck_source']['event_id'] if refreshed else None,
                configuration_retry=bool(approved and record.get('failure_class') in ('INIT_NON_TRANSIENT_FAILURE', 'CONFIG_MISMATCH', 'REGISTRATION_MISSING')))
