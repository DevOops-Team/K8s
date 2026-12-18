"""Recovery decisions and fencing belong here; node changes and JobSets belong to relocator."""
import hashlib
import json
import re
import time
from recovery.evidence import assess, policy_config, whole
from recovery.policy import is_straggler, plan, native_node_restart
from recovery.init_failure import decision as init_decision
from integrations.dynamodb import ExecutionRejected, RecoveryBlocked, RetryLimitReached
from integrations.feature_flags import BASELINE, STRAGGLER_POLICY, Flags, straggler_rules

TERMINAL = {'RECOVERED', 'REJECTED', 'REVIEW', 'HOLD', 'IGNORED', 'STALE', 'OBSERVED'}
RELOCATION_ACTIONS = {'RETRY_GROUP': 'restartInPlace',
                      'QUARANTINE_AND_RETRY': 'moveToSpare',
                      'FENCE_AND_EVACUATE': 'evacuateCluster'}


def validate_event(event):
    if (isinstance(event, dict) and event.get('component') == 'job-stop'
            and event.get('lifecycle_type') in ('job.cancelled', 'job.stopped')):
        from recovery.cancellation import validate_stop_input
        validate_stop_input(event)
        action = 'NONE'
    else:
        action = plan(event)['suggested_action']
    if not event.get('job_id') or event.get('generation') is None:
        return event  # Unresolved signals are retained but never change execution authority.
    if (not re.fullmatch(r'[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?', event['job_id'])
            or len(event['job_id']) > 230):
        raise ValueError('job_id must fit the JobSet DNS name')
    if type(event['generation']) is not int or event['generation'] < 1:
        raise ValueError('generation must be a positive integer')
    if action == 'QUARANTINE_AND_RETRY':
        if not isinstance(event.get('node'), str) or not event['node'].strip():
            raise ValueError('node is required for a node-scoped recovery')
    return event


class Workflow:
    def __init__(self, store, executor, execute=False, evidence_policy=None, clock=time.time, straggler_capacity=None, tracer=None, vpn_policy=None,
                 flags=None, straggler_criteria=None):
        from recovery.vpn_hold import config as vpn_config
        # ADR-55: which straggler criterion a job uses comes from Unleash; no flags = baseline.
        self.flags = flags or Flags()
        self.straggler_criteria = straggler_criteria  # name → thresholds (feature_flags.straggler_criteria)
        self.vpn_policy = vpn_config(vpn_policy)
        self.tracer = tracer
        self.straggler_capacity = straggler_capacity
        self.store, self.executor, self.execute = store, executor, execute
        self.evidence_policy, self.clock = policy_config(evidence_policy), clock

    def refresh_relocation_inputs(self, record):
        """Project RR status into fencing. Returns a HOLD record when this recovery lost authority."""
        refresh = getattr(self.executor, 'refresh', None)
        if not (refresh and record.get('relocation_request')):
            return None
        try:
            event = record['event']
            fence = self.store.fencing_record(event['job_id']) if record.get('init_stop_requested') else {}
            if record.get('init_stop_requested') and fence.get('init_failure_resume_authorized') is not True:
                from recovery.hold_correlation import linked_init
                event = dict(linked_init(record) or event, event_id=event['event_id'])
                self.executor.refresh_for_hold(event, record['relocation_request'])
            else:
                refresh(event, record['relocation_request'])
        except RecoveryBlocked:
            if not self.authority_lost(record):
                raise
            return self.cancel_relocation(record)
        return None

    def authority_lost(self, record):
        event = record['event']
        fence = self.store.fencing_record(event['job_id'])
        return (fence.get('recovery_id') != event['event_id']
                or fence.get('generation') != event['generation'] + 1)

    def cancel_relocation(self, record, reason='recovery authority changed'):
        """ADR-50: HOLD, then ask relocator to withdraw the new-generation JobSet it made."""
        held = self.store.save(record['event']['event_id'], state='HOLD', action='HOLD', reason=reason)
        return self.request_cancel(held, reason)

    def request_cancel(self, record, reason):
        """Persist the cancel intent before the API call; a failed PATCH is retried by retry_cancel."""
        if not record.get('relocation_request'):
            return record
        full_stop = {'user_stop', 'operator_cancel'}
        current = record.get('relocation_cancel_reason')
        if (record.get('relocation_cancelled') is True and (current == reason or current in full_stop
                or reason not in full_stop)):
            return record
        record = self.store.save(record['event']['event_id'], relocation_cancelled=False,
                                 relocation_cancel_reason=reason)
        return self.retry_cancel(record, now=int(self.clock()))

    def retry_cancel(self, record, now):
        """Retry a pending cancel annotation with backoff. Never releases HOLD."""
        if record.get('relocation_cancel_reason') == 'observe_mode_cancel':
            return record  # Obsolete mode-derived intents are not user authorization.
        if record.get('relocation_cancelled') is not False or now < int(record.get('relocation_cancel_next_at', 0)):
            return record
        rid = record['event']['event_id']
        cancel = getattr(self.executor, 'cancel', None)
        if cancel is None:
            return record
        try:
            cancel(record['event'], record['relocation_request'], record.get('relocation_cancel_reason')
                   or 'recovery authority changed')
        except Exception as exc:
            failures = int(record.get('relocation_cancel_errors', 0)) + 1
            delay = min(300, 5 * 2 ** min(failures - 1, 6))
            print(json.dumps(dict(component='recovery', event_id=rid, cancel='retry',
                                  error_type=type(exc).__name__)), flush=True)
            return self.store.save(rid, relocation_cancel_errors=failures,
                                   relocation_cancel_error=type(exc).__name__,
                                   relocation_cancel_next_at=now + delay)
        return self.store.save(rid, relocation_cancelled=True, relocation_cancel_errors=0,
                               relocation_cancel_error=None, relocation_cancel_next_at=0)

    def accept(self, event):
        validate_event(event)
        # New envelope context must not change an existing payload's inbox digest
        # across upgrades or refresh ordering when Kafka redelivers the same ID.
        from runtime.tracing import business_event
        payload = business_event(event)
        canonical = json.dumps(payload, sort_keys=True, separators=(',', ':'))
        self.store.accept(event, hashlib.sha256(canonical.encode()).hexdigest())

    def recovery_action(self, record):
        """An in-flight recovery keeps its claimed/requested action across upgrades."""
        frozen = record.get('recovery_action') or record.get('action')
        if frozen in RELOCATION_ACTIONS:
            return frozen
        lookup = getattr(self.executor, 'action_for', None)
        if record.get('relocation_request') and callable(lookup):
            existing = lookup(record['event'], record['relocation_request'])
            if existing == 'stopAndRelease' and record.get('init_stop_requested'):
                return 'RETRY_GROUP'  # Repair resumes this immutable cleanup RR after approval.
            reverse = {value: key for key, value in RELOCATION_ACTIONS.items()}
            if isinstance(existing, str) and existing in reverse:
                return reverse[existing]
            raise RecoveryBlocked('existing relocation action unresolved')
        return 'QUARANTINE_AND_RETRY' if is_straggler(record['event']) else plan(record['event'])['suggested_action']

    def held_relocation_progress(self, record):
        """Read relocator-owned fencing progress; never create a request or claim here.

        OLD_RUN_STOPPED is the trusted relocator contract, not a user-supplied
        RR status/annotation. Relocator authenticates/validates the stop evidence.
        """
        if not self.execute or record.get('state') != 'HOLD':
            return None
        if record.get('relocation_cancelled') is not None:
            return None
        from recovery.hold_recheck import relocation_barrier
        barrier = relocation_barrier(record)
        if barrier is None:
            return None
        submission_wait = barrier == 'submission'
        event = record['event']
        if not event.get('job_id') or type(event.get('generation')) is not int:
            return None
        generation = event['generation'] + 1
        if record.get('generation') != generation:
            return None
        # Refresh can project evidence and write ACKs. Check ownership before writing.
        fence = self.store.fencing_record(event['job_id'])
        if (not all(whole(fence.get(key)) for key in ('generation', 'recovery_from_gen', 'recovery_to_gen'))
                or fence.get('recovery_id') != event['event_id']
                or fence.get('generation') != generation
                or fence.get('recovery_from_gen') != event['generation']
                or fence.get('recovery_to_gen') != generation
                or (submission_wait and fence.get('recovery_phase') not in (
                    'OLD_RUN_STOPPED', 'NEW_RUN_SUBMITTED', 'RESUMING'))):
            return None
        action = self.recovery_action(record)
        if action not in RELOCATION_ACTIONS:
            return None
        if self.refresh_relocation_inputs(record) is not None:
            return None
        fence = self.store.fencing_record(event['job_id'])
        if (not all(whole(fence.get(key)) for key in ('generation', 'recovery_from_gen', 'recovery_to_gen'))
                or fence.get('recovery_id') != event['event_id']
                or fence.get('generation') != generation
                or fence.get('recovery_from_gen') != event['generation']
                or fence.get('recovery_to_gen') != generation):
            return None
        phase = fence.get('recovery_phase')
        if phase not in ('OLD_RUN_STOPPED', 'NEW_RUN_SUBMITTED', 'RESUMING'):
            return None
        if submission_wait and phase == 'OLD_RUN_STOPPED':
            return None  # Polling alone must not restart the submission deadline.
        if phase != 'OLD_RUN_STOPPED' and not fence.get('new_jobset_uid'):
            return None
        return dict(phase=phase, action=action, generation=generation)

    def straggler_criterion(self, record):
        """The criterion frozen in this recovery record (ADR-55). Records before ADR-55 are baseline."""
        criteria = record.get('criteria')
        return criteria.get(STRAGGLER_POLICY, BASELINE) if isinstance(criteria, dict) else BASELINE

    def freeze_straggler_criterion(self, record, event):
        """Ask Unleash once per recovery and keep the answer; retries and restarts reuse it."""
        criteria = record.get('criteria') if isinstance(record.get('criteria'), dict) else {}
        if STRAGGLER_POLICY in criteria:
            return record
        job_id = event.get('job_id')
        ff_test = self.store.placement(job_id).get('ff_test') if job_id else None
        criterion = self.flags.criterion(STRAGGLER_POLICY, job_id, ff_test)
        print(json.dumps(dict(component='recovery', event_id=event['event_id'], job_id=job_id,
                              flag_key=STRAGGLER_POLICY, criterion=criterion, ff_test=ff_test)), flush=True)
        return self.store.save(event['event_id'], criteria=dict(criteria, **{STRAGGLER_POLICY: criterion}))

    def straggler_hold_reason(self, event, criterion=BASELINE):
        if not event.get('job_id') or not event.get('generation') or not event.get('node'):
            return 'straggler_identity_unresolved'
        fence = self.store.fencing_record(event['job_id'])
        if fence.get('recovery_id') == event['event_id']:
            return None
        if self.straggler_capacity is None:
            return 'straggler_auto_migration_disabled'
        if fence.get('straggler_migration_count', 0) >= 1:
            return 'straggler_migration_limit'
        facts = event.get('straggler_evidence')
        rules = straggler_rules(criterion, self.straggler_criteria)
        if (event.get('collector_healthy') is not True
                or event.get('suggested_action') != 'evacuate_preemptive'
                or not isinstance(facts, dict)
                or type(facts.get('duration_seconds')) is not int
                or facts['duration_seconds'] < rules['min_duration_seconds']
                or facts.get('cause_node') != event['node']
                or type(facts.get('estimated_gain_seconds')) is not int
                or facts['estimated_gain_seconds'] < rules['min_gain_seconds']):
            return 'straggler_evidence_incomplete'
        job = self.store.placement(event['job_id'])
        try:
            available = self.straggler_capacity.check(event, int(job.get('gpu_count', 0)))
        except (OSError, ValueError, TypeError):
            return 'straggler_capacity_unknown'
        return None if available else 'straggler_capacity_insufficient'

    def tick(self, record, monitoring_hold=False):
        from recovery.straggler_recheck import effective_event
        e = effective_event(record)
        rid = e['event_id']
        decision = plan(e)
        action = decision['suggested_action']
        if record.get('vpn_resume_approved') is True:
            action = 'RETRY_GROUP'
        state = record.get('state', 'RECEIVED')
        if state in ('CLAIMED', 'FENCED', 'REQUESTED', 'SUBMITTED', 'RESUMING'):
            action = self.recovery_action(record)
        if state == 'REVIEW':
            return self.store.save(rid, state='HOLD', action='HOLD',
                                   reason=record.get('reason', 'legacy review requires operator inspection'))
        if state in TERMINAL:
            return record
        if decision.get('reason') == 'unknown_cluster':
            return self.store.save(rid, state='HOLD', action='HOLD', reason='unknown_cluster')
        if not self.execute:
            init = init_decision(e)
            details = dict(stage='CKPT_INIT', exit_code=e['exit_code'], failure_class=init['failure_class']) if init else {}
            if decision.get('reason'):
                details['reason'] = decision['reason']
            return self.store.save(rid, state='OBSERVED', action=action, **details)
        if (state == 'RECEIVED' and e.get('job_id') and e.get('generation') is not None
                and decision.get('reason') not in ('job_identity_unresolved', 'node_identity_unresolved')):
            fence = self.store.fencing_record(e['job_id'])
            if (fence.get('generation') == e['generation']
                    and fence.get('rejected_generation') == e['generation']):
                return self.store.save(rid, state='IGNORED', action='NONE',
                                       reason='execution_already_rejected')
        if (state == 'RECEIVED' and e.get('job_id')
                and (action in RELOCATION_ACTIONS or (is_straggler(e) and e.get('node') and e.get('generation')))):
            placement = self.store.placement(e['job_id'])
            if placement.get('user_stop_generation') == e.get('generation'):
                return self.store.save(rid,state='IGNORED',action='NONE',reason='user_stopped_execution')
        if state == 'RECEIVED':
            from recovery.init_wait import block_classifier_restart
            blocked = block_classifier_restart(self.store, e, action)
            if blocked:
                return self.store.save(rid, state='HOLD', action='HOLD',
                                       failure_class='INIT_NON_TRANSIENT_FAILURE',
                                       reason='restart blocked by non-transient init failure',
                                       related_event_id=blocked['event']['event_id'])
        from recovery.reclassification import reconcile
        revised = reconcile(self.store, record, action)
        if revised is not None:
            return revised
        init = init_decision(e)
        # Explicit, scoped operator recheck after correcting non-transient S3/config
        # failures. Original event/detail remain immutable. Identity checks still run.
        if (init and record.get('hold_configuration_retry') is True
                and init['failure_class'] in ('INIT_NON_TRANSIENT_FAILURE', 'CONFIG_MISMATCH', 'REGISTRATION_MISSING')):
            init = dict(init, action='RETRY_GROUP', reason='operator verified configuration correction')
            action = 'RETRY_GROUP'
        if init and state == 'RECEIVED':
            fence = self.store.fencing_record(e['job_id'])
            context = dict(stage='CKPT_INIT', exit_code=e['exit_code'],
                           failure_class=init['failure_class'],
                           retry_count=int(fence['retry_count']) if 'retry_count' in fence else None)
            record = self.store.save(rid, **context)
            own_replay = (e['exit_code'] in (4, 7) or fence.get('init_failure_stop')) and fence.get('recovery_id') == rid
            if fence and not own_replay and int(fence.get('generation', 0)) != e['generation']:
                return self.store.save(rid, state='STALE', action='NONE', reason='stale init generation')
            if init['action'] == 'HOLD':
                from recovery.init_failure import stop_required
                if stop_required(e):
                    from recovery.init_stop import hold
                    return hold(self, record, init)
                return self.store.save(rid, state='HOLD', action='HOLD', reason=init['reason'])
            if (e['exit_code'] in (4, 7) or record.get('hold_configuration_retry') is True) and not own_replay:
                placement = self.store.placement(e['job_id'])
                from recovery.init_failure import verified_identity
                if not verified_identity(e, fence, placement):
                    return self.store.save(rid, state='HOLD', action='HOLD',
                                           failure_class='INIT_IDENTITY_UNVERIFIED',
                                           reason='verified current init JobSet identity required')
            if e['exit_code'] == 7 and not own_replay:
                failed = e['checkpoint']
                expected_gen = fence.get('recovery_resume_gen') if fence.get('recovery_id') else fence.get('approved_gen')
                expected_step = fence.get('recovery_resume_step') if fence.get('recovery_id') else fence.get('approved_step')
                if failed != {'generation': expected_gen, 'step': expected_step}:
                    return self.store.save(rid, state='HOLD', action='HOLD', reason='failed checkpoint does not match verified restore baseline')
                self.store.block_checkpoint(e)
                record = self.store.save(rid, blocked_checkpoint=failed, reason=init['reason'])
        if is_straggler(e):
            if monitoring_hold and state == 'RECEIVED':
                return record
            record = self.freeze_straggler_criterion(record, e)
            reason = self.straggler_hold_reason(e, self.straggler_criterion(record))
            if reason:
                return self.store.save(rid, state='HOLD', action='HOLD', reason=reason)
            action = 'QUARANTINE_AND_RETRY'
        if action == 'NEEDS_CONFIG_FIX':
            reason = decision.get('reason', action)
            outcome = self.store.mark_execution_rejected(e, reason)
            if outcome in ('stale_generation', 'recovery_already_started', 'execution_identity_mismatch'):
                return self.store.save(rid, state='STALE' if outcome == 'stale_generation' else 'IGNORED',
                    action='NONE', reason='stale rejected execution' if outcome == 'stale_generation'
                    else ('rejection_after_recovery_claim' if outcome == 'recovery_already_started'
                          else 'rejection_execution_identity_mismatch'))
            return self.store.save(rid, state='REJECTED', action=action, reason=reason,
                rejected_execution_done=True, rejected_execution_outcome=outcome)
        if action in ('HOLD', 'NONE'):
            terminal = {'HOLD':'HOLD', 'NEEDS_CONFIG_FIX':'REJECTED', 'NONE':'IGNORED'}[action]
            return self.store.save(rid, state=terminal, action=action, reason=decision.get('reason', action))
        if monitoring_hold and state == 'RECEIVED':
            return record  # Pending input survives monitoring outage without changing authority.
        if not e.get('job_id') or e.get('generation') is None:
            return self.store.save(rid, state='HOLD', action=action, reason='job identity unresolved')
        fence = self.store.fencing_record(e['job_id'])
        if (fence.get('generation') == e['generation']
                and fence.get('rejected_generation') == e['generation']):
            return self.store.save(rid, state='IGNORED', action='NONE',
                                   reason='execution_already_rejected')
        if state == 'RECEIVED':
            # The existing workflow may already own this entire old training group.
            # Resolve that before per-node input preparation can create another HOLD.
            from recovery.event_disposition import LINKED, disposition
            closed = disposition(self.store, record)
            if closed and closed['reason'] == LINKED:
                return self.store.save(rid, **closed)
        # Inside Runner's retry/deadline budget, including held stop-progress polling.
        lost = self.refresh_relocation_inputs(record)
        if lost is not None:
            return lost
        if action == 'RETRY_GROUP' and native_node_restart(e) and state in ('RECEIVED', 'CLAIMED', 'FENCED'):
            prepare = getattr(getattr(self.executor, 'inputs', None), 'prepare_native_restart', None)
            if callable(prepare):
                try:
                    prepare(e)
                except RecoveryBlocked as exc:
                    return self.store.save(rid, state='HOLD', action='HOLD', reason=str(exc))
        # For node migrations, verify the old placement and freeze exclusions BEFORE
        # Store.claim may advance the fencing generation. Replays reuse the snapshot.
        if action == 'QUARANTINE_AND_RETRY' and state in ('RECEIVED', 'CLAIMED', 'FENCED'):
            inputs = getattr(self.executor, 'inputs', None)
            prepare = getattr(inputs, 'prepare_failed_nodes', None)
            if callable(prepare):
                try:
                    prepare(e)
                except RecoveryBlocked as exc:
                    return self.store.save(rid, state='HOLD', action='HOLD', reason=str(exc),
                                           retry_count=self.store.fencing_record(e['job_id']).get('retry_count'))
        try:
            job = self.store.claim(e)
        except ExecutionRejected:
            return self.store.save(rid, state='IGNORED', action='NONE',
                                   reason='execution_already_rejected')
        except RetryLimitReached as exc:
            return self.store.save(rid, state='HOLD', action='HOLD', reason=str(exc),
                                   retry_count=self.store.fencing_record(e['job_id']).get('retry_count'))
        except RecoveryBlocked as exc:
            from recovery.event_disposition import LOCK_REASON, disposition
            if str(exc) == LOCK_REASON:
                closed = disposition(self.store, record)
                if closed:
                    return self.store.save(rid, **closed)
            return self.store.save(rid, state='HOLD', action='HOLD', reason=str(exc),
                                   retry_count=self.store.fencing_record(e['job_id']).get('retry_count'))
        if job is None:
            from recovery.event_disposition import disposition
            closed = disposition(self.store, record)
            if closed:
                return self.store.save(rid, **closed)
            return self.store.save(rid, state='STALE')
        record = self.store.save(rid, recovery_action=action,
                                 routing_reason=record.get('routing_reason') or (decision.get('reason', 'classifier_recommendation')
                                     if state == 'RECEIVED' else 'preserved_existing_recovery'),
                                 retry_count=job.get('retry_count'),
                                 **{key:job[key] for key in ('stop_wait_started_at', 'stop_wait_deadline') if key in job})
        if job.get('checkpoint_warning'):
            record = self.store.save(rid, checkpoint_warning=job['checkpoint_warning'])
        if job.get('claim_pending'):
            return self.store.save(rid, state='CLAIMED', action=action, stage='CLAIMED')
        generation = int(job['generation'])
        if state in ('RECEIVED', 'CLAIMED', 'FENCED'):
            try:
                name = self.executor.submit(e, RELOCATION_ACTIONS[action])
            except RecoveryBlocked as exc:
                # The fencing generation may already be advanced. Preserve ownership
                # and stop retrying rather than rolling back or repeatedly submitting.
                return self.store.save(rid, state='HOLD', action='HOLD', reason=str(exc),
                                       generation=generation, retry_count=job.get('retry_count'))
            return self.store.save(rid, state='REQUESTED', action=action, stage='GENERATION_ADVANCED',
                                   generation=generation, relocation_request=name)
        if state not in ('REQUESTED', 'SUBMITTED', 'RESUMING'):
            raise ValueError('unknown recovery state')
        fencing = self.store.fencing_record(e['job_id'])
        if fencing.get('recovery_id') != rid or int(fencing.get('generation', 0)) != generation:
            return self.cancel_relocation(record)
        phase = fencing.get('recovery_phase')
        if record.get('waiting_phase') != phase:
            record = self.store.save(rid, waiting_phase=phase, stage=phase)
        if phase in ('GENERATION_ADVANCED', 'OLD_RUN_STOPPED'):
            return record
        if phase not in ('NEW_RUN_SUBMITTED', 'RESUMING'):
            return self.store.save(rid, state='HOLD', action='HOLD', reason='unexpected fencing phase')
        target = fencing.get('owner')
        if target not in ('eks-a', 'eks-b', 'eks-c'):
            return record
        # ADR-38: dispatcher may place node recovery in another healthy cluster.
        # Cluster evacuation must still leave the failed source cluster.
        if action == 'FENCE_AND_EVACUATE' and target == e['cluster']:
            return self.store.save(rid, state='HOLD', action='HOLD', reason='new owner violates relocation action')
        if phase == 'NEW_RUN_SUBMITTED':
            self.store.resuming(e, generation)
        # Completion uses training progress independent of checkpoint publication.
        placement = self.store.placement(e['job_id'])
        verdict, reason = assess(placement, fencing, job, rid, generation, target, action,
                                 e.get('node') if target == e['cluster'] else None,
                                 int(self.clock()), self.evidence_policy)
        if verdict == 'failed':
            return self.store.save(rid, state='HOLD', stage='RESUMING', stopped_stage='RESUMING',
                                   action='HOLD', reason=reason)
        if verdict != 'ready':
            return self.store.save(rid, state='RESUMING', stage='RESUMING', reason=reason)
        return self.store.save(rid, state='RECOVERED', stage='COMPLETED', action=action, reason=reason,
                               generation=generation, target_cluster=target, active_nodes=placement['active_nodes'],
                               evidence_jobset_uid=fencing['new_jobset_uid'],
                               evidence_progress_id=placement['progress']['event_id'],
                               evidence_placement_id=placement['placement_evidence']['event_id'],
                               evidence_completed_step=placement['progress']['completed_step'])


