"""Durable operation budgets, stage deadlines and independent result outbox."""
import json
import copy
from datetime import datetime, timezone
from urllib.error import HTTPError

DEFAULTS = dict(max_recovery_attempts=3, api_attempts=3, claim_timeout_seconds=300,
                stop_timeout_seconds=900, submit_timeout_seconds=900,
                resume_timeout_seconds=1800, kafka_backoff_seconds=5,
                kafka_max_backoff_seconds=300, job_failed_wait_seconds=300, init_failed_wait_seconds=300)


class Runner:
    def __init__(self, store, workflow, producer, topic, policy=None):
        self.store, self.workflow, self.producer, self.topic = store, workflow, producer, topic
        self.policy = dict(DEFAULTS, **(policy or {}))

    def hold(self, record, reason, **details):
        print(json.dumps(dict(component='recovery', event_id=record['event']['event_id'],
                              state='HOLD', reason=reason, **details)), flush=True)
        return self.store.save(record['event']['event_id'], state='HOLD', action='HOLD', reason=reason,
                               stopped_stage=record.get('waiting_phase', record.get('budget_stage', record['state'])),
                               **details)

    def lost_authority(self, record, reason='recovery authority changed'):
        """HOLD and withdraw relocator's new JobSet (ADR-50 devoops/recovery-cancel)."""
        held = self.hold(record, reason)
        request = getattr(self.workflow, 'request_cancel', None)
        return request(held, reason) if request else held

    def poll_held(self, record, now, monitoring_hold):
        # A pending cancel is retried first: a missed one would leave relocator's
        # new JobSet running without fencing authority.
        retry = getattr(self.workflow, 'retry_cancel', None)
        if retry and record.get('relocation_cancelled') is False:
            record = retry(record, now)
        # Polling is read-only and continues after HOLD. Failed reads back off;
        # they neither release HOLD nor reset an execution/API retry budget.
        if record.get('hold_recheck_retired') or monitoring_hold or now < int(record.get('hold_poll_next_at', 0)):
            return record
        inspect = getattr(self.workflow, 'held_relocation_progress', None)
        if inspect is None:
            return record
        rid = record['event']['event_id']
        try:
            from recovery.legacy_init_hold import refresh as refresh_legacy_init
            record, progress = refresh_legacy_init(self.workflow, record, now)
            if record.get('hold_recheck_retired'):
                return record
            if not progress:
                from recovery.init_stop import enforce
                record = enforce(self.workflow, record)
                from recovery.init_cleanup import reconcile as cleanup
                record = cleanup(self.workflow, record)
                progress = inspect(record)
            if not progress:
                from recovery.hold_recheck import inspect as recheck
                progress = recheck(self.workflow, record, now)
        except Exception as exc:
            failures = int(record.get('hold_poll_errors', 0)) + 1
            delay = min(300, 5 * 2 ** min(failures - 1, 6))
            return self.store.save(rid, hold_poll_errors=failures, hold_poll_error=type(exc).__name__,
                                   hold_poll_next_at=now + delay)
        if not progress:
            return record  # Scheduler owns noop cooldown; persist only errors or real transitions.
        resume = getattr(self.store, 'resume_hold', None)
        save = (lambda **values: resume(record, **values)) if resume else (lambda **values: self.store.save(rid, **values))
        pending = copy.deepcopy(record.get('pending_results', []))
        if not record.get('published'):
            snapshot = copy.deepcopy(record)
            snapshot.pop('pending_results', None)
            pending.append(snapshot)
        closed = progress.get('disposition')
        if closed:
            return save(**closed, pending_results=pending, published=False, publish_attempts=0,
                        publish_next_at=0, result_occurred_at=None,
                        result_sequence=int(record.get('result_sequence', 0)) + 1)
        replacement = progress.get('replacement_recovery_id')
        if progress.get('placement_conflict') or replacement:
            # Preserve an unpublished HOLD result before recording the new decision.
            common = dict(pending_results=pending, published=False, publish_attempts=0, publish_next_at=0,
                          result_occurred_at=None, result_sequence=int(record.get('result_sequence', 0)) + 1)
            if replacement:
                return save(state='IGNORED', action='NONE', reason=progress['replacement_reason'],
                            related_event_id=replacement, **common)
            from integrations.relocation_inputs import PLACEMENT_MISMATCH
            return save(reason=PLACEMENT_MISMATCH, hold_reason_code='old_placement_mismatch', **common)
        phase = progress['phase']
        budget = ('OLD_RUN_STOPPED' if phase == 'OLD_RUN_STOPPED' else
                  phase if phase in ('RECEIVED', 'CLAIMED') else 'RESUME')
        audit = list(record.get('hold_resume_history', []))
        audit.append(dict(recovery_id=rid, generation=progress['generation'],
                          prior_reason=record.get('reason'), observed_phase=phase,
                          observed_at=now, checked_by='recovery-controller',
                          basis=progress.get('basis', 'relocator-owned fencing phase'),
                          source_event_id=progress.get('straggler_source_id'),
                          approval=record.get('hold_recheck_request') if progress.get('basis', '').startswith('operator') else None))
        return save(state=progress.get('state', 'REQUESTED'), action=progress['action'],
                               hold_recheck_consumed=(record.get('hold_recheck_request') or {}).get('id'),
                               hold_configuration_retry=progress.get('configuration_retry', False),
                               straggler_recheck_consumed=progress.get('straggler_source_id', record.get('straggler_recheck_consumed')),
                               reason='continuing same recovery after verified HOLD resolution',
                               stage=phase, waiting_phase=phase, stopped_stage=None,
                               budget_stage=budget, stage_started_at=now, api_attempts=0,
                               hold_resume_history=audit, hold_poll_errors=0, hold_poll_next_at=0,
                               pending_results=pending, published=False, publish_attempts=0,
                               publish_next_at=0, result_occurred_at=None,
                               result_sequence=int(record.get('result_sequence', 0)) + 1)

    def operation(self, record, now, monitoring_hold):
        tracer = getattr(self.workflow, 'tracer', None)
        if tracer is None:
            return self._operation(record, now, monitoring_hold)
        names = {'RECEIVED': 'decide', 'CLAIMED': 'recovery.claim',
                 'REQUESTED': 'recovery.stop', 'SUBMITTED': 'recovery.resume',
                 'RESUMING': 'recovery.resume', 'RECOVERED': 'recovery.finalize', 'HOLD': 'recovery.hold'}
        with tracer.span(names.get(record['state'], 'recovery.reconcile'), record['event']) as span:
            result = self._operation(record, now, monitoring_hold)
            span['result'] = result
            # Unchanged successful polling emits nothing; phase changes and errors do.
            span['emit'] = any(result.get(k) != record.get(k) for k in
                               ('state', 'stage', 'waiting_phase', 'last_api_error', 'finalized'))
            return result

    def _operation(self, record, now, monitoring_hold):
        from recovery.workflow import TERMINAL
        rid = record['event']['event_id']
        from recovery.cancellation import LIFECYCLE, receive, apply, apply_fencing_stop
        if record['event'].get('lifecycle_type') in LIFECYCLE:
            return receive(self, record, now)
        # Scan snapshots can be older than a just-persisted explicit stop intent.
        record = self.store.get(rid)
        cancelled = apply(self, record, now)
        if cancelled is None and (record['state'] not in TERMINAL or record.get('relocation_request')):
            # An unavailable fencing read must also block advancement and finalization.
            held = record['state'] == 'HOLD'
            retry_at = 'hold_poll_next_at' if held else 'user_stop_read_next_at'
            if now >= int(record.get(retry_at, 0)):
                try:
                    cancelled = apply_fencing_stop(self, record, now)
                except (TimeoutError, ConnectionError, OSError) as exc:
                    errors_key = 'hold_poll_errors' if held else 'user_stop_read_errors'
                    failures = int(record.get(errors_key, 0)) + 1
                    return self.store.save(rid, **{errors_key: failures, retry_at: now + min(300, 5 * 2 ** min(failures - 1, 6)),
                                                  'user_stop_read_error': type(exc).__name__})
            elif not held:
                return record
        if cancelled is not None:
            return cancelled
        if now < int(record.get('resume_failure_next_at', 0)):
            return record
        if (getattr(self.workflow, 'execute', False) and not monitoring_hold
                and now >= int(record.get('hold_poll_next_at', 0))
                and now >= int(record.get('resume_failure_next_at', 0))):
            from recovery.resume_failure import reconcile as resume_failure
            try:
                failure = resume_failure(self, record)
            except Exception as exc:
                errors = int(record.get('resume_failure_errors', 0)) + 1
                return self.store.save(rid, resume_failure_errors=errors,
                    resume_failure_next_at=now + min(300, 5 * 2 ** min(errors - 1, 6)),
                    resume_failure_error=type(exc).__name__)
            if failure is not None:
                return failure
        if not monitoring_hold:
            from recovery.vpn_hold import reconcile as vpn_reconcile
            vpn = vpn_reconcile(self.workflow, record, now)
            if vpn is not None:
                record = vpn
                if record['state'] in ('HOLD', 'IGNORED', 'RECEIVED'):
                    return record
        if record['event'].get('lifecycle_type') == 'job.failed':
            from recovery.job_failed import FAILURE_HOLDS
            if record['state']=='HOLD' and record.get('reason') in FAILURE_HOLDS:
                return self.poll_held(record, now, monitoring_hold)
            from recovery.job_failed import reconcile
            return reconcile(self, record, now)
        if record['event'].get('component') == 'ckpt-init':
            from recovery.init_wait import before_init
            waiting = before_init(self, record, now)
            if waiting is not None:
                return waiting
            record = self.store.get(rid)
        if (not getattr(self.workflow, 'execute', True) and
                (record.get('relocation_request') or record['state'] in ('CLAIMED', 'FENCED', 'REQUESTED', 'SUBMITTED', 'RESUMING'))):
            return record  # Mode changes pause autonomous recovery, never imply cancellation.
        if getattr(self.workflow, 'execute', False) and not monitoring_hold and record['state'] == 'RECEIVED':
            from recovery.straggler_recheck import reconcile as straggler_reconcile
            # Link reads never grant authority. Retry an unavailable scan with durable
            # backoff instead of treating an incomplete lookup as no existing HOLD.
            if now < int(record.get('straggler_link_next_at', 0)):
                return record
            try:
                linked = straggler_reconcile(self, record, now)
            except Exception as exc:
                errors = int(record.get('straggler_link_errors', 0)) + 1
                return self.store.save(rid, straggler_link_errors=errors, straggler_link_error=type(exc).__name__,
                                       straggler_link_next_at=now + min(300, 5 * 2 ** min(errors - 1, 6)))
            if linked is not None:
                return linked
        if record['state'] == 'HOLD':
            record = self.poll_held(record, now, monitoring_hold)
        finish = record['state'] == 'RECOVERED'
        if finish and record.get('finalized'):
            return record
        if record['state'] in TERMINAL and not finish and record['state'] != 'REVIEW':
            return record
        if monitoring_hold and record['state'] == 'RECEIVED':
            return record
        stage = 'FINALIZE' if finish else record.get('waiting_phase', record['state'])
        resume_stages = ('NEW_RUN_SUBMITTED', 'SUBMITTED', 'RESUMING', 'RESUME')
        if stage in resume_stages:
            stage = 'RESUME'
            if record.get('budget_stage') in resume_stages:
                record = self.store.save(rid, budget_stage='RESUME')
        if record.get('budget_stage') != stage:
            record = self.store.save(rid, budget_stage=stage, stage_started_at=now, api_attempts=0)
        limits = {'RECEIVED':'claim', 'CLAIMED':'claim', 'GENERATION_ADVANCED':'stop',
                  'OLD_RUN_STOPPED':'submit', 'NEW_RUN_SUBMITTED':'resume', 'RESUMING':'resume',
                  'REQUESTED':'stop', 'SUBMITTED':'resume', 'RESUME':'resume', 'FINALIZE':'claim'}
        timeout = self.policy[limits.get(stage, 'claim') + '_timeout_seconds']
        deadline = int(record['stage_started_at']) + timeout
        waiting_for_stop = stage in ('REQUESTED', 'GENERATION_ADVANCED')
        if not waiting_for_stop and now >= deadline:
            if stage == 'RESUME' and record['state'] == 'RESUMING' and record.get('reason'):
                return self.hold(record, 'stage deadline exceeded: RESUME', resume_wait_reason=record['reason'])
            return self.hold(record, 'stage deadline exceeded: ' + stage)
        attempts = int(record.get('api_attempts', 0))
        if attempts >= self.policy['api_attempts']:
            return self.hold(record, 'API attempt budget exhausted: ' + stage)
        # Persist intent BEFORE any external operation. Crashes conservatively consume an attempt.
        record = self.store.save(rid, api_attempts=attempts + 1)
        try:
            if waiting_for_stop:
                from recovery.evidence import whole
                fence = self.store.fencing_record(record['event']['job_id'])
                if fence.get('recovery_id') != rid or fence.get('generation') != record.get('generation'):
                    return self.lost_authority(record)
                if fence.get('recovery_phase') not in ('OLD_RUN_STOPPED', 'NEW_RUN_SUBMITTED', 'RESUMING'):
                    if any(key in source for source in (fence, record)
                           for key in ('stop_wait_started_at', 'stop_wait_deadline')):
                        start = fence.get('stop_wait_started_at')
                        end = fence.get('stop_wait_deadline')
                        if not whole(start) or not whole(end) or start < 0 or end <= start:
                            return self.hold(record, 'invalid shared stop wait deadline')
                        deadline = int(end)
                    if now >= deadline:
                        return self.hold(record, 'stage deadline exceeded: ' + stage)
            if finish:
                self.store.finish(record)
                result = self.store.save(rid, finalized=True)
            else:
                result = self.workflow.tick(record, monitoring_hold=monitoring_hold)
        except Exception as exc:
            code = getattr(exc, 'response', {}).get('Error', {}).get('Code', '')
            transient = ((isinstance(exc, (TimeoutError, ConnectionError, OSError)) and not isinstance(exc, HTTPError))
                         or type(exc).__name__ in ('EndpointConnectionError', 'ReadTimeoutError', 'ConnectTimeoutError')
                         or code in ('ConditionalCheckFailedException', 'ThrottlingException',
                                     'ProvisionedThroughputExceededException', 'RequestLimitExceeded',
                                     'InternalServerError', 'ServiceUnavailable')
                         or getattr(exc, 'code', 0) in (408, 409, 429, 500, 502, 503, 504))
            if not transient or attempts + 1 >= self.policy['api_attempts']:
                from recovery.operation_error import capture
                return self.hold(record, ('API attempt budget exhausted: ' if transient else 'operation error: ')
                                 + stage + ' (' + type(exc).__name__ + ')',
                                 operation_error=capture(exc, stage, now))
            return self.store.save(rid, last_api_error=type(exc).__name__)
        # Successful status polling is not an error retry and does not slide the deadline.
        changes = dict(api_attempts=0)
        if (result.get('state') == 'RESUMING' or result.get('waiting_phase') in resume_stages) and stage != 'RESUME':
            changes.update(budget_stage='RESUME', stage_started_at=now)
        return self.store.save(rid, **changes)

    def deliver(self, record, now):
        from integrations.rejected_jobset import deliver as deliver_rejection
        record = deliver_rejection(self, record, now)
        rid = record['event']['event_id']
        pending = copy.deepcopy(record.get('pending_results', []))
        for index in range(len(pending)):
            if pending[index].get('published'):
                continue
            def persist(**values):
                pending[index].update(values)
                if 'job_failed_event_id' in record and 'job_failed_event_id' not in pending[index]:
                    pending[index]['job_failed_event_id'] = record['job_failed_event_id']
                self.store.save(rid, pending_results=pending)
                return copy.deepcopy(pending[index])
            self._deliver_result(pending[index], now, persist)
        # HOLD is already decided: Kafka delivery must not wait for optional correlation.
        if record['state'] in ('REJECTED', 'RECOVERED') and not record.get('published'):
            from recovery.job_failed import result_record
            record = result_record(self, record, now)
            if record is None:
                return
        self._deliver_result(record, now, lambda **values: self.store.save(rid, **values))

    def _deliver_result(self, record, now, persist):
        from recovery.workflow import TERMINAL
        if record['state'] not in TERMINAL or record.get('published'):
            return
        if record['state'] == 'RECOVERED' and not record.get('finalized'):
            return
        if now < int(record.get('publish_next_at', 0)):
            return
        rid = record['event']['event_id']
        attempt = int(record.get('publish_attempts', 0)) + 1
        delay = min(self.policy['kafka_max_backoff_seconds'],
                    self.policy['kafka_backoff_seconds'] * 2 ** min(attempt - 1, 20))
        # Keep durable outbox even if delivery succeeds but its acknowledgement is lost.
        record = persist(publish_attempts=attempt, publish_next_at=now + delay,
                                 result_occurred_at=record.get('result_occurred_at') or
                                 datetime.fromtimestamp(now, timezone.utc).isoformat().replace('+00:00', 'Z'))
        errors = []
        suffix = ':result' + (':' + str(int(record['result_sequence'])) if record.get('result_sequence') else '')
        payload = dict(event_id=rid + suffix, job_id=record['event'].get('job_id'),
                       state=record['state'], generation=(int(record.get('generation', record['event'].get('generation')))
                           if record.get('generation', record['event'].get('generation')) is not None else None),
                       action=record.get('action'), reason=record.get('reason'),
                       checkpoint_warning=record.get('checkpoint_warning'),
                       stage=record.get('stopped_stage', record.get('stage', record.get('waiting_phase', record.get('budget_stage', record['state'])))),
                       retry_count=int(record['retry_count']) if record.get('retry_count') is not None else None,
                       exit_code=int(record['exit_code']) if record.get('exit_code') is not None else None, failure_class=record.get('failure_class'))
        for key in ('related_event_id', 'related_hold_reason'):
            if record.get(key) is not None:
                payload[key] = record[key]
        if isinstance(record.get('criteria'), dict) and record['criteria']:
            payload['criteria'] = dict(record['criteria'])  # ADR-55: criterion actually used per flag
        if record.get('related_hold_event_ids'):
            payload['related_hold_event_ids'] = sorted(record['related_hold_event_ids'])
        if record['state'] in ('HOLD', 'REVIEW'):
            from recovery.hold_reason import hold_reason_code
            payload['reason_code'] = hold_reason_code(record.get('reason'))
            from recovery.hold_diagnostic import kafka_fields
            payload.update(kafka_fields(record))
        # fault.held is the classifier's input; recovery.held is this controller's decision.
        # Keep legacy flat result fields while adding the collector's event envelope.
        from recovery.job_failed import is_fault
        links = {}
        if is_fault(record['event']):
            links = dict(fault_event_id=rid, job_failed_event_id=record.get('job_failed_event_id'))
        elif record['event'].get('lifecycle_type') == 'job.failed':
            links = dict(fault_event_id=None, job_failed_event_id=rid)
        envelope = dict(payload, schema_version=1,
                        type='recovery.held' if record['state'] in ('HOLD', 'REVIEW') else 'recovery.decided',
                        occurred_at=record['result_occurred_at'], source='recovery-controller',
                        cluster=record['event'].get('cluster'), node=record['event'].get('node'),
                        payload=dict(payload, recovery_id=rid,
                                     source_event_id=rid,
                                     dedup_key=record['event'].get('dedup_key'), **links))
        try:
            self.producer.produce(self.topic, key=payload['job_id'], value=json.dumps(envelope),
                                  on_delivery=lambda err, msg: errors.append(err))
            if self.producer.flush(10) or not errors or errors[0]:
                raise RuntimeError('result delivery unconfirmed')
        except Exception as exc:
            persist(publish_error=type(exc).__name__)
            return
        persist(published=True)

