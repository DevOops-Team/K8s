"""Keep historical HOLD I/O behind fresh faults, active recoveries and explicit stops."""
from recovery.evidence import whole
from recovery.workflow import TERMINAL
from recovery.hold_recheck import INIT_IDENTITY_HOLDS, METADATA, PLACEMENT_HOLDS, approval, relocation_barrier
from recovery.straggler_recheck import CAPACITY_HOLDS, fresh_source
from recovery.site_guard import HOLDS as SITE_HOLDS


def retirement_reason(record, job):
    if (record.get('state') != 'HOLD' or record.get('relocation_cancelled') is False
            or record.get('explicit_cancel_request')):
        return None
    generation = record.get('generation', record['event'].get('generation'))
    if not whole(generation):
        return None
    # A submission/stop barrier still needs to be projected/ACKed, even if an
    # external observer says the JobSet finished. Do not strand the second ACK.
    if record.get('relocation_request') and record.get('waiting_phase', record.get('budget_stage')) not in (
            'NEW_RUN_SUBMITTED', 'RESUMING', 'RESUME'):
        return None
    terminal = job.get('terminal_execution') or {}
    if (terminal.get('generation') == generation and terminal.get('jobset_uid')
            and terminal.get('type') in ('job.completed','job.cancelled')):
        return terminal['type']
    if job.get('user_stop_generation') == generation and job.get('user_stop_jobset_uid'):
        return 'user_stop_confirmed'
    return None


def recheckable(record, now):
    from recovery.vpn_hold import legacy_hold
    if legacy_hold(record):
        return True  # History-only closure is allowed after execution retirement.
    if record.get('hold_recheck_retired'):
        return False
    from recovery.legacy_init_hold import eligible
    if eligible(record):
        return True
    from recovery.vpn_hold import legacy_hold
    if record.get('vpn_stop_pending') or legacy_hold(record):
        return True
    if record.get('init_stop_requested') and record.get('init_cleanup_state') != 'STOP_CONFIRMED':
        return True
    from recovery.hold_correlation import linked_init
    if record.get('init_stop_pending') or (record.get('event') and linked_init(record) and not record.get('init_stop_requested')):
        return True
    reason = record.get('reason', '')
    from recovery.event_disposition import LOCK_REASON
    if (reason == LOCK_REASON and not record.get('relocation_request')
            and record.get('relocation_cancelled') is None
            and not record.get('explicit_cancel_request')):
        return True  # Re-run existing evidence-based linking; never claim a new recovery here.
    from recovery.job_failed import FAILURE_HOLDS
    if reason in FAILURE_HOLDS and record['event'].get('lifecycle_type')=='job.failed':
        return True
    if reason in SITE_HOLDS and not record.get('relocation_request'):
        return True
    if approval(record, now) or (reason in CAPACITY_HOLDS and fresh_source(record, now)):
        return True
    if reason in (METADATA | PLACEMENT_HOLDS | INIT_IDENTITY_HOLDS) and not record.get('relocation_request'):
        return True
    if record.get('relocation_request'):
        if reason.startswith('trusted restore/training failure:'):
            return False
        return (relocation_barrier(record) is not None
                or reason.startswith(('stage deadline exceeded:', 'API attempt budget exhausted:')))
    return False


def delivery_due(record, now):
    def due(item):
        return (item.get('state') in TERMINAL and not item.get('published')
                and not (item.get('state') == 'RECOVERED' and not item.get('finalized'))
                and now >= int(item.get('publish_next_at',0)))
    return due(record) or any(due(p) for p in record.get('pending_results', []))


class Schedule:
    def __init__(self):
        self.held_next, self.held_served, self.delivery_served, self.budget_served = {}, {}, {}, {}
        self.held_job_served = {}

    def operations(self, records, jobs, now, execute):
        live = {r['event']['event_id'] for r in records}
        for cache in (self.held_next,self.held_served,self.delivery_served,self.budget_served):
            for rid in set(cache)-live:
                cache.pop(rid,None)
        job_keys = {self.job_key(r) for r in records}
        for key in set(self.held_job_served) - job_keys:
            self.held_job_served.pop(key, None)
        fast, background = [], []
        for record in records:
            rid, state = record['event']['event_id'], record['state']
            request = record.get('explicit_cancel_request')
            pending_cancel = (record.get('relocation_cancelled') is False
                              and record.get('relocation_cancel_reason') != 'observe_mode_cancel')
            explicit = isinstance(request,dict) and (record.get('explicit_cancel_applied') != request.get('id')
                or (pending_cancel and now >= int(record.get('relocation_cancel_next_at',0))))
            if explicit or (pending_cancel and now >= int(record.get('relocation_cancel_next_at',0))):
                fast.append((0,record));continue
            if state == 'RECEIVED':
                fast.append((1,record));continue
            if state not in TERMINAL or (state == 'RECOVERED' and not record.get('finalized')):
                fast.append((2,record));continue
            if state != 'HOLD' or not execute:
                continue
            from recovery.vpn_hold import legacy_hold
            historical_vpn = legacy_hold(record) and record.get('hold_recheck_retired')
            if record.get('hold_recheck_retired') and not historical_vpn:
                continue
            job = jobs.get(record['event'].get('job_id'),{})
            reason = None if historical_vpn else retirement_reason(record,job)
            if reason:
                background.append((record,reason));continue
            if (now >= max(int(record.get('hold_poll_next_at',0)),self.held_next.get(rid,0))
                    and recheckable(record,now)):
                background.append((record,None))
        fast.sort(key=lambda pair:(pair[0],int(pair[1].get('created_at',0)),pair[1]['event']['event_id']))
        background.sort(key=lambda pair:(0 if approval(pair[0],now) else 1,
                                          self.held_job_served.get(self.job_key(pair[0]),-1),
                                          self.held_served.get(pair[0]['event']['event_id'],-1),
                                          0 if pair[0].get('relocation_request') else 1,
                                          pair[0]['event']['event_id']))
        selected = [(r,None) for _,r in fast]
        # One background operation per pass prevents 50 old HOLDs monopolizing
        # the serial worker. Cooldown/fairness is local, no noop DynamoDB writes.
        for record,reason in background[:1]:
            rid=record['event']['event_id'];self.held_served[rid]=now
            self.held_job_served[self.job_key(record)] = now
            self.held_next[rid]=now+30
            selected.append((record,reason))
        return selected

    @staticmethod
    def job_key(record):
        event = record['event']
        # Unresolved events must not share a single artificial "unknown job".
        return ('job',event['job_id']) if event.get('job_id') else ('event',event['event_id'])

    def deliveries(self, records, now, changed=(), execute=False):
        from integrations.rejected_jobset import due as rejection_due
        candidates=[r for r in records if delivery_due(r,now) or (execute and rejection_due(r,now))]
        candidates.sort(key=lambda r:(0 if r['event']['event_id'] in changed else 1,
                                      self.delivery_served.get(r['event']['event_id'],-1),
                                      r['event']['event_id']))
        for record in candidates[:1]:
            self.delivery_served[record['event']['event_id']]=now
            yield record

    def budgets(self, records):
        candidates=[r for r in records if r['state']=='RECOVERED' and r.get('finalized') and not r.get('retry_budget_checked')]
        candidates.sort(key=lambda r:(self.budget_served.get(r['event']['event_id'],0),
                                      -int(r.get('created_at',0))))
        for record in candidates[:1]:
            rid=record['event']['event_id'];self.budget_served[rid]=self.budget_served.get(rid,0)+1
            yield record
