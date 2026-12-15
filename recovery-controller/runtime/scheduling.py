"""Keep historical HOLD I/O behind fresh faults, active recoveries and explicit stops."""
import hashlib
import json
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


def vpn_resume_wait(record, by_id, now):
    """A fresh linked normalization needs repeated stability polls, not a new proof."""
    if (not record.get('vpn_stop_pending') or not record.get('vpn_stop_requested')
            or record.get('explicit_cancel_request') or record.get('relocation_cancelled') is not None):
        return False
    normalization = by_id.get(record.get('vpn_recovery_event_id'))
    original = by_id.get(record.get('vpn_latest_down_event_id'), record)
    if not normalization:
        return False
    from recovery.vpn_hold import recovered
    return recovered(normalization['event'], original['event'], now)


class Schedule:
    def __init__(self):
        self.held_next, self.held_served, self.delivery_served, self.budget_served = {}, {}, {}, {}
        self.held_job_served = {}
        self.held_evidence = {}

    def operations(self, records, jobs, now, execute):
        by_id = {r['event']['event_id']:r for r in records}
        live = {r['event']['event_id'] for r in records}
        for cache in (self.held_next,self.held_served,self.delivery_served,self.budget_served,self.held_evidence):
            for rid in set(cache)-live:
                cache.pop(rid,None)
        job_keys = {self.job_key(r) for r in records}
        for key in set(self.held_job_served) - job_keys:
            self.held_job_served.pop(key, None)
        fast, background, recovery_waits, refreshed = [], [], [], []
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
            # Hints only change priority; the runner still verifies authority.
            fingerprint = self.evidence_key(record, job)
            previous = self.held_evidence.setdefault(rid, fingerprint)
            changed = fingerprint != previous
            if (now < int(record.get('hold_poll_next_at',0))
                    or now < int(record.get('vpn_poll_next_at',0)) or not recheckable(record,now)):
                continue  # Never bypass persisted API backoff.
            requested = approval(record,now)
            if not changed and not requested and now < self.held_next.get(rid,0):
                continue
            pair = (record,None)
            if record.get('relocation_request') or vpn_resume_wait(record, by_id, now):
                recovery_waits.append(pair)
            elif changed or requested:
                refreshed.append(pair)
            else:
                background.append(pair)
        fast.sort(key=lambda pair:(pair[0],int(pair[1].get('created_at',0)),pair[1]['event']['event_id']))
        def fairness(pair):
            record = pair[0]
            return (self.held_job_served.get(self.job_key(record),-1),
                    self.held_served.get(record['event']['event_id'],-1),
                    record['event']['event_id'])

        recovery_waits.sort(key=fairness)
        preferred = min(recovery_waits,key=lambda p:(0 if approval(p[0],now) else 1,
            0 if self.evidence_key(p[0],jobs.get(p[0]['event'].get('job_id'),{})) != self.held_evidence[p[0]['event']['event_id']] else 1,
            *fairness(p)),default=None)
        # One preferred proof/approval and one fair RR slot; a stream of fresh
        # proofs must not starve a different RR whose proof is still pending.
        recovery_selected = ([preferred] + [p for p in recovery_waits if p is not preferred][:1]) if preferred else []
        refreshed.sort(key=lambda p:(0 if approval(p[0],now) else 1,*fairness(p)))
        background.sort(key=fairness)
        selected = [(r,None) for _,r in fast]
        # Separate bounded lanes prevent old HOLDs delaying active RR evidence.
        # A history slot remains available even under continuous urgent arrivals.
        for record,reason in recovery_selected + refreshed[:1] + background[:1]:
            rid=record['event']['event_id'];self.held_served[rid]=now
            self.held_job_served[self.job_key(record)] = now
            self.held_evidence[rid] = self.evidence_key(record,jobs.get(record['event'].get('job_id'),{}))
            self.held_next[rid]=now+(5 if record.get('relocation_request') or vpn_resume_wait(record,by_id,now) else 30)
            selected.append((record,reason))
        return selected

    @staticmethod
    def evidence_key(record, job):
        # Cached scan rows only; no extra per-HOLD API calls or state writes.
        fields = ('progress','placement_evidence','pending_recovery_placement',
                  'initial_jobset_identity','placement_generation','jobset_uid',
                  'cluster','active_nodes','jobset_uri','jobset_sha256','gpu_count')
        proof = {key:job[key] for key in fields if key in job}
        for key in ('hold_recheck_request','straggler_recheck_source','vpn_recovery_event_id'):
            if key in record:proof[key]=record[key]
        return hashlib.sha256(json.dumps(proof,sort_keys=True,default=str).encode()).hexdigest()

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
