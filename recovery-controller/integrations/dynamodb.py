"""DynamoDB durable inbox/job CAS and fencing progress records."""
import json
import math
import os
import time
from datetime import datetime, timezone
from decimal import Decimal
from recovery.evidence import whole


def dynamo_value(value):
    """Return a copy boto3 can store: floats become Decimal, nested maps/lists included (GPU-248).

    Kafka JSON (e.g. classifier confidence) parses to float, which boto3 rejects with TypeError.
    NaN/Infinity cannot be stored and stay invalid input (ValueError, fail closed).
    """
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError('non-finite number in event')
        return Decimal(repr(value))
    if isinstance(value, dict):
        return {k: dynamo_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [dynamo_value(v) for v in value]
    return value


def inbox_record(item):
    """Restore the integer event fields used by the workflow and Kubernetes API."""
    event = item.get('event')
    if not isinstance(event, dict):
        return item
    event = dict(event)
    if isinstance(event.get('generation'), Decimal) and whole(event['generation']):
        event['generation'] = int(event['generation'])
    facts = event.get('straggler_evidence')
    if isinstance(facts, dict):
        facts = dict(facts)
        for key in ('duration_seconds', 'estimated_gain_seconds'):
            if isinstance(facts.get(key), Decimal) and whole(facts[key]):
                facts[key] = int(facts[key])
        event['straggler_evidence'] = facts
    return {**item, 'event': event}


class RecoveryBlocked(ValueError):
    """A decision that needs review, not an endlessly retried write."""


class ExecutionRejected(RecoveryBlocked):
    """This exact execution was refused before any recovery claimed it."""


class RetryLimitReached(RecoveryBlocked):
    pass


class Store:
    def __init__(self, table, fencing_table, max_recovery_attempts=3, stop_timeout_seconds=900, clock=time.time, site_guard=None):
        from recovery.site_guard import policy_config
        self.site_guard = policy_config(site_guard)
        if type(max_recovery_attempts) is not int or max_recovery_attempts < 1:
            raise ValueError("max_recovery_attempts must be a positive integer")
        if type(stop_timeout_seconds) is not int or stop_timeout_seconds < 1:
            raise ValueError('stop_timeout_seconds must be a positive integer')
        self.stop_timeout_seconds, self.clock = stop_timeout_seconds, clock
        self.max_recovery_attempts = max_recovery_attempts
        self.table = table  # Our durable event inbox and placement/template metadata.
        self.fencing = fencing_table  # Hyunsu's table: PK job_id, sole generation/owner authority.
    def attach_straggler_recheck(self, record, source):
        """CAS fresh classifier facts onto an unstarted capacity HOLD; preserve event/digest."""
        names = {'#s':'state', '#r':'reason', '#e':'event', '#g':'generation'}
        values = {':held':'HOLD', ':reason':record['reason'], ':gen':record['event']['generation'],
                  ':source':dynamo_value(source), ':zero':0}
        condition = '#s=:held AND #r=:reason AND #e.#g=:gen AND attribute_not_exists(relocation_request)'
        if 'straggler_recheck_source' in record:
            condition += ' AND straggler_recheck_source=:previous'
            values[':previous'] = record['straggler_recheck_source']
        else:
            condition += ' AND attribute_not_exists(straggler_recheck_source)'
        try:
            result = self.table.update_item(Key={'pk':'event#'+record['event']['event_id']},
                UpdateExpression='SET straggler_recheck_source=:source, hold_poll_next_at=:zero',
                ConditionExpression=condition, ExpressionAttributeNames=names,
                ExpressionAttributeValues=values, ReturnValues='ALL_NEW')
        except Exception as exc:
            if getattr(exc, 'response', {}).get('Error', {}).get('Code') == 'ConditionalCheckFailedException':
                return self.get(record['event']['event_id'])
            raise
        return inbox_record(result['Attributes'])

    def resume_hold(self, record, **values):
        """CAS a recheck result against the exact HOLD/approval inspected by the leader."""
        names = {'#state': 'state', '#reason': 'reason'}
        args = {':held': 'HOLD', ':reason': record.get('reason')}
        condition = '#state=:held AND #reason=:reason'
        fields = ('hold_recheck_request', 'hold_recheck_consumed', 'straggler_recheck_source', 'straggler_recheck_consumed',
                  'explicit_cancel_request', 'relocation_cancelled', 'hold_recheck_retired')
        if record['event'].get('lifecycle_type') == 'job.failed':
            fields += ('relocation_request', 'job_failed_deadline')
        if record.get('vpn_stop_pending'):
            fields += ('vpn_recovery_event_id', 'vpn_latest_down_event_id', 'vpn_stable_since',
                       'vpn_connection_identity', 'vpn_resume_approved')
        for field in fields:
            if field in record:
                name, value = '#' + field, ':' + field
                names[name] = field
                args[value] = record[field]
                condition += ' AND ' + name + '=' + value
            else:
                condition += ' AND attribute_not_exists(' + field + ')'
        assignments = []
        for index, (key, value) in enumerate(values.items()):
            name, marker = '#v' + str(index), ':v' + str(index)
            names[name], args[marker] = key, dynamo_value(value)
            assignments.append(name + '=' + marker)
        try:
            result = self.table.update_item(Key={'pk': 'event#' + record['event']['event_id']},
                UpdateExpression='SET ' + ', '.join(assignments), ConditionExpression=condition,
                ExpressionAttributeNames=names, ExpressionAttributeValues=args, ReturnValues='ALL_NEW')
        except Exception as exc:
            if getattr(exc, 'response', {}).get('Error', {}).get('Code') == 'ConditionalCheckFailedException':
                return self.get(record['event']['event_id'])
            raise
        return inbox_record(result['Attributes'])

    def queue_explicit_cancel(self, record, request):
        """Persist a stop intent on its exact existing RR; the worker owns API delivery."""
        event = record['event']
        try:
            result = self.table.update_item(Key={'pk':'event#'+event['event_id']},
                UpdateExpression='SET explicit_cancel_request=:request',
                ConditionExpression='attribute_exists(pk) AND #event.#job=:job AND #event.#gen=:gen '
                                    'AND relocation_request=:rr AND attribute_not_exists(explicit_cancel_request)',
                ExpressionAttributeNames={'#event':'event','#job':'job_id','#gen':'generation'},
                ExpressionAttributeValues={':request':dynamo_value(request),':job':event['job_id'],
                                           ':gen':event['generation'],':rr':record['relocation_request']},
                ReturnValues='ALL_NEW')
        except Exception as exc:
            if getattr(exc,'response',{}).get('Error',{}).get('Code') == 'ConditionalCheckFailedException':
                current = self.get(event['event_id'])
                if current.get('explicit_cancel_request'):
                    return current
            raise
        return inbox_record(result['Attributes'])

    def remember_user_stop(self, event):
        """Keep a verified stopped generation from being resurrected by a late fault."""
        self.table.update_item(Key={'pk':'job#'+event['job_id']},
            UpdateExpression='SET user_stop_generation=:gen, user_stop_jobset_uid=:uid, user_stop_event_id=:id',
            ConditionExpression='attribute_exists(pk) AND placement_generation=:gen AND jobset_uid=:uid',
            ExpressionAttributeValues={':gen':event['generation'],':uid':event['jobset_uid'],':id':event['event_id']})

    def record_terminal_execution(self, job_id, generation, jobset_uid, event_id, kind, *, unplaced_only=False):
        """Only an already registered matching execution can become terminal."""
        initial = '(initial_jobset_identity.#generation=:gen AND initial_jobset_identity.jobset_uid=:uid)'
        condition = (f'{initial} AND (attribute_not_exists(placement_generation) OR placement_generation<:gen)'
                     if unplaced_only else f'((placement_generation=:gen AND jobset_uid=:uid) OR {initial})')
        try:
            self.table.update_item(Key={'pk':'job#'+job_id},
                UpdateExpression='SET terminal_execution=:terminal',
                ConditionExpression='attribute_exists(pk) AND ' + condition,
                ExpressionAttributeNames={'#generation':'generation'},
                ExpressionAttributeValues={':gen':generation,':uid':jobset_uid,
                    ':terminal':dict(generation=generation,jobset_uid=jobset_uid,event_id=event_id,type=kind)})
        except Exception as exc:
            if getattr(exc,'response',{}).get('Error',{}).get('Code') == 'ConditionalCheckFailedException':
                return False
            raise
        return True

    def accept(self, event, digest):
        key = 'event#' + event['event_id']
        try:
            self.table.put_item(Item=dict(pk=key, kind='event', event=dynamo_value(event), digest=digest,
                                          state='RECEIVED', created_at=int(self.clock()), published=False),
                                ConditionExpression='attribute_not_exists(pk)')
        except Exception as exc:
            if getattr(exc, 'response', {}).get('Error', {}).get('Code') != 'ConditionalCheckFailedException':
                raise
            old = self.get(event['event_id'])
            if old.get('digest') != digest:
                from runtime.tracing import business_event
                if dynamo_value(business_event(old['event'])) != dynamo_value(business_event(event)):
                    raise ValueError('event_id reused with different content') from exc
                # Older inbox digests included traceparent. Keep the first record/context immutable.


    def get(self, rid):
        return inbox_record(self.table.get_item(Key={'pk':'event#'+rid}, ConsistentRead=True)['Item'])

    def link_job_failure(self, fault, failure):
        fault_key, failure_key = ('event#' + r['event']['event_id'] for r in (fault, failure))
        table = self.table.name
        try:
            # The DynamoDB resource client serializes native attribute values.
            self.table.meta.client.transact_write_items(TransactItems=[
                {'Update': dict(TableName=table, Key={'pk': fault_key},
                    UpdateExpression='SET job_failed_event_id = :id, job_failed_received_at = :received, '
                                     'job_failed_deadline = :deadline',
                    ConditionExpression='attribute_exists(pk) AND attribute_not_exists(job_failed_event_id) '
                                        'AND published = :false AND '
                                        '(attribute_not_exists(result_occurred_at) OR attribute_type(result_occurred_at, :null))',
                    ExpressionAttributeValues={':id': failure['event']['event_id'],
                        ':received': failure['created_at'], ':deadline': failure['job_failed_deadline'],
                        ':false': False, ':null': 'NULL'})},
                {'Update': dict(TableName=table, Key={'pk': failure_key},
                    UpdateExpression='SET kind = :receipt, #state = :linked, related_event_id = :id',
                    ConditionExpression='kind = :event AND #state = :received',
                    ExpressionAttributeNames={'#state': 'state'},
                    ExpressionAttributeValues={':receipt': 'job_failed_receipt', ':linked': 'LINKED',
                        ':id': fault['event']['event_id'], ':event': 'event', ':received': 'RECEIVED'})},
            ])
        except Exception as exc:
            response = getattr(exc, 'response', {})
            reasons = {reason.get('Code') for reason in response.get('CancellationReasons', [])}
            if (response.get('Error', {}).get('Code') == 'TransactionCanceledException'
                    and 'ConditionalCheckFailed' in reasons and reasons <= {'ConditionalCheckFailed', 'None', None}):
                return False
            raise
        return True

    def save(self, rid, *, expected_state=None, **values):
        condition = {}
        history_entry = None
        if values.get('state') == 'HOLD':
            from recovery.hold_reason import hold_reason_code
            values['hold_reason_code'] = hold_reason_code(values.get('reason'))
            from recovery.hold_diagnostic import snapshot
            current = self.get(rid)
            if current['state'] != 'HOLD' and expected_state is None:
                correlated = self.correlate_hold(current, values)
                if correlated is not None:
                    return correlated
            if current['state'] != 'HOLD':
                history_entry = snapshot(current, values, int(self.clock()))
                values['hold_diagnostic'] = history_entry
            # Serialize the snapshot with the transition it describes.
            condition = {'ConditionExpression': 'attribute_exists(pk) AND #prior_state = :prior_state'}
        if expected_state is not None:
            condition = {'ConditionExpression': 'attribute_exists(pk) AND #prior_state = :prior_state'}
        values['updated_at'] = int(time.time())
        names = {'#'+str(i):k for i,k in enumerate(values)}
        vals = {':'+str(i):v for i,v in enumerate(values.values())}
        if condition:
            names['#prior_state'] = 'state'
            vals[':prior_state'] = expected_state if expected_state is not None else current['state']
        updates = [f'#{i} = :{i}' for i in range(len(values))]
        history_seed = []
        if history_entry is not None:
            prior = current.get('hold_diagnostic')
            if isinstance(prior, dict):
                history_seed = [prior]
            vals.update({':history_seed': history_seed, ':history_entry': [history_entry]})
            updates.append('hold_history = list_append(if_not_exists(hold_history, :history_seed), :history_entry)')
        state = values.get('state')
        count_transition = state in ('HOLD', 'REJECTED')
        previous = self.table.update_item(Key={'pk':'event#'+rid},
            UpdateExpression='SET '+', '.join(updates),
            ExpressionAttributeNames=names, ExpressionAttributeValues=vals,
            ReturnValues='ALL_OLD' if count_transition else 'ALL_NEW', **condition)['Attributes']
        if count_transition:
            if history_entry is not None:
                values['hold_history'] = previous.get('hold_history', history_seed) + [history_entry]
            if previous.get('state') != state:
                from runtime.metrics import record_hold, record_rejected
                record = record_hold if state == 'HOLD' else record_rejected
                record(previous['event'].get('job_id'), values.get('reason'))
                print(json.dumps(dict(component='recovery-transition', event_id=rid,
                    job_id=previous['event'].get('job_id'), previous_state=previous.get('state'), state=state,
                    reason_code=values.get('hold_reason_code'),
                    failure_class=values.get('failure_class', previous.get('failure_class')))), flush=True)
            return inbox_record({**previous, **values})
        return inbox_record(previous)

    def correlate_hold(self, current, values):
        """Persist one incident owner; atomically link related evidence without a HOLD transition.

        The anchor also serializes two arrivals before either has saved HOLD. A
        follower stays RECEIVED until the durable owner has finished its decision.
        No new fencing authority or recovery request is created here.
        """
        from recovery.hold_correlation import group_key, related, open_hold
        key = group_key(current, values)
        if key is None:
            return None
        rid = current['event']['event_id']
        anchor = self.table.get_item(Key={'pk': key}, ConsistentRead=True).get('Item')
        owner = None
        if anchor:
            owner = self.table.get_item(Key={'pk': 'event#' + anchor['event_id']},
                                        ConsistentRead=True).get('Item')
            if anchor['event_id'] == rid:
                return None
            if (owner and owner.get('state') == 'RECEIVED'
                    and not owner.get('hold_configuration_retry') and not owner.get('relocation_request')):
                return current  # The first HOLD transition may still be in flight.
            if owner and open_hold(owner):
                if not related(current, owner):
                    return None
            else:
                owner = None
        else:
            # Adopt an unresolved pre-upgrade HOLD once; subsequent signals use
            # the point-read anchor, not a full inbox scan on every HOLD poll.
            candidates = [r for r in self.records()
                          if r['event']['event_id'] != rid and related(current, r)]
            if len(candidates) > 1:
                return None  # Ambiguous legacy incidents must not be silently merged.
            if candidates:
                owner = min(candidates, key=lambda r: (r.get('created_at', 0), r['event']['event_id']))
        owner_id = owner['event']['event_id'] if owner else rid
        if not anchor or anchor['event_id'] != owner_id:
            condition = {'ConditionExpression': 'attribute_not_exists(pk)'}
            if anchor:
                condition = dict(ConditionExpression='event_id = :old',
                                 ExpressionAttributeValues={':old': anchor['event_id']})
            try:
                self.table.put_item(Item=dict(pk=key, kind='hold-group', event_id=owner_id), **condition)
            except Exception as exc:
                if not self._conditional_failed(exc):
                    raise
                return current  # Another arrival won; reread it on the next pass.
        if owner is None:
            return None
        linked = dict(values, state='IGNORED', action='NONE', reason='related_hold_evidence',
                      related_event_id=owner_id, related_hold_reason=values.get('reason'),
                      updated_at=int(self.clock()))
        linked.pop('hold_reason_code', None)
        names = {'#' + str(i): k for i, k in enumerate(linked)}
        attrs = {':' + str(i): dynamo_value(v) for i, v in enumerate(linked.values())}
        names['#state'] = 'state'
        attrs[':prior'] = current['state']
        parent_values = {':hold': 'HOLD', ':false': False, ':ids': {rid}}
        parent_condition = ('#state = :hold AND attribute_not_exists(relocation_request) AND '
                            '(attribute_not_exists(hold_configuration_retry) OR hold_configuration_retry = :false) AND '
                            '(attribute_not_exists(hold_recheck_retired) OR hold_recheck_retired = :false)')
        if 'updated_at' in owner:
            parent_condition += ' AND updated_at = :updated'
            parent_values[':updated'] = owner['updated_at']
        parent_names = {'#state': 'state'}
        parent_update = 'ADD related_hold_event_ids :ids'
        from recovery.hold_correlation import family
        if family(current['event']) == 'init':
            parent_values[':init'] = dynamo_value(current['event'])
            from recovery.hold_correlation import canonical_init_hold
            changes = canonical_init_hold(dict(owner, related_init_failure=current['event']))
            assignments = ['related_init_failure = :init']
            for i, (field, value) in enumerate(changes.items()):
                name, marker = '#primary'+str(i), ':primary'+str(i)
                parent_names[name] = field
                parent_values[marker] = dynamo_value(value)
                assignments.append(name+' = '+marker)
            parent_update = 'SET '+', '.join(assignments)+' '+parent_update
        try:
            self.table.meta.client.transact_write_items(TransactItems=[
                {'Update': dict(TableName=self.table.name, Key={'pk': 'event#' + owner_id},
                    UpdateExpression=parent_update,
                    ConditionExpression=parent_condition,
                    ExpressionAttributeNames=parent_names, ExpressionAttributeValues=parent_values)},
                {'Update': dict(TableName=self.table.name, Key={'pk': 'event#' + rid},
                    UpdateExpression='SET ' + ', '.join(f'#{i} = :{i}' for i in range(len(linked))),
                    ConditionExpression='#state = :prior',
                    ExpressionAttributeNames=names, ExpressionAttributeValues=attrs)}])
        except Exception as exc:
            error = getattr(exc, 'response', {})
            cancelled = (error.get('Error', {}).get('Code') == 'TransactionCanceledException'
                         and any(r.get('Code') == 'ConditionalCheckFailed'
                                 for r in error.get('CancellationReasons', []))
                         and all(r.get('Code') in ('None', 'ConditionalCheckFailed')
                                 for r in error.get('CancellationReasons', [])))
            if not self._conditional_failed(exc) and not cancelled:
                raise
            return self.get(rid)  # Owner resumed/changed: reconcile again, never force a link.
        return self.get(rid)

    def freeze_stop_evidence(self, event, proof):
        """Immutable acceptance audit. Only the controller can write this attribute."""
        from integrations.stop_evidence import canonical
        encoded = canonical(proof).decode()
        try:
            self.table.update_item(Key={'pk': 'event#' + event['event_id']},
                UpdateExpression='SET verified_stop_evidence = :proof',
                ConditionExpression='attribute_exists(pk) AND #event.job_id = :job '
                                    'AND #event.generation = :old '
                                    'AND (attribute_not_exists(verified_stop_evidence) OR verified_stop_evidence = :proof)',
                ExpressionAttributeNames={'#event': 'event'},
                ExpressionAttributeValues={':proof': encoded, ':job': event['job_id'], ':old': event['generation']})
        except Exception as exc:
            if getattr(exc, 'response', {}).get('Error', {}).get('Code') == 'ConditionalCheckFailedException':
                raise RecoveryBlocked('stop proof acceptance conflicted') from exc
            raise
        return proof

    def snapshot_excluded_nodes(self, event, calculate):
        """Freeze moveToSpare exclusions in the durable event inbox before RR creation.

        Conditional write protects retries/leader failover; the winning snapshot
        is returned even if a concurrent worker observed additional faults.
        """
        rid = event['event_id']
        existing = self.get(rid)
        if 'exclude_nodes_snapshot' in existing:
            return self._validate_excluded_nodes_snapshot(event, existing['exclude_nodes_snapshot'])
        proposed = self._validate_excluded_nodes_snapshot(event, calculate())
        try:
            self.table.update_item(
                Key={'pk': 'event#' + rid},
                UpdateExpression='SET exclude_nodes_snapshot = :nodes',
                ConditionExpression='attribute_exists(pk) AND attribute_not_exists(exclude_nodes_snapshot)',
                ExpressionAttributeValues={':nodes': proposed})
            return proposed
        except Exception as exc:
            if not self._conditional_failed(exc):
                raise
        return self._validate_excluded_nodes_snapshot(
            event, self.get(rid).get('exclude_nodes_snapshot'))

    @staticmethod
    def _validate_excluded_nodes_snapshot(event, nodes):
        if (not isinstance(nodes, list) or not nodes
                or any(not isinstance(node, str) or not node.strip() for node in nodes)
                or len(set(nodes)) != len(nodes) or nodes != sorted(nodes)
                or event.get('node') not in nodes):
            raise RecoveryBlocked('invalid durable excluded-nodes snapshot')
        return list(nodes)

    def context(self, event, recovering=False):
        item = self.table.get_item(Key={'pk':'job#'+event['job_id']}, ConsistentRead=True).get('Item')
        if not item:
            raise RecoveryBlocked('registered recovery job metadata missing')
        if item.get('registration_conflict'):
            raise RecoveryBlocked('conflicting job.submitted original registration')
        if not recovering:
            if item.get('cluster') != event['cluster']:
                return None
            # A trainer log can identify the first exit without identifying a faulty node.
            diagnostic_node = (event.get('source') == 'pod'
                               and event.get('suggested_action') == 'restart_in_place')
            node = event.get('node')
            if not diagnostic_node and node is not None and node not in item.get('active_nodes', []):
                return None
        if not 1 <= int(item.get('gpu_count',0)) <= 4:
            raise RecoveryBlocked('GPU count must be 1..4')
        uri=item.get('jobset_uri','')
        digest=item.get('jobset_sha256','')
        import re
        if not uri.startswith('s3://') or not re.fullmatch('[a-f0-9]{64}',digest):
            raise RecoveryBlocked('submitted jobset.json URI and sha256 are required')
        return item

    def block_checkpoint(self, event):
        failed = event['checkpoint']
        key = f"checkpoint#{event['job_id']}#{failed['generation']}#{failed['step']}"
        # Idempotent across different Pod events and response loss; never mutate approvals.
        self.table.update_item(Key={'pk': key},
            UpdateExpression='SET #kind = :kind, blocked = :blocked, job_id = :job, '
                             'checkpoint_generation = :gen, checkpoint_step = :step, '
                             'first_event_id = if_not_exists(first_event_id, :event)',
            ExpressionAttributeNames={'#kind': 'kind'},
            ExpressionAttributeValues={':kind': 'checkpoint_block', ':blocked': True,
                ':job': event['job_id'], ':gen': failed['generation'], ':step': failed['step'],
                ':event': event['event_id']})

    def require_usable_checkpoint(self, job_id, generation, step):
        if generation is None:
            return
        key = f"checkpoint#{job_id}#{int(generation)}#{int(step)}"
        item = self.table.get_item(Key={'pk': key}, ConsistentRead=True).get('Item', {})
        if item.get('blocked'):
            raise RecoveryBlocked('selected checkpoint quarantined after ckpt-init code 7')

    def checkpoint_blocked(self, job_id, generation, step):
        key = f"checkpoint#{job_id}#{int(generation)}#{int(step)}"
        item = self.table.get_item(Key={'pk': key}, ConsistentRead=True).get('Item', {})
        return item.get('blocked') is True

    @staticmethod
    def require_restart_policy(metadata, resume_gen):
        if resume_gen is None and metadata.get('allow_restart_from_scratch', True) is not True:
            raise RecoveryBlocked('no usable checkpoint; restart from scratch is disabled')

    def select_checkpoint(self, job_id, current):
        """A blocked approved baseline falls back once; never treats transport errors as corruption."""
        generation, step = current.get('approved_gen'), current.get('approved_step')
        if generation is None:
            return None, 0, 'NO_APPROVED_CHECKPOINT_RESTART_FROM_SCRATCH', False
        if not self.checkpoint_blocked(job_id, generation, step):
            return generation, int(step), None, False
        previous_gen, previous_step = current.get('prev_approved_gen'), current.get('prev_approved_step')
        valid = (not isinstance(previous_gen, bool) and isinstance(previous_gen, (int, Decimal))
                 and previous_gen == int(previous_gen) and 1 <= previous_gen <= generation
                 and not isinstance(previous_step, bool) and isinstance(previous_step, (int, Decimal))
                 and previous_step == int(previous_step) and 0 <= previous_step < step)
        if valid and not self.checkpoint_blocked(job_id, previous_gen, previous_step):
            return previous_gen, int(previous_step), 'PREVIOUS_APPROVED_CHECKPOINT', True
        return None, 0, 'CHECKPOINTS_UNUSABLE_RESTART_FROM_SCRATCH', True

    @staticmethod
    def checkpoint_snapshot_condition(current, values):
        conditions = []
        for name in ('approved_gen', 'approved_step', 'prev_approved_gen', 'prev_approved_step'):
            if name in current:
                values[':' + name] = current[name]
                conditions.append(name + ' = :' + name)
            else:
                conditions.append('attribute_not_exists(' + name + ')')
        return ' AND '.join(conditions)

    def reset_retry_budget(self, job_id, current, interval):
        """Use only the current recovered generation's durable checkpoint approval."""
        generation = current.get('generation')
        baseline = current.get('recovery_resume_step')
        approved = current.get('approved_step')
        if (not whole(interval) or interval < 1 or not whole(generation)
                or current.get('recovery_phase') != 'COMPLETED'
                or current.get('recovery_id') is not None
                or current.get('approved_gen') != generation
                or not whole(baseline) or baseline < 0 or not whole(approved)
                or approved < baseline + interval
                or not whole(current.get('retry_count')) or current['retry_count'] < 1
                or current.get('retry_reset_generation') == generation):
            return current
        try:
            result = self.fencing.update_item(Key={'job_id': job_id},
                UpdateExpression=('SET retry_count = :zero, retry_reset_generation = :gen, '
                                  'recovery_attempts_total = if_not_exists(recovery_attempts_total, :count)'),
                ConditionExpression=('generation = :gen AND approved_gen = :gen AND approved_step >= :threshold '
                                     'AND recovery_resume_step = :baseline AND recovery_phase = :completed '
                                     'AND attribute_not_exists(recovery_id) AND retry_count = :count '
                                     'AND (attribute_not_exists(retry_reset_generation) OR retry_reset_generation < :gen)'),
                ExpressionAttributeValues={':zero': 0, ':gen': generation, ':threshold': baseline + interval,
                    ':baseline': baseline, ':completed': 'COMPLETED', ':count': current['retry_count']},
                ReturnValues='ALL_NEW')
        except Exception as exc:
            if not self._conditional_failed(exc):
                raise
            return self.fencing_record(job_id)
        return result['Attributes']

    def reconcile_retry_budget(self, record):
        """Revisit finalized jobs until their current generation earns a reset."""
        event = record['event']
        job_id, generation = event['job_id'], record['generation']
        current = self.fencing_record(job_id)
        if current.get('generation') == generation:
            interval = self.placement(job_id).get('checkpoint_every_steps')
            current = self.reset_retry_budget(job_id, current, interval)
        if (current.get('retry_reset_generation') == generation
                or whole(current.get('generation')) and current['generation'] > generation):
            self.save(event['event_id'], retry_budget_checked=True)

    @staticmethod
    def require_execution_not_rejected(event, current):
        if (current.get('generation') == event.get('generation')
                and current.get('rejected_generation') == event.get('generation')):
            raise ExecutionRejected('execution_already_rejected')

    def mark_execution_rejected(self, event, reason):
        """Serialize refusal with claim on the same fencing item.

        Write authority first, inbox/audit second. A crash between the writes
        remains fail-closed; replay preserves the first refusal marker.
        """
        job, generation = event.get('job_id'), event.get('generation')
        if not job or not whole(generation) or generation < 1:
            return 'unbound_identity'
        generation = int(generation)
        for attempt in range(2):
            current = self.fencing_record(job)
            if not current:
                raise RecoveryBlocked('rejection_fencing_record_missing')
            if current.get('generation') != generation:
                return 'stale_generation'
            if current.get('rejected_generation') == generation:
                return 'already_recorded'
            if current.get('owner') not in (None, event.get('cluster')):
                return 'execution_identity_mismatch'
            # A parent recovery from an older generation may still track this
            # new run. Only a claim from this execution wins over refusal.
            previous = current.get('recovery_from_gen')
            if current.get('recovery_id') and (not whole(previous) or previous >= generation):
                return 'recovery_already_started'
            try:
                self.fencing.update_item(Key={'job_id': job},
                    UpdateExpression=('SET rejected_generation = :generation, rejected_event_id = :event, '
                                      'rejected_reason = :reason, rejected_at = :now'),
                    ConditionExpression=('generation = :generation '
                        'AND (attribute_not_exists(#owner) OR #owner = :cluster) '
                        'AND (attribute_not_exists(recovery_id) OR recovery_from_gen < :generation) '
                        'AND (attribute_not_exists(rejected_generation) OR rejected_generation <> :generation)'),
                    ExpressionAttributeNames={'#owner': 'owner'},
                    ExpressionAttributeValues={':generation': generation, ':event': event['event_id'],
                        ':reason': str(reason)[:1024], ':now': int(self.clock()), ':cluster': event['cluster']})
                return 'recorded'
            except Exception as exc:
                conditional = getattr(exc, 'response', {}).get('Error', {}).get('Code') == 'ConditionalCheckFailedException'
                if not conditional or attempt:
                    raise
        raise AssertionError('unreachable')

    def release_stopped_claim(self, event):
        """Release a never-advanced claim so a later manual restart can proceed."""
        self.fencing.update_item(Key={'job_id': event['job_id']},
            UpdateExpression='REMOVE recovery_id, recovery_from_gen, recovery_to_gen, recovery_phase',
            ConditionExpression=('generation = :gen AND user_stop_requested_generation = :gen '
                                 'AND recovery_id = :rid AND recovery_phase = :claimed'),
            ExpressionAttributeValues={':gen': event['generation'], ':rid': event['event_id'], ':claimed': 'CLAIMED'})

    def authorize_recovery_submission(self, event):
        """Serialize the first submission ACK with the Backend's stop write."""
        old = event['generation']
        try:
            self.fencing.update_item(
                Key={'job_id': event['job_id']},
                UpdateExpression='SET recovery_submission_authorized = :rid',
                ConditionExpression=('recovery_id = :rid AND generation = :next AND recovery_from_gen = :old '
                                     'AND recovery_to_gen = :next AND recovery_phase IN (:stopped, :submitted, :resuming) '
                                     'AND (attribute_not_exists(user_stop_requested_generation) '
                                     'OR user_stop_requested_generation <> :next)'),
                ExpressionAttributeValues={':rid': event['event_id'], ':old': old, ':next': old + 1,
                                           ':stopped': 'OLD_RUN_STOPPED', ':submitted': 'NEW_RUN_SUBMITTED',
                                           ':resuming': 'RESUMING'})
        except Exception as exc:
            if self._conditional_failed(exc):
                return False
            raise
        return True

    def update_execution_fence(self, event, **request):
        try:
            return self.fencing.update_item(**request)
        except Exception as exc:
            if getattr(exc, 'response', {}).get('Error', {}).get('Code') == 'ConditionalCheckFailedException':
                self.require_execution_not_rejected(event, self.fencing_record(event['job_id']))
            raise

    def stop_init_execution(self, event):
        """Revoke the verified failed generation once, without submitting a new run.

        This is a STOP request, never proof of process/Pod termination. Preserve
        checkpoints and retry budget; explicit repair approval is needed to retry.
        """
        from recovery.init_failure import stop_required, decision, verified_identity
        if not stop_required(event) or decision(event)['failure_class'] not in (
                'INIT_NON_TRANSIENT_FAILURE', 'CONFIG_MISMATCH'):
            raise RecoveryBlocked('identified permanent init failure required')
        return self._stop_execution_for_hold(event, 'init_failure_stop')

    def stop_vpn_execution(self, event):
        from recovery.vpn_hold import down
        current = self.fencing_record(event['job_id'])
        marker = current.get('vpn_failure_stop') or {}
        replay = (marker.get('event_id') == event['event_id'] and marker.get('jobset_uid') == event.get('jobset_uid')
                  and current.get('generation') == event['generation'] + 1)
        if not replay and not down(event, self.clock()):
            raise RecoveryBlocked('fresh confirmed VPN down evidence required')
        return self._stop_execution_for_hold(event, 'vpn_failure_stop')

    def _stop_execution_for_hold(self, event, marker_field):
        from recovery.init_failure import verified_identity
        if marker_field not in ('init_failure_stop', 'vpn_failure_stop'):
            raise ValueError('unsupported stop marker')
        old, rid = event['generation'], event['event_id']
        for attempt in range(2):
            current = self.fencing_record(event['job_id'])
            marker = current.get(marker_field) or {}
            if (marker.get('from_generation') == old and marker.get('jobset_uid') == event['jobset_uid']
                    and marker.get('cluster') == event['cluster'] and current.get('generation') == old + 1):
                if marker_field == 'vpn_failure_stop' and marker.get('event_id') != rid:
                    raise RecoveryBlocked('another VPN incident holds execution authority')
                return dict(generation=old + 1, stop_event_id=marker['event_id'])
            if marker_field == 'vpn_failure_stop' and (current.get('owner') != event['cluster']
                    or current.get('rejected_generation') == old):
                raise RecoveryBlocked('VPN execution owner/rejection prevents stop')
            if not verified_identity(event, current, self.placement(event['job_id'])):
                raise RecoveryBlocked('verified current init JobSet identity required')
            previous = current.get('recovery_id')
            if previous and not (current.get('recovery_from_gen', old) < old
                    and current.get('recovery_phase') in ('NEW_RUN_SUBMITTED', 'RESUMING')
                    and current.get('new_jobset_uid') == event['jobset_uid']):
                raise RecoveryBlocked('another recovery holds job lock')
            values = {':old': old, ':new': old + 1, ':rid': rid, ':source': event['cluster'],
                      ':phase': 'GENERATION_ADVANCED', ':now': int(self.clock()),
                      ':deadline': int(self.clock()) + self.stop_timeout_seconds,
                      ':resume_gen': current.get('approved_gen'), ':resume': current.get('approved_step', 0),
                      ':marker': dict(event_id=rid, from_generation=old, jobset_uid=event['jobset_uid'],
                                      cluster=event['cluster'], requested_at=int(self.clock()))}
            lock = 'attribute_not_exists(recovery_id)'
            if previous:
                values.update({':previous': previous, ':previous_phase': current['recovery_phase'],
                               ':uid': current['new_jobset_uid']})
                lock = 'recovery_id = :previous AND recovery_phase = :previous_phase AND new_jobset_uid = :uid'
            # Identity may change between validation and the write: include its
            # authoritative fencing fields in this CAS. Placement UID is checked
            # above; a competing claim changes recovery_id on this same item.
            owner = 'attribute_not_exists(#owner)'
            if 'owner' in current:
                owner = '#owner = :source'
            else:
                values.pop(':source')
            stop_fields = 'stop_wait_started_at = :now, stop_wait_deadline = :deadline '
            remove_fields = '#owner, new_jobset_uid, init_failure_resume_authorized, vpn_resume_authorized'
            if marker_field == 'vpn_failure_stop':
                # No RR exists during VPN HOLD. Start its immutable stop window
                # only at the first authorized post-restoration submission.
                stop_fields = ''
                values.pop(':deadline')
                remove_fields += ', stop_wait_started_at, stop_wait_deadline'
            try:
                self.fencing.update_item(Key={'job_id': event['job_id']},
                    UpdateExpression=('SET generation = :new, recovery_id = :rid, recovery_from_gen = :old, '
                        'recovery_to_gen = :new, recovery_phase = :phase, recovery_updated_at = :now, '
                        'recovery_resume_gen = :resume_gen, recovery_resume_step = :resume, '
                        f'{marker_field} = :marker' + (', ' + stop_fields if stop_fields else ' ')
                        + 'REMOVE ' + remove_fields),
                    ConditionExpression=('generation = :old AND (attribute_not_exists(user_stop_requested_generation) '
                                         'OR user_stop_requested_generation <> :old) AND (' + owner + ') AND (' + lock + ')'),
                    ExpressionAttributeNames={'#owner': 'owner'}, ExpressionAttributeValues=values)
                return dict(generation=old + 1, stop_event_id=rid)
            except Exception as exc:
                if not self._conditional_failed(exc) or attempt:
                    raise
        raise AssertionError('unreachable')

    def prepare_init_cleanup_request(self, event):
        """Start a new immutable RR stop window, not the earlier STOP-request clock.

        Called only after the deterministic RR name returned NotFound. Persist
        before POST so response loss never extends the deadline on a retry.
        """
        for attempt in range(2):
            current = self.fencing_record(event['job_id'])
            marker = current.get('init_failure_stop') or {}
            rid, old = event['event_id'], event['generation']
            if (current.get('recovery_id') != rid or current.get('generation') != old + 1
                    or current.get('recovery_from_gen') != old or current.get('recovery_to_gen') != old + 1
                    or marker.get('event_id') != rid or marker.get('from_generation') != old
                    or marker.get('jobset_uid') != event.get('jobset_uid') or marker.get('cluster') != event['cluster']):
                raise RecoveryBlocked('init cleanup request identity mismatch')
            if current.get('recovery_phase') != 'GENERATION_ADVANCED':
                raise RecoveryBlocked('init cleanup request requires unconfirmed old-run stop')
            if current.get('init_cleanup_rr_request_id') == rid:
                return  # Same unsubmitted/response-lost request: never renew it.
            started = int(self.clock())
            try:
                self.fencing.update_item(Key={'job_id': event['job_id']},
                    UpdateExpression=('SET init_cleanup_rr_request_id = :rid, '
                        'stop_wait_started_at = :started, stop_wait_deadline = :deadline'),
                    ConditionExpression=('generation = :new AND recovery_id = :rid '
                        'AND recovery_from_gen = :old AND recovery_to_gen = :new '
                        'AND recovery_phase = :phase AND init_failure_stop = :marker AND attribute_not_exists(#owner) '
                        'AND (attribute_not_exists(init_cleanup_rr_request_id) OR init_cleanup_rr_request_id <> :rid)'),
                    ExpressionAttributeNames={'#owner': 'owner'},
                    ExpressionAttributeValues={':new': old + 1, ':old': old, ':rid': rid,
                        ':phase': 'GENERATION_ADVANCED', ':marker': marker,
                        ':started': started, ':deadline': started + self.stop_timeout_seconds})
                return
            except Exception as exc:
                if not self._conditional_failed(exc) or attempt:
                    raise

    def authorize_vpn_stop_retry(self, event, current):
        marker = current.get('vpn_failure_stop') or {}
        if not marker or marker.get('event_id') != current.get('recovery_id') or current.get('vpn_resume_authorized') is True:
            return current
        record = self.get(event['event_id'])
        if (record.get('vpn_resume_approved') is not True or not record.get('vpn_recovery_event_id')
                or marker.get('event_id') != event['event_id']
                or marker.get('from_generation') != event['generation']
                or marker.get('cluster') != event['cluster']):
            raise RecoveryBlocked('VPN restart requires linked recovery and verified worker connectivity')
        if current.get('recovery_resume_gen') is None:
            raise RecoveryBlocked('VPN restart requires an approved checkpoint')
        if int(current.get('retry_count', 0)) >= self.max_recovery_attempts:
            raise RetryLimitReached(f'automatic recovery limit reached ({self.max_recovery_attempts})')
        self.fencing.update_item(Key={'job_id': event['job_id']},
            UpdateExpression=('SET vpn_resume_authorized = :yes, '
                'retry_count = if_not_exists(retry_count, :zero) + :one, '
                'recovery_attempts_total = if_not_exists(recovery_attempts_total, :count) + :one, '
                'stop_wait_started_at = :started, stop_wait_deadline = :deadline'),
            ConditionExpression=('generation = :new AND recovery_id = :rid AND recovery_phase = :phase '
                'AND vpn_failure_stop = :marker AND attribute_not_exists(vpn_resume_authorized) '
                'AND attribute_not_exists(#owner) '
                'AND (attribute_not_exists(retry_count) OR retry_count < :limit)'),
            ExpressionAttributeNames={'#owner': 'owner'},
            ExpressionAttributeValues={':yes': True, ':zero': 0, ':one': 1,
                ':count': current.get('retry_count', 0), ':new': event['generation'] + 1,
                ':rid': event['event_id'], ':phase': 'GENERATION_ADVANCED',
                ':marker': marker, ':limit': self.max_recovery_attempts,
                ':started': int(self.clock()), ':deadline': int(self.clock()) + self.stop_timeout_seconds})
        return self.fencing_record(event['job_id'])

    def authorize_init_stop_retry(self, event, current):
        """Consume one retry only after the existing scoped repair approval."""
        marker = current.get('init_failure_stop') or {}
        if not marker or marker.get('event_id') != current.get('recovery_id') or current.get('init_failure_resume_authorized') is True:
            return current
        record = self.get(event['event_id'])
        if (marker.get('event_id') != event['event_id'] or marker.get('from_generation') != event['generation']
                or marker.get('jobset_uid') != event.get('jobset_uid')
                or record.get('hold_configuration_retry') is not True):
            raise RecoveryBlocked('init failure stop requires explicit repair recheck')
        if (current.get('recovery_phase') != 'OLD_RUN_STOPPED'
                or not current.get('old_run_stop_evidence')
                or record.get('init_cleanup_state') != 'STOP_CONFIRMED'):
            raise RecoveryBlocked('init failure cleanup must be confirmed before repair retry')
        if current.get('recovery_resume_gen') is None:
            raise RecoveryBlocked('init failure repair requires an approved checkpoint')
        if int(current.get('retry_count', 0)) >= self.max_recovery_attempts:
            raise RetryLimitReached(f'automatic recovery limit reached ({self.max_recovery_attempts})')
        # Keep normal checkpoint policy/validation in claim(). No new generation
        # is consumed here: the stop-only advance already revoked the old run.
        self.fencing.update_item(Key={'job_id': event['job_id']},
            UpdateExpression=('SET init_failure_resume_authorized = :yes, '
                'retry_count = if_not_exists(retry_count, :zero) + :one, '
                'recovery_attempts_total = if_not_exists(recovery_attempts_total, :count) + :one'),
            ConditionExpression=('generation = :new AND recovery_id = :rid AND recovery_phase = :phase '
                'AND init_failure_stop = :marker AND attribute_not_exists(init_failure_resume_authorized) '
                'AND old_run_stop_evidence = :stop '
                'AND attribute_not_exists(#owner) '
                'AND (attribute_not_exists(retry_count) OR retry_count < :limit)'),
            ExpressionAttributeNames={'#owner': 'owner'},
            ExpressionAttributeValues={':yes': True, ':zero': 0, ':one': 1, ':count': current.get('retry_count', 0),
                ':new': event['generation'] + 1, ':rid': event['event_id'], ':phase': 'OLD_RUN_STOPPED',
                ':marker': marker, ':stop': current['old_run_stop_evidence'], ':limit': self.max_recovery_attempts})
        return self.fencing_record(event['job_id'])

    def claim(self, event):
        key = {'job_id':event['job_id']}
        from recovery.site_guard import applies
        try:
            current = self.fencing.get_item(Key=key, ConsistentRead=True).get('Item')
        except Exception as exc:
            if applies(event):
                raise RecoveryBlocked('site_heartbeat_unknown') from exc
            raise
        if not current:
            if applies(event):
                raise RecoveryBlocked('site_heartbeat_unknown')
            raise RecoveryBlocked('fencing job record missing')
        self.require_execution_not_rejected(event, current)
        if (current.get('generation') == event['generation']
                and current.get('recovery_id') in (None, '', event['event_id'])):
            self.require_site_inactive(event, current)
        handoff = (event.get('component') == 'ckpt-init' and event.get('exit_code') == 7
                   and current.get('recovery_phase') in ('NEW_RUN_SUBMITTED', 'RESUMING')
                   and current.get('new_jobset_uid') == event.get('jobset_uid')
                   and event.get('checkpoint') == {'generation': current.get('recovery_resume_gen'),
                                                   'step': current.get('recovery_resume_step')})
        metadata = self.context(event, recovering=current.get('recovery_id') == event['event_id'] or handoff)
        if metadata is None:
            return None
        if current.get('recovery_id') == event['event_id']:
            self.require_restart_policy(metadata, current.get('recovery_resume_gen', current.get('approved_gen')))
            self.require_usable_checkpoint(event['job_id'], current.get('recovery_resume_gen'), current.get('recovery_resume_step', 0))
            current = self.authorize_init_stop_retry(event, current)
            current = self.authorize_vpn_stop_retry(event, current)
            phase = current.get('recovery_phase')
            if phase == 'CLAIMED':
                return self.advance_generation(event, metadata, current)
            if (int(current.get('generation',0)) != event['generation']+1
                    or int(current.get('recovery_from_gen',0)) != event['generation']
                    or int(current.get('recovery_to_gen',0)) != event['generation']+1):
                raise RecoveryBlocked('recovery record generation mismatch')
            # Never revoke an owner already acquired by the new init on replay.
            return dict(metadata, **{key:current[key] for key in ('stop_wait_started_at', 'stop_wait_deadline') if key in current},
                        generation=current['generation'], retry_count=int(current.get('retry_count', 0)),
                        resume_step=int(current.get('recovery_resume_step', current.get('approved_step', 0))),
                        resume_gen=current.get('recovery_resume_gen', current.get('approved_gen')),
                        allow_restart_from_scratch=current.get('recovery_resume_gen') is None,
                        checkpoint_warning=current.get('recovery_checkpoint_warning',
                            'NO_APPROVED_CHECKPOINT_RESTART_FROM_SCRATCH' if current.get('recovery_resume_gen') is None else None))
        if int(current.get('generation',0)) != event['generation']:
            return None
        if current.get('recovery_id') and not handoff:
            raise RecoveryBlocked('another recovery holds job lock')
        if 'owner' in current and current['owner'] != event['cluster']:
            raise RecoveryBlocked('source cluster does not own this generation')
        current = self.reset_retry_budget(event['job_id'], current, metadata.get('checkpoint_every_steps'))
        self.require_site_inactive(event, current)
        if current.get('generation') != event['generation']:
            return None
        if current.get('recovery_id') and not handoff:
            raise RecoveryBlocked('another recovery holds job lock')
        if 'owner' in current and current['owner'] != event['cluster']:
            raise RecoveryBlocked('source cluster does not own this generation')
        if int(current.get('retry_count', 0)) >= self.max_recovery_attempts:
            raise RetryLimitReached(f'automatic recovery limit reached ({self.max_recovery_attempts})')
        approved = ('approved_gen' in current, 'approved_step' in current)
        if approved[0] != approved[1]:
            raise RecoveryBlocked('incomplete approved checkpoint fields')
        if not all(approved) and metadata.get('allow_restart_from_scratch', True) is not True:
            raise RecoveryBlocked('no approved checkpoint; explicit from-scratch policy required')
        if all(approved) and not (1 <= int(current['approved_gen']) <= event['generation']
                                  and int(current['approved_step']) >= 0):
            raise RecoveryBlocked('invalid approved checkpoint fields')
        resume_gen, resume_step, warning, fallback = self.select_checkpoint(event['job_id'], current)
        self.require_restart_policy(metadata, resume_gen)
        # Lock the exact approved baseline. A simultaneous sidecar approval causes a
        # conditional failure and a reread on the next reconciliation cycle.
        values = {':old':event['generation'], ':new':event['generation']+1,
                  ':rid':event['event_id'], ':source':event['cluster'],
                  ':phase':'CLAIMED', ':now':datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
                  ':resume':resume_step, ':resume_gen':resume_gen, ':warning':warning,
                  ':limit':self.max_recovery_attempts}
        approval_condition = self.checkpoint_snapshot_condition(current, values)
        from recovery.site_guard import snapshot_condition
        site_condition = snapshot_condition(event, current, values)
        lock_condition = 'attribute_not_exists(recovery_id)'
        if current.get('recovery_id'):
            values.update({':previous_rid': current['recovery_id'], ':previous_phase': current['recovery_phase'],
                           ':failed_uid': current['new_jobset_uid'],
                           ':failed_resume_gen': current.get('recovery_resume_gen'),
                           ':failed_resume_step': current.get('recovery_resume_step')})
            lock_condition = ('recovery_id = :previous_rid AND recovery_phase = :previous_phase '
                              'AND new_jobset_uid = :failed_uid AND recovery_resume_gen = :failed_resume_gen '
                              'AND recovery_resume_step = :failed_resume_step')
        update = ('SET recovery_id = :rid, recovery_from_gen = :old, recovery_to_gen = :new, '
                  'recovery_phase = :phase, recovery_updated_at = :now, '
                  'recovery_resume_step = :resume, recovery_resume_gen = :resume_gen, '
                  'recovery_checkpoint_warning = :warning')
        if fallback and resume_gen is not None:
            update += ', approved_gen = :resume_gen, approved_step = :resume'
        elif fallback:
            update += ' REMOVE approved_gen, approved_step'
        self.update_execution_fence(event, Key=key,
            UpdateExpression=update,
            ConditionExpression=('generation = :old AND (attribute_not_exists(#owner) OR #owner = :source) '
                                 'AND ('+lock_condition+') AND (attribute_not_exists(rejected_generation) OR rejected_generation <> :old) '
                                 'AND (attribute_not_exists(user_stop_requested_generation) OR user_stop_requested_generation <> :old) '
                                 'AND (attribute_not_exists(retry_count) OR retry_count < :limit) AND ('+approval_condition+')' + site_condition),
            ExpressionAttributeNames={'#owner':'owner'}, ExpressionAttributeValues=values)
        # This turn only claims the recovery: old generation/owner/retry_count remain.
        return dict(metadata, generation=event['generation'], retry_count=int(current.get('retry_count', 0)), claim_pending=True,
                    checkpoint_warning=warning)

    def require_site_inactive(self, event, current):
        from recovery.site_guard import reason
        blocked = reason(event, current, self.clock(), self.site_guard)
        if blocked:
            raise RecoveryBlocked(blocked)

    def advance_generation(self, event, metadata, current):
        self.require_execution_not_rejected(event, current)
        self.require_site_inactive(event, current)
        old = event['generation']
        if (int(current.get('generation',0)) != old
                or int(current.get('recovery_from_gen',0)) != old
                or int(current.get('recovery_to_gen',0)) != old+1):
            raise RecoveryBlocked('claimed recovery generation mismatch')
        if int(current.get('retry_count', 0)) >= self.max_recovery_attempts:
            raise RetryLimitReached(f'automatic recovery limit reached ({self.max_recovery_attempts})')
        straggler = event.get('category') == 'straggler' or event.get('fault_type') == 'straggler'
        count_condition = (' AND (attribute_not_exists(straggler_migration_count) '
                           'OR straggler_migration_count = :zero)') if straggler else ''
        count_update = (', straggler_migration_count = if_not_exists(straggler_migration_count, :zero) + :one'
                        if straggler else '')
        stop_started = int(self.clock())
        stop_deadline = stop_started + self.stop_timeout_seconds
        from recovery.site_guard import snapshot_condition
        site_values = {}
        site_condition = snapshot_condition(event, current, site_values)
        self.update_execution_fence(event, Key={'job_id':event['job_id']},
            UpdateExpression=('SET generation = :new, recovery_phase = :phase, recovery_updated_at = :now, '
                              'retry_count = if_not_exists(retry_count, :zero) + :one, '
                              'recovery_attempts_total = if_not_exists(recovery_attempts_total, :prior_count) + :one, '
                              'stop_wait_started_at = :stop_started, stop_wait_deadline = :stop_deadline'
                              + count_update + ' REMOVE #owner'),
            ConditionExpression=('generation = :old AND recovery_id = :rid AND recovery_phase = :claimed '
                                 'AND recovery_from_gen = :old AND recovery_to_gen = :new '
                                 'AND (attribute_not_exists(rejected_generation) OR rejected_generation <> :old) '
                                 'AND (attribute_not_exists(user_stop_requested_generation) OR user_stop_requested_generation <> :old) '
                                 'AND (attribute_not_exists(retry_count) OR retry_count < :limit) '
                                 'AND (attribute_not_exists(#owner) OR #owner = :source)' + count_condition + site_condition),
            ExpressionAttributeNames={'#owner':'owner'},
            ExpressionAttributeValues={':old':old, ':new':old+1, ':rid':event['event_id'],
                ':claimed':'CLAIMED', ':phase':'GENERATION_ADVANCED', ':source':event['cluster'],
                ':now':datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'), ':zero':0, ':one':1, ':limit':self.max_recovery_attempts,
                ':stop_started':stop_started, ':stop_deadline':stop_deadline, ':prior_count':current.get('retry_count', 0), **site_values})
        return dict(metadata, generation=old+1, retry_count=int(current.get('retry_count', 0))+1,
                    stop_wait_started_at=stop_started, stop_wait_deadline=stop_deadline,
                    resume_step=int(current.get('recovery_resume_step', 0)),
                    resume_gen=current.get('recovery_resume_gen'),
                    allow_restart_from_scratch=current.get('recovery_resume_gen') is None,
                    checkpoint_warning=current.get('recovery_checkpoint_warning',
                        'NO_APPROVED_CHECKPOINT_RESTART_FROM_SCRATCH' if current.get('recovery_resume_gen') is None else None))

    def owner_matches(self, job_id, generation, cluster):
        item=self.fencing.get_item(Key={'job_id':job_id},ConsistentRead=True).get('Item',{})
        return int(item.get('generation',0))==generation and item.get('owner')==cluster

    def finish(self, record):
        if record['state'] != 'RECOVERED':
            return
        event=record['event'];generation=int(record['generation']);target=record['target_cluster']
        key={'job_id':event['job_id']}
        current=self.fencing.get_item(Key=key,ConsistentRead=True).get('Item',{})
        if int(current.get('generation',0))>generation:
            return  # A later completed recovery already advanced the job.
        if int(current.get('generation',0))!=generation or current.get('owner')!=target:
            raise RecoveryBlocked('new owner/generation not confirmed')
        if (not record.get('evidence_progress_id') or not record.get('evidence_placement_id')
                or not record.get('evidence_jobset_uid')
                or record['evidence_jobset_uid'] != current.get('new_jobset_uid')
                or not whole(record.get('evidence_completed_step'))
                or record['evidence_completed_step'] <= int(current.get('recovery_resume_step', 0))):
            raise RecoveryBlocked('verified recovery evidence snapshot required before COMPLETED')
        if current.get('recovery_id') not in (None,event['event_id']):
            raise RecoveryBlocked('different recovery owns job lock')
        # Placement is controller metadata, never a second fencing authority.
        self.table.update_item(Key={'pk':'job#'+event['job_id']},
            UpdateExpression='SET #cluster = :cluster, active_nodes = :nodes, placement_generation = :generation',
            ConditionExpression='attribute_not_exists(placement_generation) OR placement_generation <= :generation',
            ExpressionAttributeNames={'#cluster':'cluster'},
            ExpressionAttributeValues={':cluster':target, ':nodes':record['active_nodes'], ':generation':generation})
        if current.get('recovery_id')==event['event_id']:
            self.fencing.update_item(Key=key,
                UpdateExpression='SET recovery_phase = :phase, recovery_updated_at = :now REMOVE recovery_id, recovery_from_gen, recovery_to_gen',
                ConditionExpression=('recovery_id = :rid AND generation = :generation AND #owner = :target AND new_jobset_uid = :uid '
                                     'AND (attribute_not_exists(user_stop_requested_generation) '
                                     'OR user_stop_requested_generation <> :generation)'),
                ExpressionAttributeNames={'#owner':'owner'},
                ExpressionAttributeValues={':rid':event['event_id'], ':generation':generation, ':target':target, ':phase':'COMPLETED', ':uid':record['evidence_jobset_uid'],
                                           ':now':datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')})
        # owner and approved checkpoint fields remain owned by init/sidecar.

    @staticmethod
    def _conditional_failed(exc):
        return getattr(exc, 'response', {}).get('Error', {}).get('Code') == 'ConditionalCheckFailedException'

    def register_original(self, job_id, jobset_uri, jobset_sha256, gpu_count, event_id, checkpoint_every_steps=None,
                          ff_test=None):
        """job.submitted: first original wins; a different original latches a conflict (HOLD)."""
        values = {':kind': 'job', ':uri': jobset_uri, ':sha': jobset_sha256, ':gpus': gpu_count,
                  ':event': event_id, ':now': int(self.clock())}
        interval_update = interval_condition = ''
        if checkpoint_every_steps is not None:
            values[':interval'] = checkpoint_every_steps
            interval_update = ', checkpoint_every_steps = if_not_exists(checkpoint_every_steps, :interval)'
            interval_condition = (' AND (attribute_not_exists(checkpoint_every_steps) '
                                  'OR checkpoint_every_steps = :interval)')
        if ff_test is not None:  # ADR-55: first registration wins, like the original itself
            values[':ff_test'] = ff_test
            interval_update += ', ff_test = if_not_exists(ff_test, :ff_test)'
        try:
            self.table.update_item(Key={'pk': 'job#' + job_id},
                UpdateExpression=('SET #kind = :kind, jobset_uri = :uri, jobset_sha256 = :sha, '
                                  'gpu_count = :gpus, registration_event_id = if_not_exists('
                                  'registration_event_id, :event), registered_at = if_not_exists(registered_at, :now)' + interval_update),
                ConditionExpression=('(attribute_not_exists(jobset_sha256) OR (jobset_sha256 = :sha '
                                     'AND jobset_uri = :uri AND gpu_count = :gpus))' + interval_condition),
                ExpressionAttributeNames={'#kind': 'kind'}, ExpressionAttributeValues=values)
            return True
        except Exception as exc:
            if not self._conditional_failed(exc):
                raise
        # Never replace the original recovery would restore; stop automatic recovery instead.
        self.table.update_item(Key={'pk': 'job#' + job_id},
            UpdateExpression='SET registration_conflict = :event',
            ExpressionAttributeValues={':event': event_id})
        return False

    def register_initial_jobset(self, job_id, identity):
        """Record the early manager UID separately from actual worker placement."""
        try:
            self.table.update_item(Key={'pk': 'job#' + job_id},
                UpdateExpression='SET initial_jobset_identity = if_not_exists(initial_jobset_identity, :identity)',
                ConditionExpression=('attribute_not_exists(initial_jobset_identity) OR '
                                     '(initial_jobset_identity.jobset_uid = :uid AND initial_jobset_identity.#cluster = :cluster)'),
                ExpressionAttributeNames={'#cluster': 'cluster'},
                ExpressionAttributeValues={':identity': identity, ':uid': identity['jobset_uid'],
                                           ':cluster': identity['cluster']})
        except Exception as exc:
            if not self._conditional_failed(exc):
                raise
            return False
        return True

    def register_placement(self, job_id, generation, cluster, active_nodes, jobset_uid,
                           observed_at, event_id, recovery_id=None):
        """job.placement of a non-recovery generation: where faults are matched (context())."""
        if recovery_id:
            raise RecoveryBlocked('recovery placements are evidence, not registration')
        values = {':kind': 'job', ':gen': generation, ':cluster': cluster, ':nodes': active_nodes,
                  ':uid': jobset_uid, ':observed': observed_at, ':event': event_id}
        sets = ('SET #kind = :kind, placement_generation = :gen, #cluster = :cluster, '
                'active_nodes = :nodes, jobset_uid = :uid, placement_observed_at = :observed, '
                'placement_event_id = :event')
        names = {'#kind': 'kind', '#cluster': 'cluster'}
        attempts = (
            # New generation (first run or user restart): drop the previous run's recovery evidence.
            (sets + ' REMOVE recovery_id, progress, placement_evidence',
             'attribute_not_exists(placement_generation) OR placement_generation < :gen'),
            # Same run moved nodes/cluster: only newer observations of the same manager JobSet.
            (sets, 'placement_generation = :gen AND jobset_uid = :uid AND attribute_not_exists(recovery_id) '
                   'AND (attribute_not_exists(placement_observed_at) OR placement_observed_at <= :observed)'))
        for update, condition in attempts:
            try:
                self.table.update_item(Key={'pk': 'job#' + job_id}, UpdateExpression=update,
                    ConditionExpression=condition, ExpressionAttributeNames=names,
                    ExpressionAttributeValues=values)
                return True
            except Exception as exc:
                if not self._conditional_failed(exc):
                    raise
        return False  # Older generation, older observation, or a recovery-owned placement.

    def defer_recovery_placement(self, job_id, message, received_at):
        """Keep a recovery job.placement that arrived before fencing recorded the new JobSet."""
        self.table.update_item(Key={'pk': 'job#' + job_id},
            UpdateExpression='SET pending_recovery_placement = :p',
            ConditionExpression='attribute_exists(pk)',
            ExpressionAttributeValues={':p': dynamo_value(dict(message=message, received_at=received_at))})

    def clear_recovery_placement(self, job_id, event_id):
        try:
            self.table.update_item(Key={'pk': 'job#' + job_id},
                UpdateExpression='REMOVE pending_recovery_placement',
                ConditionExpression='pending_recovery_placement.message.event_id = :e',
                ExpressionAttributeValues={':e': event_id})
        except Exception as exc:
            if not self._conditional_failed(exc):
                raise  # A newer deferred placement replaced it: keep that one.

    def records(self):
        # Foundation-scale scan; replace with a pending/outbox GSI for larger workloads.
        self.job_snapshots = {}
        args = {'ConsistentRead':True}
        while True:
            response = self.table.scan(**args)
            for item in response.get('Items', []):
                if isinstance(item.get('pk'),str) and item['pk'].startswith('job#'):
                    self.job_snapshots[item['pk'][4:]] = {key:item[key] for key in (
                        'terminal_execution','user_stop_generation','user_stop_jobset_uid',
                        'progress','placement_evidence','pending_recovery_placement',
                        'initial_jobset_identity','placement_generation','jobset_uid',
                        'cluster','active_nodes','jobset_uri','jobset_sha256','gpu_count') if key in item}
                if item.get('kind') == 'event':
                    yield inbox_record(item)
            if not response.get('LastEvaluatedKey'):
                break
            args['ExclusiveStartKey'] = response['LastEvaluatedKey']

    def fencing_record(self, job_id):
        return self.fencing.get_item(Key={'job_id':job_id}, ConsistentRead=True).get('Item', {})

    def placement(self, job_id):
        return self.table.get_item(Key={'pk':'job#'+job_id}, ConsistentRead=True).get('Item', {})

    def write_evidence(self, body):
        """Conditional current-state projection; never creates an unregistered job."""
        job_id, kind = body['job_id'], body['kind']
        current = self.placement(job_id)
        if not current:
            raise RecoveryBlocked('registered recovery job metadata missing')
        generation, uid, rid = int(body['generation']), body['jobset_uid'], body['recovery_id']
        meta_key = 'placement_evidence' if kind == 'placement' else 'progress'
        old = current.get(meta_key, {})
        if old.get('event_id') == body['event_id']:
            if old.get('digest') != body['digest']:
                raise ValueError('evidence event_id reused with different content')
            return False  # Never refresh timestamps on a duplicate.
        old_gen = int(current.get('placement_generation', 0))
        if old_gen > generation:
            return False
        if kind == 'progress' or old_gen == generation:
            if (old_gen != generation or current.get('jobset_uid') != uid
                    or current.get('recovery_id') != rid or current.get('cluster') != body['cluster']):
                raise RecoveryBlocked('progress/placement identity does not match current placement')
        if old_gen == generation:
            if body['observed_at'] < old.get('observed_at', 0):
                return False
            if kind == 'progress':
                if old.get('outcome') == 'failed':
                    raise RecoveryBlocked('failure evidence is latched until a new recovery')
                if body.get('completed_step', 0) < old.get('completed_step', 0) and body.get('outcome') != 'failed':
                    return False
        names = {'#cluster':'cluster', '#meta':meta_key}
        values = {':gen':generation, ':uid':uid, ':rid':rid, ':cluster':body['cluster']}
        if kind == 'placement':
            if len(body['active_nodes']) != int(current['gpu_count']):
                raise ValueError('placement node count must match registered GPU count')
            meta = {key:body[key] for key in ('schema_version','event_id','producer','observed_at','received_at','digest')}
            values.update({':meta':meta, ':nodes':body['active_nodes']})
            update = ('SET placement_generation = :gen, jobset_uid = :uid, recovery_id = :rid, '
                      '#cluster = :cluster, active_nodes = :nodes, #meta = :meta')
            if old_gen < generation:
                update += ' REMOVE progress'
            condition = ('attribute_exists(pk) AND (attribute_not_exists(placement_generation) OR placement_generation < :gen '
                         'OR (placement_generation = :gen AND jobset_uid = :uid AND recovery_id = :rid AND #cluster = :cluster))')
        else:
            values[':meta'] = {key:value for key,value in body.items() if key != 'kind'}
            update = 'SET #meta = :meta'
            condition = ('attribute_exists(pk) AND placement_generation = :gen AND jobset_uid = :uid '
                         'AND recovery_id = :rid AND #cluster = :cluster')
        if old_gen == generation:
            if old.get('event_id'):
                values[':prior'] = old['event_id']
                condition += ' AND #meta.event_id = :prior'
            else:
                condition += ' AND attribute_not_exists(#meta)'
        try:
            self.table.update_item(Key={'pk':'job#'+job_id}, UpdateExpression=update,
                ConditionExpression=condition, ExpressionAttributeNames=names,
                ExpressionAttributeValues=values)
        except Exception as exc:
            if getattr(exc, 'response', {}).get('Error', {}).get('Code') == 'ConditionalCheckFailedException':
                return False  # Concurrent newer evidence won; caller can reread/reconcile.
            raise
        return True

    def record_relocation_phase(self, event, phase, extra, stop_evidence=None):
        """Project trusted RR execution evidence; never change generation or owner."""
        fields = {'OLD_RUN_STOPPED': {'old_run_stop_evidence'},
                  'NEW_RUN_SUBMITTED': {'new_jobset_name', 'new_jobset_uid'}}
        if phase not in fields or set(extra) != fields[phase]:
            raise RecoveryBlocked('invalid relocation phase fields')
        if phase == 'NEW_RUN_SUBMITTED' and not stop_evidence:
            raise RecoveryBlocked('stop barrier required before new submission')
        current = self.fencing_record(event['job_id'])
        generation = event['generation'] + 1
        if (current.get('recovery_id') != event['event_id']
                or current.get('generation') != generation
                or current.get('recovery_from_gen') != event['generation']
                or current.get('recovery_to_gen') != generation):
            raise RecoveryBlocked('relocation progress lost fencing authority')
        order = ('GENERATION_ADVANCED', 'OLD_RUN_STOPPED', 'NEW_RUN_SUBMITTED', 'RESUMING')
        old = current.get('recovery_phase')
        if old not in order:
            raise RecoveryBlocked('relocation progress outside active recovery')
        if order.index(old) >= order.index(phase):
            if (any(current.get(k) != v for k, v in extra.items())
                    or (stop_evidence and current.get('old_run_stop_evidence') != stop_evidence)):
                raise RecoveryBlocked('conflicting relocation evidence')
            return False
        expected = 'GENERATION_ADVANCED' if phase == 'OLD_RUN_STOPPED' else 'OLD_RUN_STOPPED'
        if old != expected:
            raise RecoveryBlocked('relocation phase cannot skip stop barrier')
        values = {':rid': event['event_id'], ':gen': generation, ':from': event['generation'],
                  ':previous': expected, ':phase': phase,
                  ':now': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}
        values.update({':'+k: v for k, v in extra.items()})
        condition = ('recovery_id = :rid AND generation = :gen AND recovery_to_gen = :gen '
                     'AND recovery_from_gen = :from AND recovery_phase = :previous')
        if stop_evidence:
            condition += ' AND old_run_stop_evidence = :stop'
            values[':stop'] = stop_evidence
        self.fencing.update_item(Key={'job_id': event['job_id']},
            UpdateExpression='SET recovery_phase = :phase, recovery_updated_at = :now, '
                             + ', '.join(k+' = :'+k for k in extra),
            ConditionExpression=condition, ExpressionAttributeValues=values)
        return True

    def resuming(self, event, generation):
        self.fencing.update_item(
            Key={'job_id':event['job_id']},
            UpdateExpression='SET recovery_phase = :phase, recovery_updated_at = :now',
            ConditionExpression='recovery_id = :rid AND generation = :gen AND recovery_phase = :submitted',
            ExpressionAttributeValues={':rid':event['event_id'], ':gen':generation,
                ':phase':'RESUMING', ':submitted':'NEW_RUN_SUBMITTED',
                ':now':datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')})

    def watchdog_state(self):
        return self.table.get_item(Key={'pk':'watchdog#monitoring'}, ConsistentRead=True).get('Item', {})

    def watchdog_save(self, **values):
        names = {'#'+str(i):key for i,key in enumerate(values)}
        vals = {':'+str(i):value for i,value in enumerate(values.values())}
        self.table.update_item(Key={'pk':'watchdog#monitoring'},
            UpdateExpression='SET '+', '.join('#'+str(i)+' = :'+str(i) for i in range(len(values))),
            ExpressionAttributeNames=names, ExpressionAttributeValues=vals)

    def watchdog_notice(self, rid):
        from recovery.hold_diagnostic import snapshot
        reason = 'watchdog_missing_and_no_gpu_fault'
        item = dict(pk='event#'+rid, kind='event', state='HOLD', action='HOLD',
                    reason=reason, hold_reason_code=reason, published=False,
                    event=dict(event_id=rid, job_id=None, generation=None))
        item['hold_diagnostic'] = snapshot({}, item, int(self.clock()))
        item['hold_history'] = [item['hold_diagnostic']]
        try:
            self.table.put_item(
                Item=item,
                ConditionExpression='attribute_not_exists(pk)')
        except Exception as exc:
            if getattr(exc, 'response', {}).get('Error', {}).get('Code') != 'ConditionalCheckFailedException':
                raise
        else:
            from runtime.metrics import record_hold
            record_hold(None, 'watchdog_missing_and_no_gpu_fault')

