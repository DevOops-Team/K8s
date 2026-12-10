"""Read-only VPN evidence recheck; a button/result never authorizes training."""
from recovery.evidence import whole

ACTION = 'recheck_vpn'
REQUEST_TYPE = 'recovery.evidence_recheck_requested'
RESULT_TYPE = 'recovery.evidence_recheck_result'
CODES = frozenset({'published', 'still_down', 'lookup_failed', 'execution_inactive'})


def target(record):
    record = record or {}
    event = record.get('event') or {}
    evidence = event.get('site_evidence') or {}
    return (record.get('state') == 'HOLD' and not record.get('hold_recheck_retired')
            and not record.get('explicit_cancel_request') and record.get('relocation_cancelled') is None
            and not record.get('relocation_request') and not record.get('vpn_resume_approved')
            and event.get('source') == 'site' and event.get('category') == 'network'
            and event.get('suggested_action') == 'hold' and event.get('cluster') in ('eks-a', 'eks-b', 'eks-c')
            and isinstance(event.get('job_id'), str) and bool(event['job_id'])
            and whole(event.get('generation')) and event['generation'] > 0
            and isinstance(evidence, dict) and evidence.get('state') == 'down'
            and evidence.get('cause') == 'management_path')


def scope_problem(store, record):
    """Consistent current authority/terminal reads; never infer missing identity."""
    if not target(record):
        return 'hold_changed'
    event = record['event']
    old = event['generation']
    placement = store.placement(event['job_id'])
    generations = {old, old + 1} if record.get('vpn_stop_requested') else {old}
    terminal = placement.get('terminal_execution') or {}
    if (placement.get('user_stop_generation') in generations or
            terminal.get('generation') in generations and terminal.get('type') in (
                'job.completed', 'job.cancelled', 'job.stopped')):
        return 'execution_ended'
    if whole(placement.get('placement_generation')) and placement['placement_generation'] > old:
        return 'execution_changed'
    fence = store.fencing_record(event['job_id'])
    if fence.get('rejected_generation') in generations:
        return 'execution_ended'
    if record.get('vpn_stop_requested'):
        marker = fence.get('vpn_failure_stop') or {}
        if (fence.get('generation') != old + 1 or fence.get('recovery_id') != event['event_id']
                or fence.get('recovery_from_gen') != old or fence.get('recovery_to_gen') != old + 1
                or fence.get('recovery_phase') != 'GENERATION_ADVANCED'
                or marker.get('event_id') != event['event_id'] or marker.get('from_generation') != old
                or marker.get('cluster') != event['cluster']):
            return 'execution_changed'
    elif (fence.get('generation') != old or fence.get('owner') not in (None, event['cluster'])
          or fence.get('recovery_id') not in (None, '')):
        return 'execution_changed'
    return None


def release_latch(control, item, code, now):
    """CAS only this request's UI latch; does not release HOLD or change fencing."""
    p = item['command']['payload']
    current = control.store.table.get_item(Key={'pk': 'event#' + p['source_event_id']},
                                          ConsistentRead=True).get('Item')
    latch = (current or {}).get('vpn_recheck_request') or {}
    values = {':old': latch}
    condition = 'vpn_recheck_request=:old'
    if latch.get('id') == p['request_id']:
        if not latch.get('pending'):
            return
        replacement = dict(latch, pending=False, result_code=code, completed_at=now)
    else:
        # A version/scope rejection may happen before the pending latch exists.
        # Publish read-only feedback through recovery.state as well as the result
        # outbox: Data 023's request view does not recognize this new action.
        command = item['command']
        event = (current or {}).get('event') or {}
        if (not current or not target(current) or latch.get('pending')
                or item.get('state') not in ('rejected', 'expired')
                or p['requested_at'] > now + 30
                or latch.get('requested_at', 0) >= p['requested_at']
                or any(event.get(k) != command.get(k) for k in ('job_id', 'generation', 'cluster'))):
            return
        replacement = dict(id=p['request_id'], pending=False, result_code=code,
            requested_at=p['requested_at'], expires_at=p['expires_at'], actor=p['actor'], completed_at=now)
        if not latch:
            condition = 'attribute_exists(pk) AND attribute_not_exists(vpn_recheck_request)'
            values = {}
    values[':next'] = replacement
    try:
        control.store.table.update_item(Key={'pk': 'event#' + p['source_event_id']},
            UpdateExpression='SET vpn_recheck_request=:next', ConditionExpression=condition,
            ExpressionAttributeValues=values)
    except Exception as exc:
        if not control.store._conditional_failed(exc):
            raise


def process(control, item, current, now):
    p = item['command']['payload']
    if item['state'] not in ('pending', 'accepted'):
        # Repair a crash after receipt completion but before its UI latch update.
        release_latch(control, item, item.get('result_code', item['state']), now)
        return item
    if item['state'] == 'accepted' and now < p['expires_at']:
        result = pending_result(control, item)
        if result:
            apply_result(control, item, result, now)
            return control.store.table.get_item(Key={'pk': item['pk']}, ConsistentRead=True)['Item']
    if not control.execute:
        return finish(control, item, 'rejected', 'execute_mode_required', now)
    if now >= p['expires_at'] or p['requested_at'] > now + 30:
        return finish(control, item, 'expired', 'request_expired', now)
    if not current:
        return finish(control, item, 'rejected', 'source_not_found', now)
    from integrations.dynamodb import inbox_record
    from integrations.hold_control import snapshot, condition, WATCH
    current = inbox_record(current)
    command = item['command']
    event = current['event']
    if any(event.get(k) != command.get(k) for k in ('job_id', 'generation', 'cluster')):
        return finish(control, item, 'rejected', 'hold_changed', now)
    problem = scope_problem(control.store, current)
    if problem:
        return finish(control, item, 'rejected', problem, now)
    prior = current.get('vpn_recheck_request') or {}
    if item['state'] == 'pending':
        if prior.get('id') != p['request_id']:
            status = snapshot(current)
            if (status['reasonCode'] != p.get('reason_code') or status['holdRecordedAt'] != p['hold_recorded_at']
                    or ACTION not in status['availableActions']
                    or current.get('hold_control_version') != p['state_version']
                    or current.get('hold_control_snapshot') != status):
                return finish(control, item, 'rejected', 'hold_changed', now)
            if prior.get('pending'):
                return finish(control, item, 'rejected', 'request_already_pending', now)
            expected, names, values = condition(current, WATCH + ('hold_control_version', 'hold_control_snapshot'))
            request = dict(id=p['request_id'], pending=True, requested_at=p['requested_at'],
                           expires_at=p['expires_at'], actor=p['actor'])
            values[':request'] = request
            control.store.table.update_item(Key={'pk': 'event#' + p['source_event_id']},
                UpdateExpression='SET vpn_recheck_request=:request', ConditionExpression=expected,
                ExpressionAttributeNames=names, ExpressionAttributeValues=values)
        item = control._decision(item, 'accepted', 'vpn_recheck_accepted', now)
    elif prior.get('id') != p['request_id'] or not prior.get('pending'):
        return finish(control, item, 'rejected', 'hold_changed', now)
    # Backend already published the classifier's exact request envelope. Never
    # re-publish a second type/message: both consumers read the same request.
    result = pending_result(control, item)
    if result:
        apply_result(control, item, result, now)
        return control.store.table.get_item(Key={'pk': item['pk']}, ConsistentRead=True)['Item']
    return item


def pending_result(control, item):
    p = item['command']['payload']
    raw = control.store.table.get_item(Key={'pk': 'vpn-result#' + p['request_id']},
                                      ConsistentRead=True).get('Item')
    return raw.get('result') if raw else None


def finish(control, item, state, code, now):
    result = control._decision(item, state, code, now)
    release_latch(control, result, code, now)
    return result


def receive_result(control, envelope, key, now):
    """Classifier outcome is UI feedback only, never a restoration/STOP proof."""
    if envelope.get('type') != RESULT_TYPE:
        return
    p = envelope.get('payload')
    if not isinstance(p, dict) or p.get('action') != ACTION:
        return
    from integrations.hold_control import UUID, IDENTITY
    if (envelope.get('schema_version') != 1 or envelope.get('source') != 'classifier'
            or not UUID.fullmatch(str(p.get('request_id', '')))
            or not IDENTITY.fullmatch(str(p.get('source_event_id', '')))
            or p.get('result_code') not in CODES or key != envelope.get('job_id')
            or not isinstance(key, str) or not key
            or not whole(envelope.get('generation')) or envelope['generation'] < 1
            or envelope.get('cluster') not in ('eks-a', 'eks-b', 'eks-c')
            or envelope.get('event_id') != 'hold-recheck-result/' + p['source_event_id'] + '/' + p['request_id']
            or (p['result_code'] == 'published' and not IDENTITY.fullmatch(str(p.get('new_event_id', ''))))
            or (p['result_code'] != 'published' and 'new_event_id' in p)):
        raise ValueError('invalid VPN recheck result')
    # The classifier consumes Backend's request directly and can finish before
    # this consumer even sees that request. Preserve its narrow result inbox;
    # only a matching authenticated receipt can consume it later.
    result = {k: envelope.get(k) for k in ('schema_version', 'source', 'type', 'event_id',
                                        'job_id', 'generation', 'cluster', 'payload')}
    pk = 'vpn-result#' + p['request_id']
    try:
        control.store.table.put_item(Item=dict(pk=pk, kind='vpn-recheck-result', result=result),
                                     ConditionExpression='attribute_not_exists(pk)')
    except Exception as exc:
        if not control.store._conditional_failed(exc):
            raise
        old = control.store.table.get_item(Key={'pk': pk}, ConsistentRead=True)['Item']
        if old.get('result') != result:
            raise ValueError('conflicting VPN recheck result')
    item = control.store.table.get_item(Key={'pk': 'hold-command#' + p['request_id']},
                                      ConsistentRead=True).get('Item')
    if item and item['state'] != 'pending':
        apply_result(control, item, result, now)


def apply_result(control, item, envelope, now):
    p = envelope['payload']
    command = item['command']
    expected = command['payload']
    if (expected['action'] != ACTION or expected['source_event_id'] != p['source_event_id']
            or any(envelope.get(k) != command.get(k) for k in ('job_id', 'generation', 'cluster'))):
        raise ValueError('VPN recheck result scope mismatch')
    if item['state'] != 'accepted':
        if item.get('vpn_result') is not None and item['vpn_result'] != p:
            raise ValueError('conflicting VPN recheck result')
        return
    if now >= expected['expires_at']:
        finish(control, item, 'expired', 'request_expired', now)
        return
    try:
        control.store.table.update_item(Key={'pk': item['pk']},
            UpdateExpression='SET vpn_result=:result, #s=:done, result_code=:code, result_at=:now, published=:false',
            ConditionExpression='#s=:accepted AND attribute_not_exists(vpn_result)',
            ExpressionAttributeNames={'#s': 'state'},
            ExpressionAttributeValues={':result': p, ':done': 'consumed', ':code': p['result_code'],
                ':now': now, ':false': False, ':accepted': 'accepted'})
    except Exception as exc:
        if not control.store._conditional_failed(exc):
            raise
        latest = control.store.table.get_item(Key={'pk': item['pk']}, ConsistentRead=True).get('Item') or {}
        if latest.get('state') == 'consumed' and latest.get('vpn_result') == p:
            release_latch(control, latest, p['result_code'], now)
            return
        if latest.get('state') in ('rejected', 'expired'):
            return
        raise
    release_latch(control, item, p['result_code'], now)


def event_problem(store, event, now):
    """Verify a manually rechecked normalization against the authenticated receipt."""
    request, source = event.get('recheck_request_id'), event.get('source_event_id')
    if request is None and source is None:
        return None  # Automatic normalization keeps its existing path.
    from integrations.hold_control import UUID
    if not isinstance(request, str) or not UUID.fullmatch(request) or not isinstance(source, str):
        return 'vpn_recheck_identity_invalid'
    item = store.table.get_item(Key={'pk': 'hold-command#' + request}, ConsistentRead=True).get('Item')
    if not item or item.get('state') not in ('pending', 'accepted', 'consumed'):
        return 'vpn_recheck_request_missing'
    if item['state'] == 'pending':
        return 'vpn_recheck_request_pending'
    command = item['command']
    p = command['payload']
    if (p.get('action') != ACTION or p.get('source_event_id') != source
            or (event.get('site_evidence') or {}).get('recovers_event_id') != source
            or any(event.get(k) != command.get(k) for k in ('job_id', 'generation', 'cluster'))):
        return 'vpn_recheck_scope_mismatch'
    if now >= p['expires_at'] or p['requested_at'] > now + 30:
        return 'vpn_recheck_request_expired'
    from recovery.vpn_hold import timestamp
    observed = timestamp((event.get('site_evidence') or {}).get('observed_at'))
    if observed is None or observed < p['requested_at'] - 30:
        return 'vpn_recheck_evidence_predates_request'
    result = item.get('vpn_result')
    if result and (result.get('result_code') != 'published' or result.get('new_event_id') != event.get('event_id')):
        return 'vpn_recheck_result_mismatch'
    from recovery.vpn_hold import lookup
    original = lookup(store, source)
    return scope_problem(store, original)
