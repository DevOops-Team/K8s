"""VPN-specific stop/HOLD and linked restoration; no restart during an outage."""
from datetime import datetime, timezone
import copy
from integrations.dynamodb import RecoveryBlocked
from recovery.evidence import whole


def config(value=None):
    value = {} if value is None else value
    if not isinstance(value, dict) or set(value) - {'enabled', 'contracts_confirmed', 'stable_seconds'}:
        raise ValueError('unknown vpn_hold setting')
    result = dict(dict(enabled=False, contracts_confirmed=False, stable_seconds=30), **value)
    if (type(result['enabled']) is not bool or type(result['contracts_confirmed']) is not bool
            or type(result['stable_seconds']) is not int or not 10 <= result['stable_seconds'] <= 300
            or (result['enabled'] and not result['contracts_confirmed'])):
        raise ValueError('VPN execution requires confirmed classifier, sidecar and relocator contracts')
    return result


def timestamp(value):
    try:
        stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return stamp.timestamp() if stamp.utcoffset() == timezone.utc.utcoffset(stamp) else None
    except (AttributeError, TypeError, ValueError):
        return None


def fresh(evidence, now):
    observed, aws = (timestamp(evidence.get(k)) for k in ('observed_at', 'aws_observed_at'))
    return (observed is not None and aws is not None and -30 <= now - observed <= 300
            and -30 <= observed - aws <= 300)


def counts(evidence):
    keys = ('vpn_tunnels_up', 'vpn_tunnels_total', 'instances_running', 'instances_impaired')
    if any(not whole(evidence.get(k)) or evidence[k] < 0 for k in keys):
        return False
    return (evidence['vpn_tunnels_total'] > 0
            and evidence['vpn_tunnels_up'] <= evidence['vpn_tunnels_total']
            and evidence['instances_running'] > evidence['instances_impaired'])


def down(event, now):
    evidence = event.get('site_evidence')
    return (event.get('source') == 'site' and event.get('category') == 'network'
            and event.get('suggested_action') == 'hold' and isinstance(evidence, dict)
            and evidence.get('state') == 'down' and evidence.get('cause') == 'management_path'
            and counts(evidence) and evidence['vpn_tunnels_up'] == 0 and fresh(evidence, now))


def recovered(event, original, now):
    evidence = event.get('site_evidence') or {}
    previous = original.get('site_evidence') or {}
    return (original.get('source') == 'site' and original.get('category') == 'network'
            and original.get('suggested_action') == 'hold'
            and event.get('source') == 'site' and event.get('category') == 'site'
            and event.get('suggested_action') == 'none' and event.get('collector_healthy') is True
            and evidence.get('state') == 'recovered' and counts(evidence)
            and evidence['vpn_tunnels_up'] > 0 and fresh(evidence, now)
            and evidence.get('recovers_event_id') == original.get('event_id')
            and all(event.get(k) == original.get(k) for k in ('cluster', 'job_id', 'generation'))
            and previous.get('state') == 'down' and previous.get('cause') == 'management_path'
            and timestamp(previous.get('observed_at')) is not None
            and timestamp(evidence.get('observed_at')) > timestamp(previous['observed_at']))


def lookup(store, rid):
    if not isinstance(rid, str) or not rid:
        return None
    try:
        return store.get(rid)
    except KeyError:
        return None  # Missing inbox item, not an unavailable DB read.


def transition(store, record, **values):
    if values.get('state', record['state']) != record['state'] and not record.get('published'):
        pending = copy.deepcopy(record.get('pending_results', []))
        snapshot = copy.deepcopy(record)
        snapshot.pop('pending_results', None)
        pending.append(snapshot)
        values['pending_results'] = pending
    resume = getattr(store, 'resume_hold', None)
    return resume(record, **values) if resume else store.save(record['event']['event_id'], **values)


def legacy_hold(record):
    """Only the old no-authority VPN HOLD may close as restored history."""
    event = record.get('event') or {}
    evidence = event.get('site_evidence') or {}
    return (record.get('state') == 'HOLD' and not record.get('relocation_request')
            and not record.get('vpn_stop_pending') and not record.get('vpn_stop_requested')
            and not record.get('explicit_cancel_request') and record.get('relocation_cancelled') is None
            and record.get('reason') in ('collector_unhealthy', 'HOLD', 'classifier_reclassified_hold')
            and event.get('source') == 'site' and event.get('category') == 'network'
            and event.get('suggested_action') == 'hold' and bool(event.get('job_id'))
            and type(event.get('generation')) is int and event['generation'] > 0
            and isinstance(evidence, dict) and evidence.get('state') == 'down'
            and evidence.get('cause') == 'management_path')


def close_legacy(store, original, recovery_id):
    return transition(store, original, state='IGNORED', action='NONE',
        reason='management_path_recovered_without_restart', vpn_recovery_event_id=recovery_id,
        hold_recheck_retired=True, published=False, publish_next_at=0,
        result_sequence=int(original.get('result_sequence', 0)) + 1)


def reconcile_legacy(workflow, record, now):
    """Backfill an already-consumed none event without granting execution authority.

    Validate evidence at its observation time for history closure only. Live
    stop/resume still requires fresh evidence against the current clock.
    """
    if not workflow.execute or not legacy_hold(record):
        return None
    candidates = []
    for other in workflow.store.records():
        event = other.get('event') or {}
        evidence = event.get('site_evidence') or {}
        if not isinstance(evidence, dict) or evidence.get('recovers_event_id') != record['event']['event_id']:
            continue
        if (event.get('recheck_request_id') is not None or event.get('source_event_id') is not None) and not other.get('vpn_recheck_validated'):
            continue  # A rejected/expired manual result cannot bypass receipt validation via history.
        at = timestamp(evidence.get('observed_at'))
        if (at is not None and at <= now + 30 and other.get('state') in ('RECEIVED', 'IGNORED')
                and recovered(event, record['event'], at)):
            candidates.append((at, event['event_id']))
    if not candidates:
        return record
    return close_legacy(workflow.store, record, max(candidates)[1])


def receive_recovery(workflow, record, now):
    event = record['event']
    evidence = event.get('site_evidence')
    if (not isinstance(evidence, dict) or evidence.get('state') != 'recovered'
            or event.get('suggested_action') != 'none' or record['state'] != 'RECEIVED'):
        return None
    if not workflow.execute:
        return None
    rid = event['event_id']
    original_id = evidence.get('recovers_event_id')
    if not isinstance(original_id, str) or not original_id or original_id == rid:
        return workflow.store.save(rid, state='IGNORED', action='NONE', reason='vpn_recovery_link_invalid')
    if now < record.get('vpn_link_next_at', 0):
        return record
    original = lookup(workflow.store, original_id)
    if not original:
        if fresh(evidence, now):
            return workflow.store.save(rid, vpn_link_next_at=now + 30)
        return workflow.store.save(rid, state='IGNORED', action='NONE', reason='vpn_recovery_target_missing')
    if not recovered(event, original['event'], now):
        return workflow.store.save(rid, state='IGNORED', action='NONE', reason='vpn_recovery_evidence_invalid')
    from integrations.vpn_recheck import event_problem
    problem = event_problem(workflow.store, event, now)
    if problem == 'vpn_recheck_request_pending':
        return workflow.store.save(rid, vpn_link_next_at=now + 5)
    if problem:
        return workflow.store.save(rid, state='IGNORED', action='NONE', reason=problem)
    if event.get('recheck_request_id') is not None:
        workflow.store.save(rid, vpn_recheck_validated=True)
    if original['state'] == 'RECEIVED':
        return workflow.store.save(rid, vpn_link_next_at=now + 5)
    if original.get('vpn_stop_pending') and not original.get('vpn_stop_requested'):
        return workflow.store.save(rid, vpn_link_next_at=now + 5)
    if original.get('reason') == 'vpn_repeated_down':
        root = lookup(workflow.store, original.get('related_event_id'))
        if root and root.get('vpn_latest_down_event_id') == original_id:
            original, original_id = root, root['event']['event_id']
    if original.get('state') == 'HOLD':
        if original.get('vpn_stop_requested'):
            workflow.store.save(original_id, vpn_recovery_event_id=rid)
        elif legacy_hold(original):
            close_legacy(workflow.store, original, rid)
    return workflow.store.save(rid, state='IGNORED', action='NONE',
                               reason='vpn_recovery_linked', related_event_id=original_id)


def stop(workflow, record, now):
    event = record['event']
    rid = event['event_id']
    placement = workflow.store.placement(event['job_id'])
    fence = workflow.store.fencing_record(event['job_id'])
    existing = fence.get('vpn_failure_stop') or {}
    if existing.get('event_id') == rid:
        scoped = dict(event, jobset_uid=existing['jobset_uid'])
    else:
        if (fence.get('owner') != event['cluster'] or placement.get('placement_generation') != event['generation']
                or placement.get('cluster') != event['cluster'] or not placement.get('jobset_uid')):
            raise RecoveryBlocked('VPN current execution placement/owner unverified')
        scoped = dict(event, jobset_uid=placement['jobset_uid'])
    result = workflow.store.stop_vpn_execution(scoped)
    return workflow.store.save(rid, vpn_stop_requested=True, vpn_stop_event=scoped,
        generation=result['generation'], vpn_resume_approved=False)


def reconcile(workflow, record, now):
    if now < record.get('vpn_poll_next_at', 0):
        return record
    try:
        return _reconcile(workflow, record, now)
    except Exception as exc:
        # An unavailable dependency is not a successful stop or restoration.
        # Retain a possibly committed fencing write and retry from fresh state.
        current = workflow.store.get(record['event']['event_id'])
        errors = int(current.get('vpn_poll_errors', 0)) + 1
        return workflow.store.save(record['event']['event_id'], vpn_poll_errors=errors,
            vpn_poll_error=type(exc).__name__, vpn_poll_next_at=now + min(300, 5 * 2 ** min(errors - 1, 6)))


def _reconcile(workflow, record, now):
    event = record['event']
    linked = receive_recovery(workflow, record, now)
    if linked is not None:
        return linked
    legacy = reconcile_legacy(workflow, record, now)
    if legacy is not None:
        return legacy
    settings = getattr(workflow, 'vpn_policy', config())
    if not settings['enabled'] or not workflow.execute:
        return None
    if record['state'] == 'RECEIVED' and down(event, now):
        if not event.get('job_id') or type(event.get('generation')) is not int or event['generation'] < 1:
            return workflow.store.save(event['event_id'], state='HOLD', action='HOLD', reason='vpn_execution_identity_missing')
        fence = workflow.store.fencing_record(event['job_id'])
        marker = fence.get('vpn_failure_stop') or {}
        root = lookup(workflow.store, marker.get('event_id')) if marker.get('event_id') else None
        if (root and root['event']['event_id'] != event['event_id'] and root['state'] == 'HOLD'
                and root.get('vpn_stop_requested') and marker.get('from_generation') == event['generation']
                and marker.get('cluster') == event['cluster'] and fence.get('generation') == event['generation'] + 1):
            previous = lookup(workflow.store, root.get('vpn_latest_down_event_id')) or root
            if timestamp(event['site_evidence']['observed_at']) > timestamp(previous['event']['site_evidence']['observed_at']):
                workflow.store.save(root['event']['event_id'], vpn_latest_down_event_id=event['event_id'],
                                    vpn_recovery_event_id=None, vpn_stable_since=None)
            return workflow.store.save(event['event_id'], state='IGNORED', action='NONE',
                                        reason='vpn_repeated_down', related_event_id=root['event']['event_id'])
        record = workflow.store.save(event['event_id'], state='HOLD', action='HOLD', reason='vpn_management_path_down',
                                     vpn_stop_pending=True)
    if record.get('state') != 'HOLD' or not record.get('vpn_stop_pending'):
        return None
    if record.get('explicit_cancel_request') or record.get('relocation_cancelled') is not None:
        return record
    if not record.get('vpn_stop_requested'):
        try:
            return stop(workflow, record, now)
        except RecoveryBlocked as exc:
            return workflow.store.save(event['event_id'], vpn_blocked=str(exc))
    recovery_id = record.get('vpn_recovery_event_id')
    if not recovery_id:
        return record
    normalization = lookup(workflow.store, recovery_id)
    latest_down = lookup(workflow.store, record.get('vpn_latest_down_event_id')) or record
    if not normalization or not recovered(normalization['event'], latest_down['event'], now):
        return record
    placement = workflow.store.placement(event['job_id'])
    terminal = placement.get('terminal_execution') or {}
    stopped_generations = {event['generation'], event['generation'] + 1}
    if placement.get('user_stop_generation') in stopped_generations or (
            terminal.get('generation') in stopped_generations and terminal.get('type') in ('job.completed', 'job.cancelled', 'job.stopped')):
        return workflow.store.save(event['event_id'], vpn_blocked='execution intentionally ended')
    if whole(placement.get('placement_generation')) and placement['placement_generation'] > event['generation']:
        return workflow.store.save(event['event_id'], vpn_blocked='new execution placement already observed')
    fence = workflow.store.fencing_record(event['job_id'])
    if (fence.get('recovery_id') != event['event_id'] or fence.get('generation') != event['generation'] + 1
            or fence.get('recovery_phase') != 'GENERATION_ADVANCED'):
        return workflow.store.save(event['event_id'], vpn_blocked='VPN recovery authority changed')
    connection = workflow.executor.vpn_worker_ready(record['vpn_stop_event'])
    if not connection:
        return workflow.store.save(event['event_id'], vpn_stable_since=None)
    since = record.get('vpn_stable_since')
    if since is None or connection != record.get('vpn_connection_identity'):
        return workflow.store.save(event['event_id'], vpn_stable_since=now, vpn_connection_identity=connection)
    if now - since < settings['stable_seconds']:
        return record
    if fence.get('recovery_resume_gen') is None:
        return workflow.store.save(event['event_id'], vpn_blocked='VPN restart requires an approved checkpoint')
    # Newer contradictory evidence invalidates readiness, even when the linked
    # normalization was delivered late. Inbox scans are consistent/paginated.
    recovered_at = timestamp(normalization['event']['site_evidence']['observed_at'])
    related = [other['event'] for other in workflow.store.records()
               if other['event'].get('event_id') != event['event_id']
               and all(other['event'].get(k) == event.get(k) for k in ('job_id', 'generation', 'cluster'))]
    from recovery.init_failure import stop_required
    if any(other.get('suggested_action') == 'refuse' or (
            stop_required(other) and other.get('jobset_uid') == record['vpn_stop_event']['jobset_uid'])
           for other in related):
        return workflow.store.save(event['event_id'], vpn_blocked='separate code/configuration failure requires repair')
    if any(down(other, now) and timestamp(other['site_evidence']['observed_at']) > recovered_at
           for other in related):
        return workflow.store.save(event['event_id'], vpn_stable_since=None, vpn_blocked='VPN went down again')
    return transition(workflow.store, record, state='CLAIMED', action='RETRY_GROUP', recovery_action='RETRY_GROUP',
        vpn_resume_approved=True, vpn_stop_pending=False, reason='VPN recovered and worker connection verified',
        stage='CLAIMED', waiting_phase='CLAIMED', budget_stage='CLAIMED', stage_started_at=now, api_attempts=0,
        published=False, publish_next_at=0, result_sequence=int(record.get('result_sequence', 0)) + 1)
