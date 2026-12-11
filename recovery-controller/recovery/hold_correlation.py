"""Related init/infra HOLD evidence is one open incident, not a second recovery.

The event ID remains immutable. This deliberately does not merge arbitrary HOLDs
just because a job ID happens to match.
"""
import hashlib
import json

from recovery.evidence import whole
from recovery.init_failure import nontransient
from recovery.init_wait import classifier_event, same_execution


def family(event):
    if nontransient(event):
        return 'init'
    if (classifier_event(event) and event.get('source') == 'pod'
            and event.get('category') == 'infra' and event.get('suggested_action') == 'hold'):
        return 'classifier'
    return None


def group_key(record, values):
    event = record['event']
    if (record.get('state') != 'RECEIVED' or record.get('relocation_request')
            or not family(event) or not event.get('job_id')
            or not whole(event.get('generation')) or event['generation'] < 1
            or event.get('cluster') not in ('eks-a', 'eks-b', 'eks-c')):
        return None
    # Do not hide missing/unverified identities behind another incident.
    if family(event) == 'init':
        if (values.get('failure_class', record.get('failure_class')) != 'INIT_NON_TRANSIENT_FAILURE'
                or not event.get('pod_uid') or not event.get('jobset_uid')):
            return None
    scope = [event['cluster'], event['job_id'], int(event['generation'])]
    return 'hold-group#init-infra#' + hashlib.sha256(json.dumps(scope).encode()).hexdigest()


def open_hold(record):
    return (record.get('state') == 'HOLD' and not record.get('relocation_request')
            and not record.get('hold_configuration_retry') and not record.get('hold_recheck_retired'))


def related(current, held):
    left, right = current['event'], held['event']
    if (not open_hold(held) or not same_execution(left, right)
            or not family(left) or not family(right) or family(left) == family(right)):
        return False
    if family(right) == 'init' and held.get('failure_class') != 'INIT_NON_TRANSIENT_FAILURE':
        return False
    # Never correlate two explicitly different Pods/JobSets/nodes.
    return all(not left.get(key) or not right.get(key) or left[key] == right[key]
               for key in ('pod_uid', 'jobset_uid', 'node'))


def linked_init(record):
    """Controller-validated init facts; never borrow a UID from an arbitrary classifier."""
    source = record.get('related_init_failure')
    if (family(record['event']) == 'classifier' and isinstance(source, dict)
            and nontransient(source) and same_execution(record['event'], source)
            and source.get('pod_uid') and source.get('jobset_uid')):
        return source
    return None


def retry_event(record, event):
    source = linked_init(record)
    if source and record.get('hold_configuration_retry') is True:
        # Only an explicit scoped operator approval may turn the retained init
        # evidence into a retry. Preserve the incident/recovery ID and raw event.
        event = dict(source, event_id=event['event_id'])
    return event


def canonical_init_hold(record):
    """Prefer verified non-transient init evidence, retaining the original incident."""
    source = linked_init(record)
    if (not source or record.get('state') != 'HOLD'
            or (record.get('relocation_request') and not record.get('init_stop_requested'))
            or record.get('hold_configuration_retry') or record.get('hold_recheck_retired')
            or record.get('reason') not in ('HOLD', 'classifier_hold')):
        return {}
    from recovery.init_failure import decision
    init = decision(source)
    if init['failure_class'] != 'INIT_NON_TRANSIENT_FAILURE':
        return {}
    changes = dict(reason=init['reason'], hold_reason_code='init_non_transient_failure',
                   failure_class=init['failure_class'], init_failure_class=init['failure_class'],
                   stopped_stage='CKPT_INIT', previous_hold_reason=record.get('reason'))
    if isinstance(record.get('hold_diagnostic'), dict):
        changes['hold_diagnostic'] = dict(record['hold_diagnostic'], reason_code='init_non_transient_failure',
                                         last_check='init_non_transient_failure', stage='CKPT_INIT')
    return changes
