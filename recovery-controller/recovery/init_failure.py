"""ckpt-init failure adapter and conservative recovery decisions (no worker API calls)."""
import hashlib
import json
import re
from decimal import Decimal

POLICY = {
    2: ('HOLD', 'GENERATION_MISMATCH', 'init generation mismatch; do not take execution authority'),
    3: ('HOLD', 'OWNER_CONFLICT', 'init owner claim denied; do not take execution authority'),
    4: ('RETRY_GROUP', 'TRANSIENT_CONNECTION', 'init connection retries exhausted; bounded group retry'),
    5: ('HOLD', 'CONFIG_MISMATCH', 'init configuration mismatch requires correction'),
    6: ('HOLD', 'REGISTRATION_MISSING', 'init fencing registration missing; do not create it'),
    7: ('RETRY_GROUP', 'CHECKPOINT_CORRUPT', 'restore previous approved checkpoint, or restart from scratch if absent/corrupt'),
}


def _integer(value):
    # DynamoDB resource reads integer attributes as Decimal after inbox persistence.
    return (not isinstance(value, bool) and isinstance(value, (int, Decimal))
            and value == int(value))


def failure_detail(value):
    """Preserve retry hints and allowlisted display codes, never raw SDK error text."""
    if not isinstance(value, dict):
        return None
    result = {}
    if 'transient' in value:
        hint = value['transient']
        result['transient'] = hint if type(hint) is bool else None
    codes = {
        'access_denied': r'AccessDenied|Forbidden|(?<![0-9])403(?![0-9])',
        'credentials_invalid': r'ExpiredToken|InvalidAccessKeyId|SignatureDoesNotMatch',
        'object_missing': r'NoSuchKey|NoSuchBucket|(?<![0-9])404(?![0-9])',
        'connection_failed': r'EndpointConnectionError|ConnectTimeoutError|ReadTimeoutError|ConnectionClosedError',
    }
    raw = value.get('error')
    for code, pattern in codes.items():
        if value.get('error_code') == code or (isinstance(raw, str) and re.search(pattern, raw[:4096])):
            result['error_code'] = code
            break
    return result


def diagnostic_code(event):
    """Display-only facts. Never changes retry/stop decisions."""
    if event.get('component') != 'ckpt-init':
        return None
    reason = event.get('init_reason')
    exact = {'world_size_mismatch': (5, 'init_world_size_mismatch'),
             'config_mismatch': (5, 'init_config_mismatch'),
             'no_item': (6, 'init_registration_missing'),
             'ddb_unreachable': (4, 'init_ddb_connection_failed'),
             'generation_mismatch': (2, 'init_generation_mismatch'),
             'owner_claim_failed': (3, 'init_owner_conflict'),
             'download_stalled': (4, 'init_download_stalled'),
             'download_too_slow': (4, 'init_download_too_slow'),
             'corrupt': (7, 'init_checkpoint_corrupt')}
    if reason in exact and event.get('exit_code') == exact[reason][0]:
        return exact[reason][1]
    if event.get('exit_code') != 4:
        return None
    detail = event.get('detail') or {}
    if not isinstance(detail, dict):
        return None
    if reason == 'download_failed':
        code = {'access_denied': 'init_s3_access_denied',
                'credentials_invalid': 'init_s3_credentials_invalid',
                'object_missing': 'init_s3_object_missing',
                'connection_failed': 'init_s3_connection_failed'}.get(detail.get('error_code'))
        if code:
            return code
        if detail.get('transient') is True:
            return 'init_download_transient'
    if nontransient(event):
        return 'init_nontransient_unknown'
    return None


def record_diagnostic_code(record):
    from recovery.hold_correlation import linked_init
    return diagnostic_code(linked_init(record) or record['event'])


def nontransient(event):
    detail = event.get('detail')
    return (event.get('component') == 'ckpt-init' and event.get('exit_code') == 4
            and isinstance(detail, dict) and detail.get('transient') is False)


def stop_required(event):
    """Stop only identified non-transient connection failures or config mismatch.

    Authority/registration errors (2/3/6) must never fence a different execution.
    """
    return (event.get('component') == 'ckpt-init' and
            (nontransient(event) or event.get('exit_code') == 5))


def verified_identity(event, fence, placement):
    generation, cluster = event['generation'], event['cluster']
    if (not fence or fence.get('generation') != generation
            or fence.get('owner', cluster) != cluster):
        return False
    if fence.get('recovery_id'):
        expected = fence.get('new_jobset_uid')
        return fence.get('owner') == cluster and expected == event['jobset_uid']
    if placement.get('placement_generation') == generation:
        return placement.get('cluster') == cluster and placement.get('jobset_uid') == event['jobset_uid']
    identity = placement.get('initial_jobset_identity') or {}
    return (generation == 1 and identity.get('generation') == generation
            and identity.get('cluster') == cluster and identity.get('jobset_uid') == event['jobset_uid'])


def decision(event):
    if event.get('component') != 'ckpt-init':
        return None
    code = event.get('exit_code')
    if not _integer(code) or code not in POLICY:
        raise ValueError('ckpt-init exit_code must be one of 2,3,4,5,6,7')
    if not all(isinstance(event.get(key), str) and event[key].strip()
               for key in ('job_id',)):
        raise ValueError('ckpt-init requires job_id')
    if not _integer(event.get('generation')) or event['generation'] < 1:
        raise ValueError('ckpt-init requires a positive integer generation')
    if not all(isinstance(event.get(key), str) and event[key].strip()
               for key in ('jobset_uid', 'pod_uid')):
        return dict(action='HOLD', failure_class='INIT_IDENTITY_MISSING',
                    reason='ckpt-init requires pod_uid and jobset_uid from the producer')
    if code == 4 and 'detail' in event:
        detail = event['detail']
        if (not isinstance(detail, dict)
                or ('transient' in detail and type(detail['transient']) is not bool)):
            return dict(action='HOLD', failure_class='INIT_FAILURE_DETAIL_INVALID',
                        reason='init transient hint must be a boolean; inspect failure details before retry')
        if detail.get('transient') is False:
            return dict(action='HOLD', failure_class='INIT_NON_TRANSIENT_FAILURE',
                        reason='init failure is not transient; verify permissions and configuration before retry')
    if code == 7:
        checkpoint = event.get('checkpoint')
        if (not isinstance(checkpoint, dict)
                or not _integer(checkpoint.get('generation'))
                or not 1 <= checkpoint['generation'] <= event['generation']
                or not _integer(checkpoint.get('step')) or checkpoint['step'] < 0):
            return dict(action='HOLD', failure_class='CHECKPOINT_CORRUPT',
                        reason='code 7 requires the failed checkpoint generation and step')
    action, classification, reason = POLICY[code]
    return dict(action=action, failure_class=classification, reason=reason)


def collect(pod, *, cluster, job_id, generation, jobset_uid, checkpoint=None):
    """Called by a trusted Pod-status producer; never derives identity from arbitrary logs.

    The caller must verify Pod -> Job -> JobSet ownership/UID and may provide the actual
    attempted checkpoint for legacy Pods without a termination message. Current terminated status only; not lastState.
    """
    meta = pod.get('metadata', {})
    if meta.get('namespace') != 'training' or not meta.get('uid'):
        raise ValueError('expected an identified training Pod')
    labels = meta.get('labels', {})
    if labels.get('devoops/job-id') != job_id or labels.get('devoops/generation') != str(generation):
        raise ValueError('Pod labels do not match the verified job identity')
    statuses = [s for s in pod.get('status', {}).get('initContainerStatuses', [])
                if s.get('name') == 'ckpt-init']
    if len(statuses) != 1:
        return None
    terminated = statuses[0].get('state', {}).get('terminated')
    if not terminated or terminated.get('exitCode') == 0:
        return None
    signature = ':'.join((meta['uid'], str(terminated.get('exitCode')),
                          str(terminated.get('containerID', '')), str(terminated.get('finishedAt', ''))))
    event = dict(event_id='ckpt-init-' + hashlib.sha256(signature.encode()).hexdigest()[:40],
                 component='ckpt-init', exit_code=terminated.get('exitCode'), cluster=cluster,
                 job_id=job_id, generation=generation, jobset_uid=jobset_uid, pod_uid=meta['uid'],
                 node=pod.get('spec', {}).get('nodeName'), category='app')
    message = terminated.get('message')
    if message:
        checkpoint = None
        try:
            report = json.loads(message)
        except (ValueError, TypeError, RecursionError):
            report = None
        if isinstance(report, dict) and report.get('exit_code', event['exit_code']) == event['exit_code']:
            if 'detail' in report:
                event['detail'] = failure_detail(report['detail'])
            reason = report.get('reason')
            allowed_reasons = {
                2: ('generation_mismatch',),
                3: ('owner_claim_failed',),
                4: ('ddb_unreachable', 'download_failed'),
                5: ('config_mismatch', 'world_size_mismatch'),
                6: ('no_item',),
                7: ('corrupt',),
            }
            if reason in allowed_reasons.get(event['exit_code'], ()):
                event['init_reason'] = reason
                gen, step = report.get('checkpoint_gen'), report.get('checkpoint_step')
                if (type(gen) is int and 1 <= gen <= generation
                        and type(step) is int and step >= 0):
                    checkpoint = dict(generation=gen, step=step)
    if checkpoint is not None:
        event['checkpoint'] = checkpoint
    decision(event)
    return event

