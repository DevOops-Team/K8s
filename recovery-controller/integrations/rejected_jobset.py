"""Project a refusal onto its management JobSet; this never requests a retry."""
import re
from urllib.error import HTTPError
from recovery.evidence import whole

STATE = 'devoops/recovery-state'
EVENT_ID = 'devoops/recovery-event-id'
GENERATION = 'devoops/recovery-generation'
REASON = 'devoops/recovery-reason'


def project(client, record, fence, placement):
    if record.get('state') != 'REJECTED':
        return 'skipped_non_rejected'
    event = record['event']
    job, generation = event.get('job_id'), event.get('generation')
    if (not isinstance(job, str) or not re.fullmatch(r'[a-z0-9]+(?:-[a-z0-9]+)*', job)
            or not whole(generation) or generation < 1 or not event.get('event_id')):
        return 'skipped_invalid_identity'
    generation = int(generation)
    if ((fence.get('generation') is not None and fence['generation'] != generation)
            or (whole(placement.get('placement_generation')) and placement['placement_generation'] > generation)):
        return 'skipped_stale_generation'
    name = f'job-{job}-g{generation:04d}'
    if len(name) > 63:
        return 'skipped_invalid_identity'
    path = f'/apis/jobset.x-k8s.io/v1alpha2/namespaces/{client.namespace}/jobsets/{name}'
    try:
        existing = client.transport('GET', path)
    except HTTPError as exc:
        if exc.code == 404:
            return 'skipped_missing_jobset'
        raise
    meta = existing.get('metadata', {})
    labels = meta.get('labels') or {}
    expected_uid = event.get('jobset_uid')
    if placement.get('placement_generation') == generation:
        if expected_uid and placement.get('jobset_uid') and expected_uid != placement['jobset_uid']:
            return 'skipped_identity_mismatch'
        expected_uid = expected_uid or placement.get('jobset_uid')
    if (meta.get('name') != name or meta.get('namespace') != client.namespace
            or labels.get('devoops/job-id') != job
            or labels.get('devoops/generation') != str(generation)
            or not meta.get('uid') or not meta.get('resourceVersion')
            or (expected_uid and meta['uid'] != expected_uid)
            or meta.get('deletionTimestamp')):
        return 'skipped_identity_mismatch'
    annotations = {STATE: 'REJECTED', EVENT_ID: event['event_id'],
                   GENERATION: str(generation), REASON: str(record.get('reason') or 'NEEDS_CONFIG_FIX')[:1024]}
    current = meta.get('annotations') or {}
    # A refusal is terminal for this execution. Do not oscillate between two
    # refusal events for the same JobSet or overwrite another decision's marker.
    if current.get(STATE):
        if current.get(STATE) == 'REJECTED' and current.get(GENERATION) == str(generation):
            return 'already_recorded'
        return 'skipped_existing_decision'
    # Both preconditions guard deletion/recreation and concurrent metadata writes.
    client.transport('PATCH', path, {'metadata': {'uid': meta['uid'],
        'resourceVersion': meta['resourceVersion'], 'annotations': annotations}})
    return 'recorded'


def due(record, now):
    return (record.get('state') == 'REJECTED' and (not record.get('rejected_jobset_done') or not record.get('rejected_execution_done'))
            and now >= int(record.get('rejected_jobset_next_at', 0)))


def deliver(runner, record, now):
    if not getattr(runner.workflow, 'execute', False) or not due(record, now):
        return record
    rid = record['event']['event_id']
    try:
        # Reread durable state: never project a stale scan after explicit cancel.
        record = runner.store.get(rid)
        if not due(record, now):
            return record
        if not record.get('rejected_execution_done'):
            outcome = runner.store.mark_execution_rejected(record['event'], record.get('reason'))
            record = runner.store.save(rid, rejected_execution_done=True,
                                       rejected_execution_outcome=outcome)
            if outcome in ('stale_generation', 'recovery_already_started', 'execution_identity_mismatch'):
                return runner.store.save(rid, rejected_jobset_done=True,
                    rejected_jobset_outcome='skipped_' + outcome, rejected_jobset_at=now)
        if record.get('rejected_jobset_done'):
            return record
        client = runner.workflow.executor
        job = record['event'].get('job_id')
        outcome = (project(client, record, runner.store.fencing_record(job), runner.store.placement(job))
                   if job else 'skipped_invalid_identity')
    except Exception as exc:
        failures = int(record.get('rejected_jobset_errors', 0)) + 1
        return runner.store.save(rid, rejected_jobset_errors=failures,
            rejected_jobset_error=type(exc).__name__,
            rejected_jobset_next_at=now + min(300, 5 * 2 ** min(failures - 1, 6)))
    return runner.store.save(rid, rejected_jobset_done=True, rejected_jobset_outcome=outcome,
                             rejected_jobset_at=now, rejected_jobset_error=None)
