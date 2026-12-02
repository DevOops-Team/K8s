"""Diagnostic snapshot for a HOLD transition. Never used as recovery evidence."""


_WAIT_EVIDENCE = {
    'training progress evidence required': 'training_progress',
    'successful progress evidence required': 'training_progress',
    'verified restore and first completed step required': 'restore_and_first_step',
    'placement evidence required': 'placement',
    'fresh placement evidence required': 'placement',
    'current recovery/generation/cluster/JobSet evidence required': 'current_recovery_identity',
    'fresh evidence timestamps required': 'evidence_provenance',
    'evidence clock order invalid': 'evidence_provenance',
}


def snapshot(previous, changes, now):
    event = previous.get('event', {})
    stage = (changes.get('stopped_stage') or changes.get('stage') or previous.get('waiting_phase')
             or previous.get('stage') or previous.get('budget_stage') or previous.get('state'))
    reason = changes['hold_reason_code']
    wait = changes.get('resume_wait_reason')
    if wait not in _WAIT_EVIDENCE:
        wait = changes.get('reason')
    evidence = _WAIT_EVIDENCE.get(wait)
    if reason == 'stage_timeout' and stage in ('REQUESTED', 'GENERATION_ADVANCED'):
        evidence = 'old_execution_stop'
    elif reason == 'stage_timeout' and stage == 'OLD_RUN_STOPPED':
        evidence = 'new_jobset_submission'
    elif reason == 'unclassified_job_failure':
        evidence = 'fault_classification'
    elif reason == 'restore_or_training_failed':
        evidence = 'training_progress'

    diagnostic = {
        'schema_version': 1, 'recorded_at': now, 'stage': stage,
        'reason_code': reason, 'blocking_evidence': evidence,
        'last_check': wait if wait in _WAIT_EVIDENCE else reason,
    }
    for field, value in (
        ('source_generation', event.get('generation')),
        ('target_generation', previous.get('generation')),
        ('relocation_request', previous.get('relocation_request')),
    ):
        if value is not None:
            diagnostic[field] = value
    return diagnostic
