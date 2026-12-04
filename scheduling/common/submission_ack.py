"""NEW_RUN_SUBMITTED barrier: pure validation against current manager objects."""
import json

ANNOTATION = 'devoops/recovery-submission-recorded'
REQUEST = 'devoops/recovery-request'


def ready(jobset, request, *, owner_uid=None):
    meta, rrmeta = jobset.get('metadata', {}), request.get('metadata', {})
    ann, rrann = meta.get('annotations') or {}, rrmeta.get('annotations') or {}
    spec = request.get('spec', {})
    progress = request.get('status', {}).get('recoveryProgress') or {}
    if (request.get('status', {}).get('phase') in ('Cancelled', 'Duplicate', 'Failed')
            or rrann.get('devoops/recovery-cancel') or rrann.get('devoops/recovery-stop-recorded') != 'true'
            or progress.get('phase') != 'NEW_RUN_SUBMITTED'):
        return False
    try:
        ack = json.loads(rrann.get(ANNOTATION, ''))
    except (ValueError, TypeError):
        return False
    rid, uid, name = ann.get('devoops/recovery-id'), meta.get('uid'), meta.get('name')
    generation = (meta.get('labels') or {}).get('devoops/generation')
    if (not all(isinstance(v, str) and v for v in (rid, uid, name, rrmeta.get('uid')))
            or not isinstance(generation, str) or not generation.isdecimal() or int(generation) < 2
            or (owner_uid is not None and owner_uid != uid)):
        return False
    gen = int(generation)
    suffix = f'-g{gen:04d}'
    if not name.startswith('job-') or not name.endswith(suffix):
        return False
    old = name[:-len(suffix)] + f'-g{gen-1:04d}'
    namespace = meta.get('namespace')
    expected = dict(version=1, recovery_id=rid, generation=gen,
                    jobset_name=name, jobset_uid=uid, rr_uid=rrmeta['uid'])
    return (isinstance(ack, dict) and type(ack.get('generation')) is int
            and type(ack.get('version')) is int and ack == expected
            and rrmeta.get('namespace') == namespace
            and (not ann.get(REQUEST) or ann[REQUEST] == rrmeta.get('name'))
            and spec.get('requestId') == rid and spec.get('jobRef') == f'{namespace}/{old}'
            and spec.get('toGeneration', gen) == gen
            and progress.get('requestId') == rid
            and type(progress.get('fromGeneration')) is int and type(progress.get('toGeneration')) is int
            and progress.get('fromGeneration') == gen-1 and progress.get('toGeneration') == gen
            and progress.get('newJobSet') == {'name':name, 'uid':uid})
