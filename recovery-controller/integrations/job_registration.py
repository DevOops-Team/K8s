"""Register recovery job metadata from job.lifecycle (GPU-276; producers GPU-271, GPU-275).

The Backend metadata API is gone (GPU-246). The data owners now publish what the
recovery table `job#<id>` needs:

  job.submitted (source backend)  payload jobset_uri, jobset_sha256, gpus
                                  -> the submitted original (S3 object + hash) and GPU count
  job.placement (job-watcher)     payload placement_cluster, active_nodes, placement_generation,
                                  observed_at, jobset_uid (manager JobSet metadata.uid)
                                  -> where the current generation actually runs

A placement of a recovery-made generation (payload recovery_id) is not registration:
it is placement evidence for COMPLETED and is only accepted when evidence_policy
placement_producers lists "job-watcher" (the topic carries no producer authentication).
job-watcher sends it once per cluster/node change, so (a) its age is judged at receipt
(received_at - observed_at <= max_age), not at every assessment, and (b) one that arrives
before fencing records relocator's NEW_RUN_SUBMITTED is kept in job#ID
pending_recovery_placement and projected by the worker loop once fencing is ready.

Malformed or conflicting messages never overwrite stored data. They are logged and
committed so one bad message cannot stop the shared job.lifecycle consumer.
"""
import json
import re
import time
from urllib.parse import urlsplit

from integrations.dynamodb import RecoveryBlocked

CLUSTERS = ('eks-a', 'eks-b', 'eks-c')
WATCHER = 'job-watcher'


def _log(**fields):
    print(json.dumps(dict(component='job-registration', **fields), ensure_ascii=False), flush=True)


def _identity(envelope):
    job_id, generation = envelope.get('job_id'), envelope.get('generation')
    if (type(envelope.get('schema_version')) is not int or envelope['schema_version'] != 1
            or not isinstance(job_id, str) or not re.fullmatch(r'[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?', job_id)
            or len(job_id) > 230 or type(generation) is not int or generation < 1
            or not isinstance(envelope.get('event_id'), str) or not envelope['event_id']):
        raise ValueError('job_id, generation, event_id and schema_version 1 required')
    payload = envelope.get('payload')
    if not isinstance(payload, dict):
        raise ValueError('payload required')
    return job_id, generation, payload


def submitted_original(envelope):
    """Backend job.submitted -> registration fields, or None when it carries no original hash."""
    job_id, generation, payload = _identity(envelope)
    if envelope.get('source') != 'backend' or 'jobset_sha256' not in payload:
        return None  # job-watcher resubmissions and older Backend images carry no hash.
    digest, uri, gpus = payload.get('jobset_sha256'), payload.get('jobset_uri'), payload.get('gpus')
    parts = urlsplit(uri if isinstance(uri, str) else '')
    if (parts.scheme != 's3' or not parts.netloc or parts.username or parts.password
            or parts.path != f'/code/{job_id}/jobset.json' or parts.query or parts.fragment):
        raise ValueError('canonical s3://<bucket>/code/<job_id>/jobset.json URI required')
    if not isinstance(digest, str) or not re.fullmatch('[a-f0-9]{64}', digest):
        raise ValueError('lowercase hex jobset_sha256 required')
    if type(gpus) is not int or not 1 <= gpus <= 4:
        raise ValueError('gpus must be 1..4')
    if payload.get('jobset_name') != f'job-{job_id}-g{generation:04d}':
        raise ValueError('jobset_name must match job_id and generation')
    fields = dict(job_id=job_id, jobset_uri=uri, jobset_sha256=digest, gpu_count=gpus,
                  event_id=envelope['event_id'])
    if 'checkpoint_every_steps' in payload:
        interval = payload['checkpoint_every_steps']
        if type(interval) is not int or interval < 1:
            raise ValueError('checkpoint_every_steps must be a positive integer')
        fields['checkpoint_every_steps'] = interval
    if 'ff_test' in payload:  # ADR-55: test name (JobSet label devoops/ff-test) for criterion flags
        from integrations.feature_flags import valid_ff_test
        if not valid_ff_test(payload['ff_test']):
            raise ValueError('ff_test must be a lowercase DNS label')
        fields['ff_test'] = payload['ff_test']
    return fields


def initial_jobset(envelope):
    job_id, generation, payload = _identity(envelope)
    if envelope.get('source') != WATCHER:
        raise ValueError('job.placed is a job-watcher event')
    if generation != 1 or payload.get('recovery_id'):
        return None
    cluster, uid = envelope.get('cluster'), payload.get('jobset_uid')
    if (cluster not in CLUSTERS or payload.get('cluster') != cluster
            or payload.get('jobset_name') != f'job-{job_id}-g0001'
            or not isinstance(uid, str) or not uid.strip() or len(uid) > 128):
        raise ValueError('invalid first JobSet identity')
    return job_id, dict(generation=generation, cluster=cluster, jobset_uid=uid,
                        jobset_name=payload['jobset_name'], event_id=envelope['event_id'])


def actual_placement(envelope):
    """job-watcher job.placement -> placement fields (validated like the dispatcher annotation)."""
    job_id, generation, payload = _identity(envelope)
    if envelope.get('source') != WATCHER:
        raise ValueError('job.placement is a job-watcher event')
    nodes, cluster = payload.get('active_nodes'), payload.get('placement_cluster')
    uid, observed = payload.get('jobset_uid'), payload.get('observed_at')
    if payload.get('placement_generation') != generation:
        raise ValueError('placement_generation must equal the envelope generation')
    if payload.get('jobset_name') != f'job-{job_id}-g{generation:04d}':
        raise ValueError('jobset_name must match job_id and generation')
    if cluster not in CLUSTERS:
        raise ValueError('placement_cluster must be a known worker cluster')
    # Element types first: set() of an unhashable element would raise TypeError.
    if (not isinstance(nodes, list) or not nodes
            or any(not isinstance(n, str) or not n.strip() or len(n) > 253 for n in nodes)
            or len(set(nodes)) != len(nodes)):
        raise ValueError('distinct active_nodes required')
    if not isinstance(uid, str) or not uid.strip() or len(uid) > 128:
        raise ValueError('manager jobset_uid required')
    if type(observed) is not int or observed <= 0:
        raise ValueError('observed_at must be Unix seconds')
    recovery_id = payload.get('recovery_id')
    if recovery_id is not None and (not isinstance(recovery_id, str) or not recovery_id):
        raise ValueError('recovery_id must be a non-empty string')
    return dict(job_id=job_id, generation=generation, cluster=cluster, active_nodes=sorted(nodes),
                jobset_uid=uid, observed_at=observed, recovery_id=recovery_id,
                event_id=envelope['event_id'])


def terminal_execution(envelope):
    if envelope.get('source') != WATCHER:
        return None
    job_id,generation,payload = _identity(envelope)
    uid = payload.get('jobset_uid')
    if not isinstance(uid,str) or not uid.strip() or len(uid)>128:
        raise ValueError('terminal execution manager JobSet UID required')
    if envelope['type']=='job.cancelled' and payload.get('reason') not in ('user','user_stop'):
        raise ValueError('explicit user cancellation reason required')
    return dict(job_id=job_id,generation=generation,jobset_uid=uid,event_id=envelope['event_id'],kind=envelope['type'])


class JobRegistry:
    def __init__(self, store, evidence_writer=None, evidence_policy=None, clock=time.time):
        from recovery.evidence import policy_config
        self.store, self.writer, self.clock = store, evidence_writer, clock
        self.policy = policy_config(evidence_policy)

    def ingest(self, envelope, *, unplaced_only=False):
        """Return what happened. Never raises for bad content (logged, then committed)."""
        kind = envelope.get('type')
        parse = {'job.submitted': submitted_original, 'job.placement': actual_placement, 'job.placed': initial_jobset,
                 'job.completed':terminal_execution,'job.cancelled':terminal_execution}.get(kind)
        if parse is None:
            return 'ignored'
        try:
            fields = parse(envelope)
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            # Any malformed content is rejected here; it must never wedge the consumer.
            return self.rejected(envelope, kind, exc)
        if fields is None:
            return 'ignored'
        try:
            if kind in ('job.completed','job.cancelled'):
                if unplaced_only:
                    fields['unplaced_only'] = True
                return 'terminal' if self.store.record_terminal_execution(**fields) else 'stale'
            if kind == 'job.submitted':
                return 'registered' if self.store.register_original(**fields) else 'conflict'
            if kind == 'job.placed':
                return 'registered' if self.store.register_initial_jobset(*fields) else 'conflict'
            if fields['recovery_id']:
                return self.recovery_placement(fields)
            return 'registered' if self.store.register_placement(**fields) else 'stale'
        except (ValueError, RecoveryBlocked) as exc:
            return self.rejected(envelope, kind, exc)

    @staticmethod
    def rejected(envelope, kind, exc):
        _log(event_id=envelope.get('event_id'), type=kind, result='rejected',
             error_type=type(exc).__name__, reason=str(exc)[:256])
        return 'rejected'

    def recovery_placement(self, fields):
        if self.writer is None or WATCHER not in self.policy['placement_producers']:
            return 'ignored'  # Not a trusted placement producer in this deployment.
        message = dict(schema_version=1, kind='placement', job_id=fields['job_id'],
                       recovery_id=fields['recovery_id'], jobset_uid=fields['jobset_uid'],
                       event_id=fields['event_id'], generation=fields['generation'],
                       cluster=fields['cluster'], active_nodes=fields['active_nodes'],
                       observed_at=fields['observed_at'])
        received = int(self.clock())
        try:
            return 'evidence' if self.project(message, received) else 'stale'
        except ValueError:
            if not self.fencing_not_ready(message):
                raise
        # job-watcher sends this only once: keep it until fencing has the new JobSet.
        self.store.defer_recovery_placement(message['job_id'], message, received)
        return 'deferred'

    def project(self, message, received):
        return self.writer.write(message, authenticated_producer=WATCHER, received_at=received)

    def fencing_not_ready(self, message):
        """Same recovery and generation, but relocator's NEW_RUN_SUBMITTED is not projected yet."""
        fence = self.store.fencing_record(message['job_id'])
        return (fence.get('recovery_id') == message['recovery_id']
                and fence.get('generation') == message['generation']
                and (fence.get('recovery_phase') in ('GENERATION_ADVANCED', 'OLD_RUN_STOPPED')
                     or not fence.get('new_jobset_uid')))

    def reconcile(self, record):
        """Retry a deferred recovery placement for this active recovery (worker loop)."""
        event = record.get('event', {})
        if (self.writer is None or record.get('state') not in ('REQUESTED', 'SUBMITTED', 'RESUMING', 'HOLD')
                or not event.get('job_id')):
            return False
        from integrations.fencing_input import normalise
        pending = self.store.placement(event['job_id']).get('pending_recovery_placement')
        if not isinstance(pending, dict) or not isinstance(pending.get('message'), dict):
            return False
        pending = normalise(pending)
        message = pending['message']
        if message.get('recovery_id') != event.get('event_id'):
            return False  # Belongs to another recovery; that recovery's loop handles it.
        try:
            self.project(message, pending['received_at'])
        except (ValueError, RecoveryBlocked) as exc:
            if self.fencing_not_ready(message):
                return False
            _log(event_id=message.get('event_id'), type='job.placement', result='rejected',
                 error_type=type(exc).__name__, reason=str(exc)[:256])
        self.store.clear_recovery_placement(event['job_id'], message['event_id'])
        return True
