"""Kafka clients and durable event intake."""
import json
import os


JOB_LIFECYCLE_TOPIC = 'job.lifecycle'


def lifecycle_failure(envelope):
    if type(envelope.get('schema_version')) is not int or envelope['schema_version'] != 1:
        raise ValueError('job.init_failed requires schema_version 1')
    payload = envelope.get('payload')
    if not isinstance(payload, dict):
        raise ValueError('job.init_failed requires a payload')
    event = {key: envelope[key] for key in ('event_id', 'job_id', 'generation', 'cluster', 'node')
             if key in envelope}
    for key in ('job_id', 'generation', 'cluster', 'node'):
        if key in payload:
            if key in event and event[key] != payload[key]:
                raise ValueError(f'job.init_failed conflicting {key}')
            event[key] = payload[key]
    event.update(component='ckpt-init', category='app',
                 exit_code=payload.get('exit_code'), pod_uid=payload.get('pod_uid'),
                 jobset_uid=payload.get('jobset_uid'))
    if 'detail' in payload:
        from recovery.init_failure import failure_detail
        event['detail'] = failure_detail(payload['detail'])
    rank = payload.get('rank')
    if rank is not None:
        if type(rank) is not int or rank < 0:
            raise ValueError('job.init_failed rank must be a nonnegative integer')
        event['rank'] = rank
    reason = payload.get('reason')
    if isinstance(reason, str):
        event['init_reason'] = reason
    gen, step = payload.get('checkpoint_gen'), payload.get('checkpoint_step')
    if type(gen) is int and type(step) is int:
        event['checkpoint'] = {'generation': gen, 'step': step}
    return event


REGISTRATION_TYPES = ('job.submitted', 'job.placed', 'job.placement', 'job.completed')  # GPU-276: integrations/job_registration.py


def prepare_message(msg):
    """Parse and validate only; no inbox, registry or offset writes in this boundary."""
    def invalid_constant(value):
        raise ValueError('non-finite JSON number is not allowed')
    envelope = json.loads(msg.value(), parse_constant=invalid_constant)
    if not isinstance(envelope, dict):
        raise ValueError('Kafka envelope must be an object')
    lifecycle = msg.topic() == JOB_LIFECYCLE_TOPIC if hasattr(msg, 'topic') else False
    if lifecycle:
        if envelope.get('type') not in (
                'job.init_failed', 'job.failed', 'job.cancelled', 'job.stopped'):
            return envelope, None, True
        if envelope['type'] in ('job.cancelled', 'job.stopped'):
            from recovery.cancellation import lifecycle_stop
            event = lifecycle_stop(envelope)
        elif envelope['type'] == 'job.failed':
            if type(envelope.get('schema_version')) is not int or envelope['schema_version'] != 1:
                raise ValueError('job.failed requires schema_version 1')
            event = {key: envelope.get(key) for key in
                     ('event_id', 'job_id', 'generation', 'cluster', 'node')}
            if not event['job_id'] or type(event['generation']) is not int or event['generation'] < 1:
                raise ValueError('job.failed requires job_id and generation')
            event.update(component='job-watcher', lifecycle_type='job.failed',
                         suggested_action='hold', category='app')
        else:
            event = lifecycle_failure(envelope)
    else:
        event = envelope.get('payload', envelope)
        if not isinstance(event, dict):
            raise ValueError('Kafka recovery payload must be an object')
        if event.get('component') == 'job-stop':
            raise ValueError('stop events require the job.lifecycle topic')
        if isinstance(envelope.get('payload'), dict) and envelope.get('type') in (
                'fault.detected', 'fault.held', 'fault.reclassified'):
            event = dict(event, classification_type=envelope['type'],
                         classification_occurred_at=envelope.get('occurred_at'))
    headers = dict(msg.headers() or []) if hasattr(msg, 'headers') else {}
    version = headers.get('rule_version')
    if version:
        try:
            version = version.decode('utf-8') if isinstance(version, bytes) else version
        except UnicodeDecodeError:
            version = None  # Optional provenance must not discard a valid fault.
        if isinstance(version, str):
            event = dict(event, rule_version=version)
    from runtime.tracing import traceparent
    parent = traceparent(event.get('traceparent')) or traceparent(envelope.get('traceparent')) or traceparent(headers.get('traceparent'))
    if parent:
        event = dict(event, traceparent=parent)
    else:
        event = {key: value for key, value in event.items() if key not in ('traceparent', 'tracestate')}
    from recovery.workflow import validate_event
    validate_event(event)
    return envelope, event, lifecycle


def reject_message(msg, exc):
    """Keep replay coordinates and a digest in logs, never the raw payload."""
    import hashlib
    raw = msg.value()
    raw = raw.encode('utf-8') if isinstance(raw, str) else raw
    diagnostic = dict(component='kafka-intake', result='rejected',
                      error_type=type(exc).__name__, reason=str(exc)[:256],
                      payload_sha256=hashlib.sha256(raw or b'').hexdigest())
    for name in ('topic', 'partition', 'offset'):
        method = getattr(msg, name, None)
        value = method() if callable(method) else None
        if type(value) in (str, int):
            diagnostic[name] = value
    print(json.dumps(diagnostic, ensure_ascii=False), flush=True)


def accept_message(consumer, workflow, msg, registry=None):
    try:
        envelope, event, lifecycle = prepare_message(msg)
    except (ValueError, TypeError, KeyError, AttributeError, RecursionError) as exc:
        # Only pure input validation is caught. A valid event's storage failures
        # (even ValueError) must propagate and leave this offset uncommitted.
        reject_message(msg, exc)
        consumer.commit(message=msg, asynchronous=False)
        return False
    if event is None:
        if envelope.get('type') in REGISTRATION_TYPES and registry is not None:
            registry.ingest(envelope)
        consumer.commit(message=msg, asynchronous=False)
        return False
    if lifecycle and envelope['type'] == 'job.cancelled' and registry is not None:
        if event['cluster'] is None:
            registry.ingest(envelope, unplaced_only=True)
        else:
            registry.ingest(envelope)
    workflow.accept(event)
    consumer.commit(message=msg, asynchronous=False)
    return not lifecycle


def create_clients(config):
    from confluent_kafka import Consumer, Producer
    security = json.loads(os.environ.get('KAFKA_CLIENT_CONFIG_JSON','{}'))
    base = dict(security, **{'bootstrap.servers':config['kafka_bootstrap_servers']})
    consumer = Consumer(dict(base, **{'group.id':config['kafka_group_id'],
        'enable.auto.commit':False, 'enable.auto.offset.store':False,
        'auto.offset.reset':'earliest'}))
    producer = Producer(base)
    return consumer, producer

