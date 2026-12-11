"""Best-effort W3C context + bounded OTLP/HTTP JSON export (GPU-325)."""
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPSConnection
import json
import queue
import re
import secrets
import threading
import time
from urllib.parse import urlsplit

DEFAULT_ENDPOINT = 'http://172.30.0.35:4318/v1/traces'
_PARENT = re.compile(r'00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})\Z')
TRACE_FIELDS = {'traceparent', 'tracestate'}


def traceparent(value):
    if isinstance(value, bytes):
        try:
            value = value.decode('ascii')
        except UnicodeError:
            return None
    match = _PARENT.fullmatch(value) if isinstance(value, str) else None
    if not match or int(match[1], 16) == 0 or int(match[2], 16) == 0:
        return None
    return value


def business_event(event):
    result = {k: v for k, v in event.items() if k not in TRACE_FIELDS
              and k not in ('classification_type', 'classification_occurred_at')}
    # New display-only diagnostics must not change the persisted business digest
    # when Kafka replays an event accepted before this field existed.
    if event.get('component') == 'ckpt-init' and isinstance(result.get('detail'), dict):
        result['detail'] = {k:v for k,v in result['detail'].items() if k != 'error_code'}
    return result


def settings(value=None):
    value = {} if value is None else value
    if not isinstance(value, dict) or set(value) - {'enabled', 'endpoint', 'timeout_seconds', 'queue_size'}:
        raise ValueError('unknown tracing setting')
    result = {'enabled': True, 'endpoint': DEFAULT_ENDPOINT, 'timeout_seconds': 2, 'queue_size': 128, **value}
    url = urlsplit(result['endpoint']) if isinstance(result['endpoint'], str) else None
    if (type(result['enabled']) is not bool or url is None or url.scheme not in ('http', 'https')
            or not url.hostname or url.username or url.password or url.path != '/v1/traces'
            or url.query or url.fragment or type(result['timeout_seconds']) is not int
            or not 1 <= result['timeout_seconds'] <= 5 or type(result['queue_size']) is not int
            or not 1 <= result['queue_size'] <= 1024):
        raise ValueError('tracing requires boolean enabled, HTTP(S) /v1/traces, timeout 1..5s and queue 1..1024')
    try:
        url.port
    except ValueError as exc:
        raise ValueError('invalid tracing endpoint port') from exc
    return result


def attributes(event, result=None):
    # Allowlist only: raw log lines, failure text, credentials and arbitrary payload fields are excluded.
    values = {key: event.get(key) for key in ('event_id', 'job_id', 'cluster', 'generation')}
    if result:
        from recovery.hold_reason import hold_reason_code
        values.update(state=result.get('state'), phase=result.get('stage') or result.get('waiting_phase'),
                      action=result.get('action'), failure_class=result.get('failure_class'))
        if result.get('state') == 'HOLD':
            values['hold_reason'] = hold_reason_code(result.get('reason'))
    out = []
    for key, value in values.items():
        if type(value) is int:
            field = {'intValue': str(value)}
        elif isinstance(value, str):
            field = {'stringValue': value[:256]}
        else:
            continue
        out.append({'key': key if key in ('event_id', 'job_id', 'cluster', 'generation') else 'recovery.' + key,
                    'value': field})
    return out


def body(name, parent, begin, end, event, result=None, error=False):
    span = dict(traceId=parent.split('-')[1], parentSpanId=parent.split('-')[2],
                spanId=secrets.token_hex(8), name=name, kind=1,
                startTimeUnixNano=str(begin), endTimeUnixNano=str(max(begin, end)),
                attributes=attributes(event, result), flags=int(parent.split('-')[3], 16),
                status={'code': 2 if error else 0})
    return {'resourceSpans': [{'resource': {'attributes': [
        {'key': 'service.name', 'value': {'stringValue': 'recovery-controller'}}]},
        'scopeSpans': [{'scope': {'name': 'recovery-controller'}, 'spans': [span]}]}]}


def http_send(endpoint, timeout):
    url = urlsplit(endpoint)
    connection = HTTPSConnection if url.scheme == 'https' else HTTPConnection
    def send(payload):
        conn = connection(url.hostname, url.port, timeout=timeout)
        try:
            conn.request('POST', url.path, body=json.dumps(payload).encode(),
                         headers={'Content-Type': 'application/json'})
            response = conn.getresponse()
            data = response.read(65537)
            if response.status != 200 or len(data) > 65536:
                raise OSError('OTLP export rejected')
            if data:
                result = json.loads(data)
                if int(result.get('partialSuccess', {}).get('rejectedSpans', 0)):
                    raise OSError('OTLP partial rejection')
        finally:
            conn.close()
    return send


class Exporter:
    def __init__(self, config=None, send=None):
        self.config = settings(config)
        self.queue = queue.Queue(self.config['queue_size'])
        self.closed = threading.Event()
        self.send = send or http_send(self.config['endpoint'], self.config['timeout_seconds'])
        self.thread = None
        if self.config['enabled']:
            self.thread = threading.Thread(target=self._run, name='recovery-trace-export', daemon=True)
            self.thread.start()

    def _run(self):
        while not self.closed.is_set():
            try:
                payload = self.queue.get(timeout=0.2)
            except queue.Empty:
                continue
            try:
                self.send(payload)
            except Exception:
                # Fixed diagnostic: exporter errors may contain endpoints or credentials.
                print(json.dumps({'component': 'recovery-tracing', 'reason': 'export_failed'}), flush=True)
            finally:
                self.queue.task_done()

    def submit(self, payload):
        try:
            if not self.closed.is_set():
                self.queue.put_nowait(payload)
        except queue.Full:
            pass  # Telemetry is expendable; never backpressure the recovery worker.

    @contextmanager
    def span(self, name, event):
        state = {'result': None, 'emit': True}
        parent = traceparent(event.get('traceparent'))
        active = self.config['enabled'] and parent and (int(parent[-2:], 16) & 1)
        begin = time.time_ns()
        error = False
        try:
            yield state
        except Exception:
            error = True
            raise
        finally:
            if active and (state['emit'] or error):
                try:
                    self.submit(body(name, parent, begin, time.time_ns(), event, state['result'], error))
                except Exception:
                    pass  # Instrumentation must not change workflow results or exception types.

    def close(self):
        self.closed.set()
        if self.thread:
            self.thread.join(timeout=1)
