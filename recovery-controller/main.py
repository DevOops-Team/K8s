"""Recovery controller with observe/execute modes and external execution adapters."""
import argparse
import json
import signal
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path


from recovery.policy import plan


def validate_config(config):
    from recovery.site_guard import policy_config as site_policy_config
    if isinstance(config, dict):
        site_policy_config(config.get('site_guard'))
    if not isinstance(config, dict) or config.get('schema_version') != 1:
        raise ValueError('schema_version must be 1')
    from integrations.relocation import straggler_capacity
    straggler_capacity(config, config.get('mode') == 'execute')
    from integrations import feature_flags
    feature_flags.config(config.get('feature_flags'))
    feature_flags.straggler_candidate(config.get('straggler_candidate'))
    source=config.get('event_source')
    if type(config.get('execution_enabled')) is not bool:
        raise ValueError('execution_enabled must be boolean')
    if source not in ('disabled','kafka') or config.get('mode') not in ('observe','execute'):
        raise ValueError('unsupported mode/source')
    if (config['mode']=='execute') != config['execution_enabled']:
        raise ValueError('execution_enabled must match execute mode')
    if source == 'disabled' and config['execution_enabled']:
        raise ValueError('execution requires kafka input')
    if source == 'kafka':
        for key in ('aws_region','recovery_table','fencing_table','kafka_bootstrap_servers','kafka_group_id','fault_topic','result_topic'):
            if not isinstance(config.get(key),str) or not config[key].strip() or 'YOUR_' in config[key]:
                raise ValueError('configure '+key)
        if config['recovery_table']==config['fencing_table']:
            raise ValueError('recovery inbox and job_id fencing table must be separate')
        from integrations.kafka import JOB_LIFECYCLE_TOPIC
        if len({config['fault_topic'], config['result_topic'], JOB_LIFECYCLE_TOPIC}) != 3:
            raise ValueError('input and output topics must differ')
        if type(config.get('reconcile_seconds',5)) is not int or not 1 <= config.get('reconcile_seconds',5) <= 60:
            raise ValueError('reconcile_seconds must be 1..60')
        if config['execution_enabled']:
            if config.get('scheduler_policy_confirmed') is not True:
                raise ValueError('scheduler_policy_confirmed must be true before execution')
            import re
            namespace = config.get('job_namespace', 'training')
            if not isinstance(namespace, str) or not re.fullmatch('[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?', namespace):
                raise ValueError('invalid job_namespace')

    from integrations.hold_control import config as hold_config
    hold = hold_config(config.get('hold_control'))
    if source == 'kafka' and len({config['fault_topic'], config['result_topic'],
                                  'job.lifecycle', hold['request_topic'], hold['result_topic']}) != 5:
        raise ValueError('HOLD request/result and controller topics must differ')
    from integrations.fencing_input import input_config
    from integrations.relocation_status import status_config
    relocation_status = status_config(config.get('relocation_status_input'))
    if relocation_status['enabled'] and not config['execution_enabled']:
        raise ValueError('relocation status input requires execute mode')
    from integrations.stop_evidence import stop_config
    if stop_config(config.get('verified_stop_input'))['enabled'] and not relocation_status['enabled']:
        raise ValueError('verified stop input requires relocation status input and execute mode')
    from integrations.worker_stop import worker_stop_config
    from recovery.vpn_hold import config as vpn_config
    if vpn_config(config.get('vpn_hold'))['enabled'] and not worker_stop_config(config.get('worker_stop_input'))['enabled']:
        raise ValueError('VPN automatic restart requires the authenticated worker stop API')
    if worker_stop_config(config.get('worker_stop_input'))['enabled'] and not relocation_status['enabled']:
        raise ValueError('worker stop input requires relocation status input and execute mode')
    from integrations.self_fence import self_fence_config
    if self_fence_config(config.get('self_fence_input'))['enabled'] and not relocation_status['enabled']:
        raise ValueError('self fence input requires relocation status input and execute mode')
    if 'backend_metadata' in config:
        legacy = config['backend_metadata']
        # Existing deployments retain this disabled block across image upgrades.
        # Accept it without restoring the removed Backend client or its credentials.
        if not isinstance(legacy, dict) or legacy.get('enabled') is not False:
            raise ValueError('backend_metadata has been removed; disable it with enabled: false or remove the setting')
    progress_input = input_config(config.get('fencing_progress_input'))
    if progress_input['enabled'] and source != 'kafka':
        raise ValueError('fencing progress input requires DynamoDB/Kafka runtime')
    from recovery.evidence import policy_config
    policy_config(config.get('evidence_policy'))
    watchdog = config.get('watchdog', {})
    if not isinstance(watchdog, dict) or type(watchdog.get('enabled', False)) is not bool:
        raise ValueError('watchdog.enabled must be boolean')
    if watchdog.get('enabled'):
        from urllib.parse import urlparse
        url = urlparse(watchdog.get('url', ''))
        if (source != 'kafka' or url.scheme not in ('http', 'https') or not url.netloc
                or url.username or url.password or url.path != '/api/v2/alerts'
                or url.query or url.fragment):
            raise ValueError('watchdog requires an Alertmanager /api/v2/alerts URL and Kafka')
        timeout = watchdog.get('timeout_seconds', 300)
        poll = watchdog.get('poll_seconds', 30)
        if type(timeout) is not int or type(poll) is not int or not 1 <= poll < timeout:
            raise ValueError('watchdog requires positive poll_seconds < timeout_seconds')
    from recovery.retry_policy import DEFAULTS
    policy = config.get('retry_policy', {})
    if not isinstance(policy, dict) or set(policy) - set(DEFAULTS):
        raise ValueError('unknown retry_policy field')
    merged = dict(DEFAULTS, **policy)
    if any(type(v) is not int or v <= 0 for v in merged.values()):
        raise ValueError('retry policy values must be positive integers')
    if merged['api_attempts'] != 3:
        raise ValueError('API policy requires 3 total attempts')
    if merged['kafka_max_backoff_seconds'] < merged['kafka_backoff_seconds']:
        raise ValueError('Kafka maximum backoff must be >= initial backoff')
    from runtime.tracing import settings as tracing_settings
    tracing_settings(config.get('tracing'))
    return config


HEALTH = {"kafka_connected": False, "worker_ok": False, "execution_enabled": False, "event_source":"disabled"}


class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/metrics':
            from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
            body = generate_latest()
            self.send_response(200)
            self.send_header('Content-Type', CONTENT_TYPE_LATEST)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path not in ('/healthz', '/readyz'):
            self.send_error(404)
            return
        body = json.dumps(HEALTH).encode()
        ready = (HEALTH['event_source']=='disabled'
                 or (HEALTH.get('lease_connected') and not HEALTH.get('leader'))
                 or (HEALTH['worker_ok'] and HEALTH['kafka_connected']))
        self.send_response(200 if self.path=='/healthz' or ready else 503)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--event-file', type=Path)
    parser.add_argument('--config', type=Path, default=Path('/etc/recovery/config.json'))
    args = parser.parse_args()
    if args.event_file:
        print(json.dumps(plan(json.loads(args.event_file.read_text()))))
        return
    config=validate_config(json.loads(args.config.read_text()))
    stop=threading.Event()
    HEALTH.update(event_source=config['event_source'], execution_enabled=config['execution_enabled'])
    server=HTTPServer(('0.0.0.0',8080),Health)
    thread=threading.Thread(target=server.serve_forever,daemon=True)
    thread.start()
    heartbeat_thread = None
    if config['event_source'] == 'kafka':
        from prometheus_client import REGISTRY
        from runtime.heartbeat_metrics import HeartbeatMetrics
        heartbeat = HeartbeatMetrics()
        REGISTRY.register(heartbeat)
        heartbeat_thread = threading.Thread(target=heartbeat.run, args=(config, stop), daemon=True)
        heartbeat_thread.start()
    def terminate(*_):
        stop.set()
    signal.signal(signal.SIGTERM,terminate)
    signal.signal(signal.SIGINT,terminate)
    try:
        if config['event_source']=='kafka':
            from runtime.worker import run
            from os import environ
            if environ.get('RECOVERY_POD_UID'):
                from runtime.leadership import run_elected
                run_elected(run, config, stop, HEALTH, environ['RECOVERY_POD_UID'])
            else:
                run(config,stop,HEALTH)
        else:
            stop.wait()
    finally:
        stop.set()
        server.shutdown()
        server.server_close()
        if heartbeat_thread:
            heartbeat_thread.join(timeout=15)



if __name__ == '__main__':
    main()

