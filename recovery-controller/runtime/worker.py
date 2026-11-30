"""Single-replica Kafka inbox + restartable workflow worker."""
import json
import threading
import time
from integrations.dynamodb import Store
from integrations.kafka import JOB_LIFECYCLE_TOPIC, accept_message, create_clients
from integrations.relocation import DispatcherCapacity, RelocationClient
from recovery.workflow import Workflow
from runtime.watchdog import Watchdog
from recovery.retry_policy import Runner


def run(config, stop, health):
    from runtime.tracing import Exporter
    tracer = Exporter(config.get('tracing'))
    try:
        return _run(config, stop, health, tracer)
    finally:
        tracer.close()


def _run(config, stop, health, tracer):
    import boto3
    from botocore.config import Config
    dynamodb = boto3.resource('dynamodb', region_name=config['aws_region'],
                                config=Config(
                                    retries={'total_max_attempts': 1}, connect_timeout=5, read_timeout=10))
    table = dynamodb.Table(config['recovery_table'])
    store = Store(table, dynamodb.Table(config['fencing_table']),
                  max_recovery_attempts=config.get('retry_policy', {}).get('max_recovery_attempts', 3),
                  stop_timeout_seconds=config.get('retry_policy', {}).get('stop_timeout_seconds', 900))
    from integrations.fencing_input import FencingProgressInput
    from recovery.evidence import EvidenceWriter
    evidence_writer = EvidenceWriter(store, config.get('evidence_policy'))
    evidence_input = FencingProgressInput(store, evidence_writer, config.get('fencing_progress_input'))
    from integrations.job_registration import JobRegistry
    registry = JobRegistry(store, evidence_writer, config.get('evidence_policy'))
    execute = config['execution_enabled']
    from integrations.relocation_inputs import RelocationInputs
    from integrations.relocation_status import RelocationStatusInput, status_config
    from integrations.self_fence import SelfFenceInput, self_fence_config
    self_fence_enabled = self_fence_config(config.get('self_fence_input'))['enabled']
    from integrations.stop_evidence import VerifiedStopInput, S3StopApprovals, stop_config
    from integrations.worker_stop import WorkerAPI, WorkerStopInput, worker_stop_config
    stop_cfg = stop_config(config.get('verified_stop_input'))
    worker_stop_cfg = worker_stop_config(config.get('worker_stop_input'))
    worker_stop = (WorkerStopInput(store, WorkerAPI(worker_stop_cfg['workers']))
                   if worker_stop_cfg['enabled'] else None)
    aws_config = Config(retries={'total_max_attempts': 1}, connect_timeout=5, read_timeout=10)
    verified_stop = (VerifiedStopInput(store,
        lambda region: boto3.client('kms', region_name=region, config=aws_config),
        lambda region: boto3.client('ec2', region_name=region, config=aws_config), stop_cfg,
        approval_source=S3StopApprovals(
            boto3.client('s3', region_name=config['aws_region'], config=aws_config), stop_cfg['approval_bucket']))
        if stop_cfg['enabled'] else None)
    status_input = (RelocationStatusInput(store, config.get('job_namespace', 'training'),
                    allow_self_fence=self_fence_enabled, verified_stop_input=verified_stop, worker_stop_input=worker_stop)
                    if status_config(config.get('relocation_status_input'))['enabled'] else None)
    executor = RelocationClient(config.get('job_namespace', 'training'),
                status_input=status_input, verified_stop_input=verified_stop, worker_stop_input=worker_stop,
                self_fence_input=SelfFenceInput(store) if self_fence_enabled else None,
                inputs=RelocationInputs(store, boto3.client('s3', region_name=config['aws_region'],
                    config=Config(retries={'total_max_attempts': 1}, connect_timeout=5, read_timeout=10))) if execute else None)
    capacity = (DispatcherCapacity(config.get('dispatcher_capacity_url'))
                if execute and config.get('straggler_auto_migration_enabled', False) else None)
    workflow = Workflow(store, executor, execute, evidence_policy=config.get('evidence_policy'),
                        straggler_capacity=capacity, tracer=tracer)
    watchdog_config = config.get('watchdog', {})
    guard = Watchdog(store, watchdog_config['url'],
                     watchdog_config.get('timeout_seconds', 300),
                     watchdog_config.get('poll_seconds', 30)) if watchdog_config.get('enabled') else None
    guard_lock = threading.Lock()
    consumer, producer = create_clients(config)
    runner = Runner(store, workflow, producer, config['result_topic'], config.get('retry_policy'))

    def worker():
        next_budget_scan = 0
        while not stop.is_set():
            try:
                with guard_lock:
                    monitoring_hold = guard.check(int(time.time())) if guard else False
                health['monitoring_hold'] = monitoring_hold
                now = time.monotonic()
                check_budgets = execute and now >= next_budget_scan
                if check_budgets:
                    next_budget_scan = now + 30
                for record in store.records():
                    if stop.is_set(): break
                    try:
                        if execute:
                            try:
                                registry.reconcile(record)
                            except Exception as exc:  # Never block this record's recovery step.
                                print(json.dumps({'event_id': record['event']['event_id'],
                                                  'component': 'job-registration',
                                                  'error_type': type(exc).__name__}), flush=True)
                            record = evidence_input.reconcile(record, int(time.time()))
                        record = runner.operation(record, int(time.time()), monitoring_hold)
                        runner.deliver(record, int(time.time()))
                        if (check_budgets and record['state'] == 'RECOVERED'
                                and record.get('finalized') and not record.get('retry_budget_checked')):
                            store.reconcile_retry_budget(record)
                    except Exception as exc:
                        # Preserve current stage. Next scan retries with the same idempotency key.
                        print(json.dumps({'event_id':record['event']['event_id'],'error_type':type(exc).__name__}),flush=True)
                health['worker_ok']=True
            except Exception as exc:
                health['worker_ok']=False
                print(json.dumps({'component':'worker','error_type':type(exc).__name__}),flush=True)
            stop.wait(config.get('reconcile_seconds',5))
    thread=threading.Thread(target=worker,daemon=True)
    thread.start()
    consumer.list_topics(topic=config['fault_topic'],timeout=10)
    health['kafka_connected']=True
    consumer.subscribe([config['fault_topic'], JOB_LIFECYCLE_TOPIC])
    try:
        while not stop.is_set():
            msg=consumer.poll(1)
            if msg is None: continue
            if msg.error(): raise RuntimeError('Kafka poll failed')
            # Unknown clusters are durable HOLD inputs. Other malformed inputs
            # and failed inbox writes still fail closed without committing.
            received_fault = accept_message(consumer, workflow, msg, registry)
            with guard_lock:
                if guard and received_fault:
                    guard.fault_received(int(time.time()))
            health['kafka_connected']=True
    finally:
        stop.set()
        consumer.close()
        thread.join(timeout=15)

