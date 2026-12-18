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
                  stop_timeout_seconds=config.get('retry_policy', {}).get('stop_timeout_seconds', 900),
                  site_guard=config.get('site_guard'))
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
                authorize_submission=store.authorize_recovery_submission,
                self_fence_input=SelfFenceInput(store) if self_fence_enabled else None,
                inputs=RelocationInputs(store, boto3.client('s3', region_name=config['aws_region'],
                    config=Config(retries={'total_max_attempts': 1}, connect_timeout=5, read_timeout=10))) if execute else None)
    from integrations.relocation import straggler_capacity
    capacity = straggler_capacity(config, execute)
    from integrations import feature_flags
    workflow = Workflow(store, executor, execute, evidence_policy=config.get('evidence_policy'),
                        straggler_capacity=capacity, tracer=tracer, vpn_policy=config.get('vpn_hold'),
                        flags=feature_flags.create(config.get('feature_flags')),
                        straggler_candidate=feature_flags.straggler_candidate(config.get('straggler_candidate')))
    watchdog_config = config.get('watchdog', {})
    guard = Watchdog(store, watchdog_config['url'],
                     watchdog_config.get('timeout_seconds', 300),
                     watchdog_config.get('poll_seconds', 30)) if watchdog_config.get('enabled') else None
    guard_lock = threading.Lock()
    consumer, producer = create_clients(config)
    from integrations.hold_control import HoldControl
    hold_control = HoldControl(store, producer, config['result_topic'],
                               config.get('hold_control'), execute=execute)
    runner = Runner(store, workflow, producer, config['result_topic'], config.get('retry_policy'))
    from runtime.scheduling import Schedule
    schedule = Schedule()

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
                records = list(store.records())
                jobs = dict(getattr(store,'job_snapshots',{}))
                by_id = {r['event']['event_id']:r for r in records}
                changed = set()
                for record, retired in schedule.operations(records,jobs,int(time.time()),execute):
                    if stop.is_set(): break
                    rid = record['event']['event_id']
                    try:
                        if retired:
                            by_id[rid] = store.save(rid,hold_recheck_retired=True,
                                hold_recheck_retired_reason=retired,hold_recheck_retired_at=int(time.time()))
                            continue
                        from recovery.vpn_hold import legacy_hold
                        historical_vpn = record.get('hold_recheck_retired') and legacy_hold(record)
                        if execute and not historical_vpn:
                            try:
                                registry.reconcile(record)
                            except Exception as exc:
                                print(json.dumps({'event_id':rid,'component':'job-registration',
                                                  'error_type':type(exc).__name__}),flush=True)
                            record = evidence_input.reconcile(record,int(time.time()))
                        result = runner.operation(record,int(time.time()),monitoring_hold)
                        if any(result.get(k)!=record.get(k) for k in ('state','reason','result_sequence','finalized')):
                            changed.add(rid)
                        by_id[rid] = result
                    except Exception as exc:
                        print(json.dumps({'event_id':rid,'error_type':type(exc).__name__}),flush=True)
                # Outbox and old retry-budget maintenance run AFTER urgent operations
                # and are bounded too; history cannot stall the next reconciliation.
                for record in schedule.deliveries(list(by_id.values()),int(time.time()),changed,execute=execute):
                    try:
                        runner.deliver(record,int(time.time()))
                    except Exception as exc:
                        print(json.dumps({'component':'outbox','error_type':type(exc).__name__}),flush=True)
                if check_budgets:
                    for record in schedule.budgets(list(by_id.values())):
                        try:
                            store.reconcile_retry_budget(record)
                        except Exception as exc:
                            print(json.dumps({'component':'retry-budget','error_type':type(exc).__name__}),flush=True)
                health['worker_ok']=True
            except Exception as exc:
                health['worker_ok']=False
                print(json.dumps({'component':'worker','error_type':type(exc).__name__}),flush=True)
            stop.wait(config.get('reconcile_seconds',5))
    thread=threading.Thread(target=worker,daemon=True)
    thread.start()
    hold_thread = threading.Thread(target=hold_control.snapshot_loop, args=(stop,), daemon=True)
    hold_thread.start()
    consumer.list_topics(topic=config['fault_topic'],timeout=10)
    health['kafka_connected']=True
    consumer.subscribe(list(dict.fromkeys([config['fault_topic'], JOB_LIFECYCLE_TOPIC,
        hold_control.settings['request_topic'], hold_control.settings['result_topic']])))
    try:
        while not stop.is_set():
            msg=consumer.poll(1)
            if msg is None: continue
            if msg.error(): raise RuntimeError('Kafka poll failed')
            if msg.topic() == hold_control.settings['request_topic']:
                accept_hold_message(consumer, hold_control, msg)
                continue
            if msg.topic() == hold_control.settings['result_topic']:
                accept_hold_message(consumer, hold_control, msg, result=True)
                continue
            # Unknown fault clusters are durable HOLD inputs. Malformed stop inputs
            # are rejected at intake, while storage failures stay uncommitted.
            received_fault = accept_message(consumer, workflow, msg, registry)
            with guard_lock:
                if guard and received_fault:
                    guard.fault_received(int(time.time()))
            health['kafka_connected']=True
    finally:
        stop.set()
        consumer.close()
        thread.join(timeout=15)
        hold_thread.join(timeout=15)



def accept_hold_message(consumer, control, msg, *, result=False):
    """Commit durable commands and invalid inputs; retry infrastructure failures."""
    try:
        envelope = json.loads(msg.value())
        if not isinstance(envelope, dict):
            raise ValueError('HOLD envelope must be an object')
        key = msg.key()
        key = key.decode('utf-8') if isinstance(key, bytes) else key
        (control.receive_result if result else control.receive)(envelope, key)
    except (ValueError, UnicodeDecodeError) as exc:
        print(json.dumps(dict(component='hold-control-intake', result='rejected',
                              reason=str(exc))), flush=True)
    consumer.commit(message=msg, asynchronous=False)
