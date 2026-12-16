"""Create immutable ADR-19 requests on the management cluster, never worker APIs."""
import hashlib
import json
import ssl
import urllib.error
import urllib.request
from pathlib import Path
from recovery.policy import native_node_restart

SERVICE_ACCOUNT = Path('/var/run/secrets/kubernetes.io/serviceaccount')
# relocator 2.0.0 control annotations (K8s scheduling/common/keys.py, RECOVERY_CONTRACT.md section 3)
STOP_RECORDED_ANNOTATION = 'devoops/recovery-stop-recorded'
SUBMISSION_RECORDED_ANNOTATION = 'devoops/recovery-submission-recorded'
CANCEL_ANNOTATION = 'devoops/recovery-cancel'


class RelocationClient:
    def __init__(self, namespace, transport=None, inputs=None, status_input=None, self_fence_input=None,
                 verified_stop_input=None, worker_stop_input=None, authorize_submission=None):
        self.namespace = namespace
        self.transport = transport or self._request
        self.inputs = inputs
        self.status_input = status_input
        self.self_fence_input = self_fence_input
        self.verified_stop_input = verified_stop_input
        self.worker_stop_input = worker_stop_input
        self.authorize_submission = authorize_submission

    def _request(self, method, path, document=None):
        token = (SERVICE_ACCOUNT / 'token').read_text().strip()
        tls = ssl.create_default_context(cafile=str(SERVICE_ACCOUNT / 'ca.crt'))
        request = urllib.request.Request(
            'https://kubernetes.default.svc' + path,
            data=None if document is None else json.dumps(document).encode(),
            method=method,
            headers={'Authorization': 'Bearer ' + token, 'Content-Type':
                     'application/merge-patch+json' if method == 'PATCH' else 'application/json'})
        with urllib.request.urlopen(request, context=tls, timeout=10) as response:
            return json.load(response)

    def submit(self, event, action):
        if action not in ('restartInPlace', 'moveToSpare', 'evacuateCluster', 'stopAndRelease'):
            raise ValueError(f'unsupported relocation action: {action}')
        # Stable across response loss and leader failover. No mutable status is consulted.
        name = 'recovery-' + hashlib.sha256(event['event_id'].encode()).hexdigest()[:40]
        path = (f'/apis/scheduling.devoops.site/v1alpha1/namespaces/'
                f'{self.namespace}/relocationrequests')
        reason = {'hw':'hardware', 'app':'software', 'infra':'infra', 'site':'az', 'straggler':'straggler'}
        legacy = {'node_hardware':'hardware', 'software_transient':'software',
                  'spot_interruption':'spot', 'az_failure':'az'}
        category = reason.get(event.get('category'), legacy.get(event.get('fault_type'), 'unknown'))
        if event.get('source') == 'spot':
            category = 'spot'
        spec = {'requestId': event['event_id'],
                'jobRef': f"{self.namespace}/job-{event['job_id']}-g{event['generation']:04d}",
                'action': action, 'reason': category}
        if action == 'moveToSpare':
            spec['excludeNodes'] = [event['node']]
        if action == 'evacuateCluster':
            spec['excludeClusters'] = [event['cluster']]
        if self.inputs:
            # ADR-50: fixed at creation (spec is immutable); relocator reads nothing else.
            spec.update(self.inputs(event))
            if action == 'moveToSpare' and callable(getattr(self.inputs, 'failed_nodes', None)):
                # Snapshot other confirmed node-scoped faults of this same job/generation
                # before immutable RR creation. Relocator already accepts string arrays.
                spec['excludeNodes'] = self.inputs.failed_nodes(event, spec['nodes'])
        old_placement = None
        if action == 'restartInPlace' and native_node_restart(event):
            # Existing relocator contract: absent spec.nodes means no hostname pin.
            # Keep the old execution scope for audit without using it as placement.
            nodes = spec.pop('nodes', None)
            if nodes is not None:
                old_placement = json.dumps(dict(cluster=spec.get('sourceCluster'),
                    generation=event['generation'], nodes=nodes), sort_keys=True, separators=(',', ':'))
        document = {'apiVersion': 'scheduling.devoops.site/v1alpha1',
                    'kind': 'RelocationRequest',
                    'metadata': {'name': name, 'namespace': self.namespace}, 'spec': spec}
        from runtime.tracing import traceparent
        annotations = {}
        if old_placement is not None:
            annotations['devoops/recovery-old-placement'] = old_placement
        if parent := traceparent(event.get('traceparent')):
            annotations['devoops/traceparent'] = parent
        if annotations:
            document['metadata']['annotations'] = annotations
        try:
            self.transport('POST', path, document)
        except urllib.error.HTTPError as exc:
            if exc.code != 409:
                raise
            existing = self.transport('GET', path + '/' + name)
            existing_spec = existing.get('spec', {})
            # An in-flight request created before GPU-295 has an immutable legacy spec.
            legacy_inputs = 'sourceCluster' not in existing_spec and 'nodes' not in existing_spec
            if legacy_inputs:
                spec = {key: value for key, value in spec.items()
                        if key not in ('sourceCluster', 'nodes')}
            # Before infra mapping, this exact immutable request had reason=unknown.
            # Accept that historical representation only; never rewrite an in-flight RR.
            if (category == 'infra' and legacy.get(event.get('fault_type'), 'unknown') == 'unknown'
                    and existing_spec.get('reason') == 'unknown'):
                spec = dict(spec, reason='unknown')
            if (existing_spec != spec or (old_placement is not None and not legacy_inputs
                    and existing.get('metadata', {}).get('annotations', {}).get('devoops/recovery-old-placement') != old_placement)):
                raise ValueError('RelocationRequest name belongs to a different request') from exc
        return name

    def _owned(self, event, name):
        path = (f'/apis/scheduling.devoops.site/v1alpha1/namespaces/'
                f'{self.namespace}/relocationrequests/{name}')
        existing = self.transport('GET', path)
        spec = existing.get('spec', {})
        expected_ref = f"{self.namespace}/job-{event['job_id']}-g{event['generation']:04d}"
        if spec.get('requestId') != event['event_id'] or spec.get('jobRef') != expected_ref:
            raise ValueError('cannot refresh another relocation request')
        return path, existing

    def action_for(self, event, name):
        """Read an existing immutable request's action during policy upgrades/HOLD."""
        _, request = self._owned(event, name)
        return request.get('spec', {}).get('action')

    def _annotate(self, path, existing, key, value):
        """Merge-patch one control annotation; resourceVersion prevents a lost concurrent update."""
        if (existing.get('metadata', {}).get('annotations') or {}).get(key) == value:
            return False
        self.transport('PATCH', path, {'metadata': {
            'resourceVersion': existing['metadata']['resourceVersion'],
            'annotations': {key: value}}})
        return True

    def existing_request(self, event):
        """Recover the RR name after a lost create response."""
        name = 'recovery-' + hashlib.sha256(event['event_id'].encode()).hexdigest()[:40]
        try:
            self._owned(event, name)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise
        return name

    def stop_for_hold(self, event):
        """Clean old resources without reserving GPUs; preserve any existing RR."""
        name = 'recovery-' + hashlib.sha256(event['event_id'].encode()).hexdigest()[:40]
        try:
            _, existing = self._owned(event, name)
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                raise
        else:
            # Older controller versions used restartInPlace here. Its spec and
            # deadline are immutable: never convert or extend an existing RR.
            spec = existing.get('spec', {})
            if (spec.get('action') not in ('restartInPlace', 'stopAndRelease')
                    or type(spec.get('toGeneration')) is not int
                    or spec['toGeneration'] != event['generation'] + 1):
                raise ValueError('existing HOLD cleanup request identity/action mismatch')
            return name
        prepare = getattr(self.inputs, 'prepare_stop_request', None)
        if not callable(prepare):
            from integrations.dynamodb import RecoveryBlocked
            raise RecoveryBlocked('controller-owned cleanup request deadline preparation required')
        prepare(event)
        return self.submit(event, 'stopAndRelease')

    def vpn_worker_ready(self, event):
        return self.worker_stop_input.connection_ready(event, self.namespace) if self.worker_stop_input else None

    def refresh_for_hold(self, event, name):
        self.refresh(event, name, allow_submission=False)
        # Self-fencing proves trainer termination, not Kubernetes GPU release.
        # Require every old worker JobSet/Workload/Pod to be absent separately.
        _, request = self._owned(event, name)
        return (self.worker_stop_input is not None
                and self.worker_stop_input.cleanup_confirmed(event, request))

    def refresh(self, event, name, *, allow_submission=True):
        """Project RR status into fencing, then acknowledge the stop barrier (ADR-36 order)."""
        if self.status_input is None:
            return
        path, existing = self._owned(event, name)
        annotations = existing.get('metadata', {}).get('annotations') or {}
        if (not allow_submission and (annotations.get(STOP_RECORDED_ANNOTATION) == 'true'
                or existing.get('status', {}).get('recoveryProgress', {}).get('phase') == 'NEW_RUN_SUBMITTED')):
            from integrations.dynamodb import RecoveryBlocked
            raise RecoveryBlocked('init HOLD request already authorized submission')
        if (existing.get('status', {}).get('phase') in ('Cancelled', 'Duplicate', 'Failed')
                or annotations.get(CANCEL_ANNOTATION)):
            return
        if self.verified_stop_input:
            from integrations.stop_evidence import ANNOTATION
            value = self.verified_stop_input(event, existing)
            if value and self._annotate(path, existing, ANNOTATION, value):
                _, existing = self._owned(event, name)
                annotations = existing.get('metadata', {}).get('annotations') or {}
                if annotations.get(CANCEL_ANNOTATION) or existing.get('status', {}).get('phase') in ('Cancelled', 'Duplicate', 'Failed'):
                    return
        # Stop reports made before a delayed/new RR are not this RR's proof.
        # Use authenticated worker absence checks for stop-only cleanup and VPN
        # resumption. A signed verified-stop input remains available for Held.
        from recovery.init_failure import stop_required
        site = event.get('site_evidence') or {}
        worker_only = (existing.get('spec', {}).get('action') == 'stopAndRelease' or stop_required(event)
                       or (event.get('source') == 'site' and event.get('category') == 'network'
                           and site.get('cause') == 'management_path'))
        if self.self_fence_input and not worker_only:
            from integrations.self_fence import ANNOTATION
            value = self.self_fence_input(event, existing)
            if value and self._annotate(path, existing, ANNOTATION, value):
                # Re-read resourceVersion/status after PATCH before any second mutation.
                _, existing = self._owned(event, name)
                annotations = existing.get('metadata', {}).get('annotations') or {}
                if annotations.get(CANCEL_ANNOTATION) or existing.get('status', {}).get('phase') in ('Cancelled', 'Duplicate', 'Failed'):
                    return
        if self.worker_stop_input:
            from integrations.worker_stop import ANNOTATION
            value = self.worker_stop_input(event, existing)
            if value and self._annotate(path, existing, ANNOTATION, value):
                # Relocator will publish the result on its next poll. Do not project older status.
                return
        if (self.status_input(event, existing)
                and existing.get('status', {}).get('phase') not in ('Cancelled', 'Duplicate', 'Failed')
                and not annotations.get(CANCEL_ANNOTATION)):
            # A stopped init HOLD records verified termination but deliberately
            # withholds the first ACK, so relocator cannot create a replacement.
            if not allow_submission or (self.authorize_submission and not self.authorize_submission(event)):
                return
            # OLD_RUN_STOPPED is now in fencing: relocator may submit the new generation.
            changed = self._annotate(path, existing, STOP_RECORDED_ANNOTATION, 'true')
            if existing.get('status', {}).get('recoveryProgress', {}).get('phase') != 'NEW_RUN_SUBMITTED':
                return
            if changed:
                # The first PATCH changed resourceVersion. Re-read and revalidate the
                # current progress/authority before publishing a second barrier.
                _, existing = self._owned(event, name)
                annotations = existing.get('metadata', {}).get('annotations') or {}
                if (annotations.get(CANCEL_ANNOTATION)
                        or existing.get('status', {}).get('phase') in ('Cancelled', 'Duplicate', 'Failed')):
                    return
                if not self.status_input(event, existing):
                    return
            progress = existing.get('status', {}).get('recoveryProgress') or {}
            if progress.get('phase') == 'NEW_RUN_SUBMITTED':
                new = progress.get('newJobSet') or {}
                rr_uid = existing.get('metadata', {}).get('uid')
                if not rr_uid or not new.get('uid') or not new.get('name'):
                    raise ValueError('identified RR/new JobSet required for submission ACK')
                ack = dict(version=1, recovery_id=event['event_id'], generation=event['generation'] + 1,
                           jobset_name=new['name'], jobset_uid=new['uid'], rr_uid=rr_uid)
                self._annotate(path, existing, SUBMISSION_RECORDED_ANNOTATION,
                               json.dumps(ack, sort_keys=True, separators=(',', ':')))

    def cancel(self, event, name, reason):
        """Lost authority: relocator withdraws its new JobSet and ends Cancelled (Done/Failed too)."""
        path, existing = self._owned(event, name)
        annotations = existing.get('metadata', {}).get('annotations') or {}
        current = annotations.get(CANCEL_ANNOTATION)
        explicit = {'user_stop', 'operator_cancel'}
        if reason == 'observe_mode_cancel':
            raise ValueError('observe mode does not authorize cancellation')
        if (existing.get('status', {}).get('phase') == 'Duplicate' or current in explicit
                or (current and reason not in explicit)
                or (existing.get('status', {}).get('phase') == 'Cancelled' and reason not in explicit)):
            return False
        # An explicit whole-job stop may upgrade an earlier authority-only cancel.
        # _owned validates RR identity; resourceVersion protects the PATCH.
        return self._annotate(path, existing, CANCEL_ANNOTATION, str(reason)[:256] or 'cancelled')


DEFAULT_CAPACITY_URL = 'http://dispatcher-capacity.platform.svc:8081/v1/recovery-capacity'


def straggler_capacity(config, execute):
    """Execute always checks capacity; legacy enable flags no longer disable migration."""
    legacy = config.get('straggler_auto_migration_enabled', True)
    if type(legacy) is not bool:
        raise ValueError('straggler_auto_migration_enabled must be boolean')
    return DispatcherCapacity(config.get('dispatcher_capacity_url', DEFAULT_CAPACITY_URL)) if execute else None


class DispatcherCapacity:
    def __init__(self, url):
        if not isinstance(url, str) or not url.startswith(('http://', 'https://')):
            raise ValueError('dispatcher_capacity_url must be an HTTP(S) URL')
        self.url = url

    def check(self, event, gpu_count):
        payload = {key: event[key] for key in ('job_id', 'generation', 'cluster', 'node')}
        payload['gpu_count'] = gpu_count
        request = urllib.request.Request(self.url, data=json.dumps(payload).encode(),
                                         headers={'Content-Type': 'application/json'})
        with urllib.request.urlopen(request, timeout=8) as response:
            result = json.loads(response.read(4096))
        if not isinstance(result, dict) or type(result.get('available')) is not bool:
            raise ValueError('invalid dispatcher response')
        return result['available']
