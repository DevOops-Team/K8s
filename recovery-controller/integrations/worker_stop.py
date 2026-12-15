"""GPU-318 read-only worker API evidence for the ordinary stop path."""
from datetime import datetime, timezone
from http.client import HTTPSConnection, HTTPException
import json
import hashlib
from pathlib import Path
import ssl
import time
from urllib.parse import urlencode, urlsplit

from integrations.dynamodb import RecoveryBlocked
from recovery.evidence import whole

ANNOTATION = 'devoops/worker-stop-verified'
SOURCE = 'recovery-controller-worker-api'
MAX_RESPONSE = 8 * 1024 * 1024


def worker_stop_config(value=None):
    value = {} if value is None else value
    if not isinstance(value, dict) or set(value) - {'enabled', 'workers'}:
        raise ValueError('unknown worker_stop_input setting')
    enabled, workers = value.get('enabled', False), value.get('workers', {})
    if type(enabled) is not bool or not isinstance(workers, dict) or (enabled and not workers):
        raise ValueError('worker stop input requires a boolean flag and configured workers when enabled')
    for cluster, entry in workers.items():
        if (not cluster or not isinstance(entry, dict) or set(entry) != {'server', 'ca_file', 'token_file'}
                or any(not isinstance(v, str) or not v for v in entry.values())):
            raise ValueError('worker stop input requires server, ca_file and token_file per worker')
        url = urlsplit(entry['server'])
        if (url.scheme != 'https' or not url.hostname or url.username or url.password
                or url.path not in ('', '/') or url.query or url.fragment
                or any(not Path(entry[key]).is_absolute() for key in ('ca_file', 'token_file'))):
            raise ValueError('worker stop input requires an HTTPS endpoint and absolute credential paths')
    return {'enabled': enabled, 'workers': workers}


class WorkerAPI:
    def __init__(self, workers):
        self.workers = workers

    def _credentials(self, cluster):
        entry = self.workers[cluster]
        root = Path(entry['token_file']).parent
        if Path(entry['ca_file']).parent != root:
            raise ValueError('worker credentials must share one Secret volume')
        # Kubernetes AtomicWriter swaps ..data atomically. Pin one generation;
        # never read server/CA/token through three independently changing links.
        link = root / '..data'
        if not link.is_symlink():
            raise ValueError('worker credentials require a projected Secret volume')
        generation = link.resolve(strict=True)
        if generation.parent != root.resolve(strict=True):
            raise ValueError('invalid worker Secret generation')
        server = (generation / 'server').read_text().strip()
        token = (generation / Path(entry['token_file']).name).read_text().strip()
        ca = (generation / Path(entry['ca_file']).name).read_text()
        url = urlsplit(server)
        if (url.scheme != 'https' or not url.hostname or url.username or url.password
                or url.path not in ('', '/') or url.query or url.fragment):
            raise ValueError('invalid mounted worker API endpoint')
        # Accessing port also rejects malformed values before a token is sent.
        url.port
        if not token or any(ord(ch) < 32 or ord(ch) == 127 for ch in token):
            raise ValueError('invalid worker API token')
        version = (str(generation), hashlib.sha256(
            json.dumps([server, token, ca]).encode()).digest())
        if link.resolve(strict=True) != generation:
            raise ValueError('worker credentials changed during read')
        return url, token, ca, version

    def credential_version(self, cluster):
        return self._credentials(cluster)[3]

    def get(self, cluster, path):
        url, token, ca, version = self._credentials(cluster)
        tls = ssl.create_default_context(cadata=ca)
        if self.credential_version(cluster) != version:
            raise ValueError('worker credentials changed before request')
        # A direct connection never forwards the bearer token to a redirect or proxy.
        connection = HTTPSConnection(url.hostname, url.port, context=tls, timeout=3)
        try:
            connection.request('GET', path, headers={'Authorization': 'Bearer ' + token})
            response = connection.getresponse()
            if self.credential_version(cluster) != version:
                raise ValueError('worker credentials changed during request')
            if response.status not in (200, 404):
                return response.status, None
            body = response.read(MAX_RESPONSE + 1)
            if len(body) > MAX_RESPONSE:
                raise ValueError('worker API response exceeds limit')
            if self.credential_version(cluster) != version:
                raise ValueError('worker credentials changed during response')
            return response.status, json.loads(body)
        finally:
            connection.close()


def checked_clusters(event, request):
    status = request.get('status', {})
    source, seen = status.get('sourceCluster'), status.get('seenClusters')
    if (not isinstance(source, str) or not source or not isinstance(seen, list)
            or any(not isinstance(cluster, str) or not cluster for cluster in seen)):
        return None
    clusters = sorted({source, *seen})
    if event['cluster'] in clusters:
        return clusters
    return None


def identity(event, request):
    spec, metadata = request.get('spec', {}), request.get('metadata', {})
    namespace, uid = metadata.get('namespace'), metadata.get('uid')
    name = f"job-{event['job_id']}-g{event['generation']:04d}"
    if (not namespace or not uid or spec.get('requestId') != event['event_id']
            or spec.get('jobRef') != f'{namespace}/{name}'
            or type(spec.get('toGeneration')) is not int or spec['toGeneration'] != event['generation'] + 1):
        return None
    return dict(schemaVersion=1, source=SOURCE, kind='automatic', requestId=event['event_id'],
                requestUid=uid, jobId=event['job_id'], generation=event['generation'],
                toGeneration=spec['toGeneration'], namespace=namespace, jobset_name=name)


def deadline(event, request, fence):
    stop = request.get('spec', {}).get('stopDeadline')
    generation = event['generation']
    if (type(stop) is int and stop > 0 and fence.get('stop_wait_deadline') == stop
            and fence.get('recovery_id') == event['event_id']
            and all(whole(fence.get(key)) for key in ('generation', 'recovery_from_gen', 'recovery_to_gen'))
            and fence['generation'] == fence['recovery_to_gen'] == generation + 1
            and fence['recovery_from_gen'] == generation):
        return stop
    return 0


class WorkerStopInput:
    def __init__(self, store, api, clock=time.time):
        self.store, self.api, self.clock = store, api, clock

    def connection_ready(self, event, namespace='training'):
        """Exercise the actual TLS/token endpoint and both required list permissions."""
        cluster = event['cluster']
        try:
            before = self.api.credential_version(cluster) if isinstance(self.api, WorkerAPI) else None
            self._items(cluster, f'/apis/kueue.x-k8s.io/v1beta2/namespaces/{namespace}/workloads', 'WorkloadList')
            self._items(cluster, f'/api/v1/namespaces/{namespace}/pods', 'PodList')
            after = self.api.credential_version(cluster) if isinstance(self.api, WorkerAPI) else None
            return hashlib.sha256(repr(before).encode()).hexdigest() if before == after else None
        except (OSError, HTTPException, KeyError, TypeError, ValueError, AttributeError):
            return None

    def _items(self, cluster, path, kind):
        status, result = self.api.get(cluster, path)
        if (status != 200 or not isinstance(result, dict) or result.get('kind') != kind
                or not isinstance(result.get('metadata'), dict) or result['metadata'].get('continue')
                or not isinstance(result.get('items'), list)):
            raise ValueError('worker API list was incomplete or unsuccessful')
        return result['items']

    def _gone(self, cluster, namespace, name):
        try:
            status, result = self.api.get(cluster,
                f'/apis/jobset.x-k8s.io/v1alpha2/namespaces/{namespace}/jobsets/{name}')
            if (status != 404 or not isinstance(result, dict) or result.get('kind') != 'Status'
                    or result.get('reason') != 'NotFound' or result.get('details', {}).get('name') != name):
                return False
            workloads = self._items(cluster,
                f'/apis/kueue.x-k8s.io/v1beta2/namespaces/{namespace}/workloads', 'WorkloadList')
            if any(owner['kind'] == 'JobSet' and owner['name'] == name for workload in workloads
                   for owner in workload['metadata'].get('ownerReferences', [])):
                return False
            selector = urlencode({'labelSelector': f'jobset.sigs.k8s.io/jobset-name={name}'})
            return not self._items(cluster, f'/api/v1/namespaces/{namespace}/pods?{selector}', 'PodList')
        except (OSError, HTTPException, KeyError, TypeError, ValueError, AttributeError):
            return False

    def cleanup_confirmed(self, event, request):
        """Read-only Pod/resource absence after trusted stop; never extend a deadline."""
        scope, clusters = identity(event, request), checked_clusters(event, request)
        if scope is None or clusters is None:
            return False
        before = self.store.fencing_record(event['job_id'])
        if (not deadline(event, request, before) or before.get('recovery_phase') != 'OLD_RUN_STOPPED'
                or not before.get('old_run_stop_evidence')):
            return False
        try:
            versions = ({c: self.api.credential_version(c) for c in clusters}
                        if isinstance(self.api, WorkerAPI) else None)
            gone = all(self._gone(c, scope['namespace'], scope['jobset_name']) for c in clusters)
            if versions is not None and any(self.api.credential_version(c) != versions[c] for c in clusters):
                return False
        except (OSError, HTTPException, KeyError, TypeError, ValueError, AttributeError):
            return False
        after = self.store.fencing_record(event['job_id'])
        return (gone and all(before.get(k) == after.get(k) for k in (
            'generation', 'recovery_id', 'recovery_from_gen', 'recovery_to_gen',
            'recovery_phase', 'old_run_stop_evidence', 'stop_wait_deadline')))

    def __call__(self, event, request):
        status = request.get('status', {})
        if status.get('phase') != 'WaitingForStop' or status.get('recoveryProgress') is not None:
            return None
        evidence, clusters = identity(event, request), checked_clusters(event, request)
        if evidence is None or clusters is None:
            return None
        fence = self.store.fencing_record(event['job_id'])
        stop = deadline(event, request, fence)
        if fence.get('recovery_phase') != 'GENERATION_ADVANCED' or self.clock() >= stop:
            return None
        old = (request['metadata'].get('annotations') or {}).get(ANNOTATION)
        if old:
            try:
                previous = json.loads(old)
            except ValueError:
                previous = None
            if isinstance(previous, dict) and previous.get('clusters') == clusters:
                return None
        # Reject a proof assembled from different Secret generations, including
        # rotation between JobSet/Workload/Pod reads or between worker checks.
        try:
            versions = ({cluster: self.api.credential_version(cluster) for cluster in clusters}
                        if isinstance(self.api, WorkerAPI) else None)
            if not all(self.clock() < stop and self._gone(cluster, evidence['namespace'], evidence['jobset_name'])
                       for cluster in clusters):
                return None
            if versions is not None and any(
                    self.api.credential_version(cluster) != versions[cluster] for cluster in clusters):
                return None
        except (OSError, HTTPException, KeyError, TypeError, ValueError, AttributeError):
            return None
        # Recheck durable authority after network I/O. The RR patch itself is resourceVersion guarded.
        fence = self.store.fencing_record(event['job_id'])
        now = self.clock()
        if fence.get('recovery_phase') != 'GENERATION_ADVANCED' or now >= deadline(event, request, fence):
            return None
        evidence.update(clusters=clusters, confirmed_at=datetime.fromtimestamp(now, timezone.utc).isoformat(),
                        checks=[dict(cluster=cluster, kind='automatic', detail='JobSet, Workload and Pod absent')
                                for cluster in clusters])
        return json.dumps(evidence, sort_keys=True, separators=(',', ':'))

    def validate_status(self, event, request, evidence):
        """Require an exact echo of the controller-owned annotation and current worker scope."""
        expected = identity(event, request)
        raw = (request.get('metadata', {}).get('annotations') or {}).get(ANNOTATION)
        try:
            matches = (expected is not None and json.loads(raw) == evidence
                       and all(evidence.get(key) == value for key, value in expected.items())
                       and evidence['clusters'] == checked_clusters(event, request)
                       and all(check['kind'] == 'automatic' for check in evidence['checks']))
        except (TypeError, ValueError):
            matches = False
        if not matches:
            raise RecoveryBlocked('worker stop evidence does not match the current RR annotation and workers')
        fence = self.store.fencing_record(event['job_id'])
        # Previously recorded evidence can accompany NEW_RUN_SUBMITTED after the deadline.
        if fence.get('recovery_phase') == 'GENERATION_ADVANCED':
            stop = deadline(event, request, fence)
            if request['status'].get('phase') == 'Held' or not stop:
                return False
            if self.clock() < stop:
                return True
            # A delayed controller read must not discard a stop already confirmed
            # by both producers before the immutable deadline. Never accept a
            # first late proof, a Held RR, or old evidence without fresh absence.
            try:
                confirmed = datetime.fromisoformat(evidence['confirmed_at'].replace('Z', '+00:00'))
                stopped = datetime.fromisoformat(request['status']['stoppedAt'].replace('Z', '+00:00'))
                created = datetime.fromisoformat(request['metadata']['creationTimestamp'].replace('Z', '+00:00'))
                if (request['status'].get('phase') != 'Executing'
                        or request['status']['recoveryProgress'].get('phase') != 'OLD_RUN_STOPPED'
                        or any(t.tzinfo is None for t in (confirmed, stopped, created))
                        or not created.timestamp() - 30 <= confirmed.timestamp() <= stopped.timestamp() < stop):
                    return False
                versions = ({c: self.api.credential_version(c) for c in evidence['clusters']}
                            if isinstance(self.api, WorkerAPI) else None)
                if not all(self._gone(c, expected['namespace'], expected['jobset_name'])
                           for c in evidence['clusters']):
                    return False
                if versions is not None and any(self.api.credential_version(c) != versions[c]
                                                 for c in evidence['clusters']):
                    return False
            except (OSError, HTTPException, KeyError, TypeError, ValueError, AttributeError):
                return False
            after = self.store.fencing_record(event['job_id'])
            return all(fence.get(k) == after.get(k) for k in (
                'generation', 'recovery_id', 'recovery_from_gen', 'recovery_to_gen',
                'recovery_phase', 'stop_wait_deadline'))
        return True
