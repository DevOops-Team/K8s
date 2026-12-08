"""EKS 워커 OFF/ON 준비 상태를 확인한다."""
import argparse
from datetime import datetime, timezone
from pathlib import Path
import re
import sys
import time

from kubernetes import client, config
from urllib3.exceptions import HTTPError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "common"))
import fence
import keys as K

# (네임스페이스, 이름 후보). 하나라도 있으면 된다: kind는 upstream manifest, EKS는 Helm 차트 이름을 쓴다 (GPU-236)
DEPLOYMENTS = (("kueue-system", ("kueue-controller-manager",)),
               ("jobset-system", ("jobset-controller", "jobset-controller-manager")))
CLUSTER_QUEUES = ("train-cq", "recovery-cq")
LOCAL_QUEUES = ("queue-heavy", "queue-light", "queue-recovery")
CLUSTER_INFO = "devoops-cluster-info"
# relocator ServiceAccount 후보: EKS는 IaC eks-hub-registration이 kueue-system에 만든다, kind는 platform
RELOCATORS = (("kueue-system", "relocator"), ("platform", "relocator"))
MKC = "multikueueclusters"
REQUEST_TIMEOUT = 10
FINAL = ("Done", "Failed", "Duplicate", "Cancelled")


def parse_ack(value):
    """시간대가 있는 RFC3339 시각만 받는다. 잘못된 값은 아직 없음으로 본다."""
    if not isinstance(value, str) or not re.fullmatch(
            r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})", value):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


class Gate:
    def __init__(self, manager, worker=None):
        self.manager = manager
        self.worker = worker

    def mkc(self, cluster):
        return self.manager.get_cluster_custom_object(
            K.KUEUE_GROUP, K.KUEUE_VERSION, MKC, cluster, _request_timeout=REQUEST_TIMEOUT)

    def patch_mkc(self, cluster, metadata):
        self.manager.patch_cluster_custom_object(
            K.KUEUE_GROUP, K.KUEUE_VERSION, MKC, cluster, {"metadata": metadata}, _request_timeout=REQUEST_TIMEOUT)

    def unfence(self, cluster):
        """라벨과 펜싱 표시를 함께 지운다 (수동 해제, 펜싱한 쪽과 관계없이)"""
        self.patch_mkc(cluster, {"labels": {K.LABEL_FENCED: None},
                                 "annotations": {k: None for k in K.FENCE_MARKS}})

    def mark_eks_off(self, cluster, attempts=3):
        """라벨과 'EKS OFF 펜싱' 표시를 함께 붙인다 (GPU-277). 디스패처는 표시에 적힌 쪽 모두의 조건이 맞을 때만 푼다.
        이미 relocator가 펜싱했으면 붙인 쪽에 eks-off를 더한다 (GPU-341): 장애복구 조건이 먼저 맞아도 EKS를
        다시 만들기 전에는 풀리지 않는다. 표시 없는 옛 라벨이면 누가 붙였는지 몰라 표시하지 않는다(사람이 푼다).
        읽은 뒤 relocator가 펜싱하면 그 표시를 덮지 않도록 resourceVersion을 붙이고, 충돌(409)이면 다시 읽는다"""
        for attempt in range(attempts):
            meta = self.mkc(cluster).get("metadata", {})
            labels, ann = meta.get("labels") or {}, meta.get("annotations") or {}
            fenced = labels.get(K.LABEL_FENCED) == "true"
            owners = fence.owners(ann.get(K.ANN_FENCED_BY)) if fenced else set()   # 라벨 없이 남은 표시는 버린다
            if fenced:
                if K.FENCED_BY_EKS_OFF in owners:
                    return
                if not owners:
                    print("이미 펜싱됨 (붙인 쪽 표시 없음): EKS OFF 표시를 붙이지 않는다. "
                          "ON 때 자동 해제되지 않으므로 장애복구 담당 확인 뒤 on-check --unfence로 지운다")
                    return
                print(f"이미 펜싱됨 ({','.join(sorted(owners))}): EKS OFF 표시를 더한다. "
                      "ON 때 장애복구 쪽 해제 조건까지 맞아야 자동 해제된다")
            body = {"labels": {K.LABEL_FENCED: "true"},
                    "annotations": {K.ANN_FENCED_BY: fence.owners_value(owners | {K.FENCED_BY_EKS_OFF}),
                                    K.ANN_FENCED_WORKER: None}}
            if not fenced:   # 새 펜싱: 라벨 없이 남은 relocator 회차 기록도 버린다
                body["annotations"].update({K.ANN_FENCED_AT: None, K.ANN_FENCED_REQUESTS: None})
            if meta.get("resourceVersion"):
                body["resourceVersion"] = meta["resourceVersion"]
            try:
                self.patch_mkc(cluster, body)
                return
            except client.ApiException as e:
                if e.status != 409 or attempt == attempts - 1:
                    raise

    @staticmethod
    def report_auto_unfence(m):
        ann = (m.get("metadata") or {}).get("annotations") or {}
        if K.FENCED_BY_EKS_OFF not in fence.owners(ann.get(K.ANN_FENCED_BY)):
            return
        if ann.get(K.ANN_FENCED_WORKER):
            print("자동 해제 기준 기록됨: EKS를 다시 만들면 디스패처가 준비 확인 뒤 라벨을 지운다")
        else:
            print("워커 식별값이 기록되지 않음 (워커 끊김·ClusterQueue 없음·자동 해제 꺼짐): "
                  "ON 때 on-check --unfence로 지운다")

    def objects(self, plural, group=K.KUEUE_GROUP, version=K.KUEUE_VERSION):
        """페이지가 나뉘어도 빠짐없이 읽는다."""
        token = None
        while True:
            page = self.manager.list_namespaced_custom_object(
                group, version, K.NAMESPACE, plural, _continue=token, _request_timeout=REQUEST_TIMEOUT)
            yield from page.get("items", [])
            token = (page.get("metadata") or {}).get("continue")
            if not token:
                break

    def off_check(self, cluster):
        self.mkc(cluster)
        failures = []
        for w in self.objects("workloads"):
            st, meta = w.get("status") or {}, w["metadata"]
            if condition(st, "Finished"):
                continue
            owner = next((o.get("name") for o in meta.get("ownerReferences") or []
                          if o.get("kind") == "JobSet"), "미정")
            desc = f"{K.NAMESPACE}/{meta['name']} (jobset {owner})"
            for blocked, reason in (
                    (st.get("clusterName") == cluster, "실행 중"),
                    (cluster in (st.get("nominatedClusterNames") or []), "보내는 중"),
                    ((meta.get("annotations") or {}).get(K.ANN_RESERVED) == cluster, "자리 예약")):
                if blocked:
                    failures.append(f"{reason}: {desc}")
        for rr in self.objects(K.RR_PLURAL, K.RR_GROUP, K.RR_VERSION):
            st = rr.get("status") or {}
            name = rr["metadata"]["name"]
            if not st.get("phase"):
                failures.append(f"처리 전 RR: {name} (대상 미정)")
            elif st["phase"] not in FINAL and cluster in (st.get("sourceCluster"), st.get("targetCluster")):
                failures.append(f"처리 중 RR: {name} ({st['phase']})")
        return verdict(failures, f"OFF 가능: {cluster}")

    def fence(self, cluster, timeout):
        started = datetime.now(timezone.utc).replace(microsecond=0)
        print(f"펜싱 기준 시각: {started.isoformat().replace('+00:00', 'Z')}")
        end = time.monotonic() + timeout
        self.mark_eks_off(cluster)
        try:
            while True:
                m = self.mkc(cluster)
                ack = parse_ack((m.get("metadata", {}).get("annotations") or {}).get(K.ANN_FENCED_ACK))
                if ack is not None and ack > started:
                    self.report_auto_unfence(m)
                    return self.off_check(cluster)
                print(f"fenced-ack: {ack.isoformat() if ack else '아직 없음'}")
                remaining = end - time.monotonic()
                if remaining <= 0:
                    print("디스패처가 안 돌거나 patch 권한이 없음. 디스패처 로그 확인")
                    return 2
                time.sleep(min(2, remaining))
        finally:
            print("라벨은 유지됨. 취소하려면 on-check --unfence가 아니라 "
                  f"kubectl label multikueuecluster {cluster} {K.LABEL_FENCED}-")

    def on_check(self, cluster, no_spare=False, unfence=False):
        co, core, apps = self.worker
        failures = []

        def exists(desc, read, valid=lambda obj: True):
            try:
                obj = read()
            except client.ApiException as e:
                if e.status != 404:
                    raise
                failures.append(f"없음: {desc}")
                return
            if not valid(obj):
                failures.append(f"준비 안 됨: {desc}")

        def first(desc, candidates, read, valid=lambda obj: True):
            """후보 중 처음 있는 것으로 확인한다. 다 없으면 없음"""
            for args in candidates:
                try:
                    obj = read(*args)
                except client.ApiException as e:
                    if e.status != 404:
                        raise
                    continue
                if not valid(obj):
                    failures.append(f"준비 안 됨: {desc} ({'/'.join(args[::-1])})")
                return
            failures.append(f"없음: {desc}")

        for ns, names in DEPLOYMENTS:
            first(f"Deployment {ns}/{'|'.join(names)}", [(name, ns) for name in names],
                  lambda name, ns: apps.read_namespaced_deployment(name, ns, _request_timeout=REQUEST_TIMEOUT),
                  lambda d: (d.status.available_replicas or 0) >= 1)
        for name in CLUSTER_QUEUES:
            exists(f"ClusterQueue {name}", lambda: co.get_cluster_custom_object(
                K.KUEUE_GROUP, K.KUEUE_VERSION, "clusterqueues", name, _request_timeout=REQUEST_TIMEOUT))
        for name in LOCAL_QUEUES:
            exists(f"LocalQueue {name}", lambda: co.get_namespaced_custom_object(
                K.KUEUE_GROUP, K.KUEUE_VERSION, K.NAMESPACE, "localqueues", name, _request_timeout=REQUEST_TIMEOUT))
        exists(f"ConfigMap {CLUSTER_INFO} CLUSTER_NAME={cluster}",
               lambda: core.read_namespaced_config_map(CLUSTER_INFO, K.NAMESPACE, _request_timeout=REQUEST_TIMEOUT),
               lambda cm: (cm.data or {}).get("CLUSTER_NAME") == cluster)
        if not no_spare and not spare_ready(core):
            failures.append("준비 안 됨: 예비 (Running 예비 Pod 또는 Ready 예비 taint GPU 노드)")
        first("ServiceAccount relocator", [(name, ns) for ns, name in RELOCATORS],
              lambda name, ns: core.read_namespaced_service_account(name, ns, _request_timeout=REQUEST_TIMEOUT))
        exists(f"MultiKueueCluster {cluster} Active", lambda: self.mkc(cluster),
               lambda m: condition(m.get("status") or {}, "Active"))
        if failures:
            return verdict(failures, "")
        if unfence:
            self.unfence(cluster)
        print(f"ON 가능: {cluster}")
        return 0


def spare_ready(core):
    """예비 자리가 있나. kind는 자리 표시 Pod, EKS는 예비 노드그룹(devoops/spare taint, ADR-25)이라 둘 중 하나면 된다.
    디스패처도 예비 taint 노드를 자리 표시 Pod와 관계없이 복구 몫으로 센다 (fill_node_capacity)"""
    ps = core.list_namespaced_pod(K.NAMESPACE, _request_timeout=REQUEST_TIMEOUT).items
    if any(p.spec.priority_class_name == K.PLACEHOLDER_PRIORITY_CLASS and p.status.phase == "Running" for p in ps):
        return True
    for n in core.list_node(label_selector=K.GPU_NODE_SELECTOR, _request_timeout=REQUEST_TIMEOUT).items:
        taints = n.spec.taints or []
        ready = any(c.type == "Ready" and c.status == "True" for c in n.status.conditions or [])
        if (ready and not n.spec.unschedulable and any(t.key == K.TAINT_SPARE for t in taints)
                and not any(t.key == K.TAINT_FAULTY for t in taints)):
            return True
    return False


def condition(status, name):
    return any(c.get("type") == name and c.get("status") == "True" for c in status.get("conditions") or [])


def verdict(failures, success):
    for failure in failures:
        print(failure)
    if not failures:
        print(success)
    return int(bool(failures))


def positive(value):
    number = float(value)
    if not 0 < number < float("inf"):
        raise argparse.ArgumentTypeError("양의 유한한 초를 지정한다")
    return number


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    contexts = argparse.ArgumentParser(add_help=False)
    contexts.add_argument("--manager-context", default=argparse.SUPPRESS)
    contexts.add_argument("--worker-context", default=argparse.SUPPRESS)
    parser.add_argument("--manager-context", default="kind-manager")
    parser.add_argument("--worker-context")
    subs = parser.add_subparsers(dest="command", required=True)
    for command in ("off-check", "fence", "on-check"):
        sub = subs.add_parser(command, parents=[contexts])
        sub.add_argument("cluster")
        if command == "fence":
            sub.add_argument("--ack-timeout", type=positive, default=60)
        if command == "on-check":
            sub.add_argument("--no-spare", action="store_true")
            sub.add_argument("--unfence", action="store_true")
    args = parser.parse_args(argv)
    try:
        with config.new_client_from_config(context=args.manager_context) as manager:
            gate = Gate(client.CustomObjectsApi(manager))
            if args.command == "off-check":
                return gate.off_check(args.cluster)
            if args.command == "fence":
                return gate.fence(args.cluster, args.ack_timeout)
            with config.new_client_from_config(context=args.worker_context or f"kind-{args.cluster}") as worker:
                gate.worker = (client.CustomObjectsApi(worker), client.CoreV1Api(worker), client.AppsV1Api(worker))
                return gate.on_check(args.cluster, args.no_spare, args.unfence)
    except (client.ApiException, config.ConfigException, HTTPError, OSError) as e:
        print(f"접속·API 오류: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
