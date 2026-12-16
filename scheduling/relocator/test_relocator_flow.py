"""python -m unittest -v test_relocator_flow.py  (kubernetes 패키지만 필요, 클러스터 없이 돈다)
재배치 실행기 단계 함수를 가짜 API로 돌려 본다. 입력은 RR spec, 결과는 status뿐 (ADR-50)."""
import copy
import unittest
from unittest import mock

from kubernetes import client

import relocator

K = relocator.K
R = relocator.R


class FakeCO:
    """CustomObjectsApi 중 실행기가 쓰는 것만"""

    def __init__(self, delete_error=None, existing=None):
        self.created, self.deleted, self.cluster_patches, self.status = [], [], [], None
        self.delete_error = delete_error
        self.live_rr = None
        self.existing = existing   # get_namespaced_custom_object가 돌려줄 JobSet (None이면 404)

    def patch_namespaced_custom_object_status(self, g, v, ns, plural, name, body):
        self.status = copy.deepcopy(body["status"])

    def create_namespaced_custom_object(self, g, v, ns, plural, body):
        if self.existing is not None:
            raise client.ApiException(status=409)
        made = copy.deepcopy(body)
        made["metadata"]["uid"] = "uid-new"
        self.created.append(made)
        return made

    def get_namespaced_custom_object(self, g, v, ns, plural, name):
        if plural == K.RR_PLURAL and self.live_rr is not None:
            return copy.deepcopy(self.live_rr)
        if self.existing is None:
            raise client.ApiException(status=404)
        return copy.deepcopy(self.existing)

    def delete_namespaced_custom_object(self, g, v, ns, plural, name, **kw):
        if self.delete_error:
            raise self.delete_error
        body = kw.get("body")
        self.deleted.append((ns, name, body.preconditions.uid if body else None))

    def patch_cluster_custom_object(self, *a):
        self.cluster_patches.append(a)

    def get_cluster_custom_object(self, g, v, plural, name):
        meta = copy.deepcopy((getattr(self, "mkc", None) or {}).get(name))
        if meta is None:
            raise client.ApiException(status=404)
        return {"metadata": meta}


def original():
    return {"apiVersion": "jobset.x-k8s.io/v1alpha2", "kind": "JobSet",
            "metadata": {"name": "job-abc-g0001", "labels": {}, "annotations": {}}, "spec": {}}


def rr(action="moveToSpare", annotations=None, spec=None, **status):
    s = {"requestId": "r1", "jobRef": "training/job-abc-g0001", "action": action,
         "excludeNodes": ["gpu-node-1"], "toGeneration": 2, "jobSet": original(), "sourceCluster": "worker1"}
    s.update(spec or {})
    return {"metadata": {"name": "rr1", "namespace": "training", "uid": "u1",
                         "creationTimestamp": "2026-11-06T00:00:00Z", "annotations": dict(annotations or {})},
            "spec": s, "status": status}


def ctx(co, action="moveToSpare", annotations=None, spec=None, **status):
    x = relocator.Ctx(None, None, rr(action, annotations, spec, **status))
    x.co = co
    co.live_rr = x.rr
    return x


ACK = {K.ANN_STOP_RECORDED: "true"}
EVIDENCE = {"generation": 1, "namespace": "training", "jobset_name": "job-abc-g0001", "clusters": ["worker1"],
            "kind": "automatic", "checks": [{"cluster": "worker1", "kind": "automatic", "detail": "gone"}],
            "confirmed_at": "2026-11-06T00:00:30Z"}


def stopped(**extra):
    """옛 실행 종료까지 끝난 status"""
    return dict(sourceCluster="worker1", stoppedAt="2026-11-06T00:00:30Z",
                recoveryProgress={"schemaVersion": 1, "requestId": "r1", "jobId": "abc", "fromGeneration": 1,
                                  "toGeneration": 2, "phase": "OLD_RUN_STOPPED",
                                  "oldRunStopEvidence": copy.deepcopy(EVIDENCE)}, **extra)


class Spec(unittest.TestCase):
    def test_to_generation_must_be_old_plus_one(self):
        for bad in (3, 1, "2", None):
            with self.subTest(bad=bad), self.assertRaises(PermissionError):
                ctx(FakeCO(), spec={"toGeneration": bad}).to_gen()

    def test_missing_original_rejected(self):
        for bad in (None, {"kind": "Job"}, "x"):
            with self.subTest(bad=bad), self.assertRaises(PermissionError):
                ctx(FakeCO(), spec={"jobSet": bad}).original()


class Resubmit(unittest.TestCase):
    def test_waits_for_controller_stop_record(self):
        co = FakeCO()
        relocator.resubmit(ctx(co, **stopped()))
        self.assertEqual(co.created, [])
        self.assertIn("확인 대기", co.status["message"])

    def test_cancel_added_after_list_prevents_create(self):
        co = FakeCO()
        x = ctx(co, annotations=ACK, **stopped())
        co.live_rr = copy.deepcopy(x.rr)
        co.live_rr["metadata"]["annotations"][K.ANN_CANCEL] = "user_stop"
        relocator.resubmit(x)
        self.assertEqual(co.created, [])

    def test_ok_reports_new_run_in_status(self):
        co = FakeCO()
        relocator.resubmit(ctx(co, annotations=ACK, **stopped()))
        self.assertEqual(co.created[0]["metadata"]["name"], "job-abc-g0002")
        p = co.status["recoveryProgress"]
        self.assertEqual(p["phase"], "NEW_RUN_SUBMITTED")
        self.assertEqual(p["newJobSet"], {"name": "job-abc-g0002", "uid": "uid-new"})
        self.assertEqual(p["oldRunStopEvidence"], EVIDENCE)   # 증거는 그대로
        self.assertEqual(co.status["newJob"], "training/job-abc-g0002")
        ann = co.created[0]["metadata"]["annotations"]
        self.assertEqual(ann[K.ANN_PREFERRED], "worker1")
        self.assertEqual(ann[K.ANN_RECOVERY_ID], "r1")
        self.assertNotIn(K.ANN_TARGET, ann)

    def test_evacuate_excludes_source_without_preference(self):
        co = FakeCO()
        relocator.resubmit(ctx(co, action="evacuateCluster", annotations=ACK,
                               spec={"excludeClusters": ["worker1"]}, **stopped()))
        ann = co.created[0]["metadata"]["annotations"]
        self.assertNotIn(K.ANN_PREFERRED, ann)
        self.assertIn("worker1", ann[K.ANN_EXCLUDE].split(','))

    def test_stop_and_release_waits_for_repair_approval(self):
        # 권한·설정 오류 HOLD(GPU-410): 컨트롤러가 수정 승인 전까지 첫 ACK를 주지 않는다 -> 재제출 없이 대기
        co = FakeCO()
        relocator.resubmit(ctx(co, action="stopAndRelease", **stopped()))
        self.assertEqual(co.created, [])
        self.assertIn("수정 대기", co.status["message"])
        self.assertEqual(co.status["recoveryProgress"]["phase"], "OLD_RUN_STOPPED")   # 종료 증거는 그대로 둔다
        self.assertEqual(co.status["recoveryProgress"]["oldRunStopEvidence"], EVIDENCE)

    def test_stop_and_release_resubmits_on_ack_without_preference(self):
        co = FakeCO()
        relocator.resubmit(ctx(co, action="stopAndRelease", annotations=ACK,
                               spec={"nodes": [{"name": "gpu-node-1"}]}, **stopped()))
        self.assertEqual(co.created[0]["metadata"]["name"], "job-abc-g0002")
        self.assertEqual(co.status["recoveryProgress"]["phase"], "NEW_RUN_SUBMITTED")
        ann = co.created[0]["metadata"]["annotations"]
        self.assertNotIn(K.ANN_PREFERRED, ann)   # 노드·클러스터 문제가 아니므로 원래 클러스터·옛 노드를 고집하지 않는다
        self.assertEqual(co.status["pinnedNodes"], [])

    def test_409_same_recovery_is_adopted(self):
        co = FakeCO(existing={"metadata": {"name": "job-abc-g0002", "uid": "uid-old",
                                           "annotations": {K.ANN_RECOVERY_ID: "r1"}}})
        relocator.resubmit(ctx(co, annotations=ACK, **stopped()))
        self.assertEqual(co.status["recoveryProgress"]["newJobSet"]["uid"], "uid-old")

    def test_409_other_recovery_rejected(self):
        co = FakeCO(existing={"metadata": {"name": "job-abc-g0002", "uid": "uid-x",
                                           "annotations": {K.ANN_RECOVERY_ID: "other"}}})
        with self.assertRaises(PermissionError):
            relocator.resubmit(ctx(co, annotations=ACK, **stopped()))

    def test_original_from_other_namespace_rejected(self):
        orig = original()
        orig["metadata"]["namespace"] = "other"
        with self.assertRaises(PermissionError):
            relocator.build_new(ctx(FakeCO(), spec={"jobSet": orig}, sourceCluster="worker1"))

    def test_original_of_other_job_rejected(self):
        orig = original()
        orig["metadata"]["labels"][K.LABEL_JOB_ID] = "zzz"
        with self.assertRaises(PermissionError):
            relocator.build_new(ctx(FakeCO(), spec={"jobSet": orig}, sourceCluster="worker1"))


class PinNodes(unittest.TestCase):
    """restartInPlace는 복구 컨트롤러가 spec으로 준 노드·클러스터를 우선한다(GPU-312). relocator는 조회하지 않는다 (GPU-280)"""

    @staticmethod
    def orig(pods=2):
        o = original()
        o["spec"] = {"replicatedJobs": [{"name": "workers", "replicas": pods, "template": {"spec": {"template": {
            "spec": {"containers": [{"name": "trainer"}]}}}}}]}
        return o

    def build(self, action="restartInPlace", pods=2, **spec):
        x = ctx(FakeCO(), action=action, spec={"jobSet": self.orig(pods), **spec}, sourceCluster="worker1")
        x.workers = mock.Mock(get=mock.Mock(side_effect=AssertionError("워커 조회 금지")))
        with mock.patch.object(relocator.client, "CoreV1Api", side_effect=AssertionError("워커 조회 금지")):
            new = relocator.build_new(x)
        spec = new["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]["spec"]
        node = (spec.get("affinity") or {}).get("nodeAffinity") or {}
        self.assertNotIn("requiredDuringSchedulingIgnoredDuringExecution", node)   # 고정 없음 (GPU-312)
        pins = [e["values"] for t in node.get("preferredDuringSchedulingIgnoredDuringExecution") or []
                for e in t["preference"]["matchExpressions"] if e["key"] == R.HOSTNAME]
        return new["metadata"]["annotations"], pins, x.st["pinnedNodes"]

    NODES = [{"name": "node-2", "instanceId": "i-2"}, {"name": "node-1"}]

    def test_prefers_spec_nodes_and_cluster(self):
        ann, pins, recorded = self.build(nodes=self.NODES, sourceCluster="eks-b")
        self.assertEqual(pins, [["node-1", "node-2"]])
        self.assertEqual(recorded, ["node-1", "node-2"])
        # 원래 클러스터는 우선 힌트. 고정(target-cluster)이 아니라 디스패처가 다른 클러스터도 고를 수 있다
        self.assertNotIn(K.ANN_TARGET, ann)
        self.assertEqual(ann[K.ANN_PREFERRED], "eks-b")   # status.sourceCluster(worker1)가 아니라 spec 값

    def test_fewer_nodes_than_pods_is_allowed(self):
        """옛 노드가 Pod보다 적어도 남는 Pod는 예비·학습 노드로 가면 된다 (GPU-312)"""
        ann, pins, recorded = self.build(pods=2, nodes=[{"name": "node-1"}], sourceCluster="eks-a")
        self.assertEqual((pins, recorded), ([["node-1"]], ["node-1"]))
        self.assertEqual(ann[K.ANN_PREFERRED], "eks-a")

    def test_no_spec_nodes_keeps_old_behavior(self):
        ann, pins, recorded = self.build()
        self.assertEqual((pins, recorded), ([], []))
        self.assertNotIn(K.ANN_TARGET, ann)
        self.assertEqual(ann[K.ANN_PREFERRED], "worker1")

    def test_unrunnable_spec_fails(self):
        cases = {
            "no cluster": dict(nodes=self.NODES, sourceCluster=None),
            "no name": dict(nodes=[{"name": "node-1"}, {"instanceId": "i-2"}], sourceCluster="eks-a"),
            "duplicate": dict(nodes=[{"name": "node-1"}, {"name": "node-1"}], sourceCluster="eks-a"),
        }
        for why, spec in cases.items():
            with self.subTest(why=why):
                with self.assertRaises(PermissionError):
                    self.build(**spec)

    def test_other_actions_ignore_nodes(self):
        for action in ("moveToSpare", "evacuateCluster"):
            with self.subTest(action=action):
                _, pins, recorded = self.build(action=action, nodes=self.NODES, sourceCluster="eks-a")
                self.assertEqual((pins, recorded), ([], []))

    def test_accept_rejects_before_touching_old_job(self):
        x = ctx(FakeCO(), action="restartInPlace",
                spec={"jobSet": self.orig(2), "nodes": [{"name": "node-1"}, {"name": "node-1"}],
                      "sourceCluster": "eks-a"})
        with mock.patch.object(relocator.kube, "workload_for_jobset",
                               side_effect=AssertionError("거부할 요청은 Workload도 안 봄")):
            with self.assertRaises(PermissionError):
                relocator.accept(x, [x.rr])


class Cancel(unittest.TestCase):
    def run_step(self, co, **status):
        x = ctx(co, annotations={K.ANN_CANCEL: "superseded", **ACK}, **status)
        relocator.step(x, [x.rr])
        return co

    def test_action_is_checked_before_cancel(self):
        # stopAndRelease는 받는 action, 모르는 action은 거부 (복구 컨트롤러 #175는 GPU-349)
        co = FakeCO()
        x = ctx(co, action="stopAndRelease", annotations={K.ANN_CANCEL: "superseded"})
        relocator.step(x, [x.rr])
        self.assertEqual(co.status["phase"], "Cancelled")
        x = ctx(FakeCO(), action="stopForRepair", annotations={K.ANN_CANCEL: "superseded"})
        with self.assertRaises(PermissionError):
            relocator.step(x, [x.rr])

    def test_withdraws_own_new_jobset(self):
        co = self.run_step(FakeCO(existing={"metadata": {"name": "job-abc-g0002", "uid": "uid-new",
                                                         "annotations": {K.ANN_RECOVERY_ID: "r1"}}}), **stopped())
        self.assertEqual(co.deleted, [("training", "job-abc-g0002", "uid-new")])
        self.assertEqual(co.status["phase"], "Cancelled")
        self.assertEqual(co.created, [])

    def test_does_not_touch_other_recovery_jobset(self):
        co = self.run_step(FakeCO(existing={"metadata": {"name": "job-abc-g0002", "uid": "uid-x",
                                                         "annotations": {K.ANN_RECOVERY_ID: "other"}}}), **stopped())
        self.assertEqual(co.deleted, [])
        self.assertEqual(co.status["phase"], "Cancelled")

    def test_before_accept_does_nothing_but_cancel(self):
        co = self.run_step(FakeCO())
        self.assertEqual((co.deleted, co.cluster_patches, co.created), ([], [], []))
        self.assertEqual(co.status["phase"], "Cancelled")

    @mock.patch.object(relocator.time, "sleep")
    def test_withdraw_failure_retries_next_loop(self, _sleep):
        co = FakeCO(delete_error=client.ApiException(status=500),
                    existing={"metadata": {"name": "job-abc-g0002", "uid": "uid-new",
                                           "annotations": {K.ANN_RECOVERY_ID: "r1"}}})
        self.run_step(co, **stopped())
        self.assertNotEqual(co.status.get("phase"), "Cancelled")
        self.assertIn("철회 실패", co.status["message"])

    def test_done_request_with_cancel_is_revisited(self):
        done = rr(annotations={K.ANN_CANCEL: "lost"}, phase="Done")
        self.assertTrue(relocator.wanted(done))
        self.assertFalse(relocator.wanted(rr(phase="Done")))
        self.assertFalse(relocator.wanted(rr(annotations={K.ANN_CANCEL: "x"}, phase="Cancelled")))
        self.assertFalse(relocator.wanted(rr(annotations={K.ANN_CANCEL: "x"}, phase="Duplicate")))


def on_worker(cluster):
    """관리 클러스터 Workload가 cluster에 보내져 있는 것처럼 (None = Workload 없음)"""
    wl = None if cluster is None else {"status": {"clusterName": cluster}}
    return mock.patch.object(relocator.kube, "workload_for_jobset", return_value=wl)


class Accept(unittest.TestCase):
    def test_accepts_from_spec_without_store(self):
        co = FakeCO()
        x = ctx(co)
        with on_worker("worker1"):
            self.assertTrue(relocator.accept(x, [x.rr]))
        self.assertEqual(co.status["phase"], "Accepted")
        self.assertEqual((co.status["fromGeneration"], co.status["toGeneration"]), (1, 2))

    def test_bad_to_generation_is_rejected(self):
        x = ctx(FakeCO(), spec={"toGeneration": 5})
        with on_worker("worker1"), self.assertRaises(PermissionError):
            relocator.accept(x, [x.rr])

    def test_missing_workload_fails(self):
        co = FakeCO()
        x = ctx(co)
        with on_worker(None):
            self.assertFalse(relocator.accept(x, [x.rr]))
        self.assertEqual(co.status["phase"], "Failed")

    def test_source_is_recorded_from_spec_not_workload(self):
        # 대상은 spec. Workload가 다른 곳에 보내져 있으면 그곳은 종료 확인 대상(seenClusters)으로만 남긴다
        co = FakeCO()
        x = ctx(co)
        with on_worker("worker2"):
            self.assertTrue(relocator.accept(x, [x.rr]))
        self.assertEqual(co.status["sourceCluster"], "worker1")
        self.assertEqual(co.status["seenClusters"], ["worker2"])

    def test_targets_missing_from_spec_fail_before_lookup(self):
        cases = {"moveToSpare": {"sourceCluster": None},
                 "evacuateCluster": {"excludeClusters": []}}
        for action, spec in cases.items():
            with self.subTest(action=action):
                x = ctx(FakeCO(), action=action, spec=spec)
                with mock.patch.object(relocator.kube, "workload_for_jobset",
                                       side_effect=AssertionError("거부할 요청은 Workload도 안 봄")), \
                        self.assertRaises(PermissionError):
                    relocator.accept(x, [x.rr])

    def test_duplicate_check_ignores_other_namespaces(self):
        co = FakeCO()
        x = ctx(co)
        intruder = rr()
        intruder["metadata"].update(namespace="other", uid="u0", creationTimestamp="2026-11-05T00:00:00Z")
        with on_worker("worker1"):
            self.assertTrue(relocator.accept(x, [intruder, x.rr]))
        self.assertEqual(co.status["phase"], "Accepted")


def _node(name, annotations=None):
    n = mock.Mock()
    n.metadata.name = name
    n.metadata.resource_version = "1"
    n.metadata.annotations = annotations
    n.spec.taints = []
    return n


class FakeCore:
    """워커 CoreV1Api 중 cordon이 쓰는 것만"""

    def __init__(self, gpu_nodes, annotations=None):
        self.gpu_nodes, self.patched, self.bodies = gpu_nodes, [], {}
        self.annotations = annotations or {}   # 노드 이름 -> 이미 붙어 있는 주석

    def list_node(self, **kw):
        return mock.Mock(items=[_node(n) for n in self.gpu_nodes])

    def read_node(self, name, **kw):
        return _node(name, self.annotations.get(name))

    def patch_node(self, name, body, **kw):
        self.patched.append(name)
        self.bodies[name] = body


class Isolate(unittest.TestCase):
    """격리 대상은 spec에서만 (GPU-295). Workload·워커 Pod를 보고 정하지 않는다"""

    def isolate(self, co, action, workers=None, **spec):
        x = ctx(co, action=action, spec=spec, sourceCluster="worker3")   # status 값은 무시돼야 함
        x.workers = workers or mock.Mock(get=mock.Mock(side_effect=AssertionError("워커 조회 금지")))
        with mock.patch.object(relocator.kube, "workload_for_jobset", side_effect=AssertionError("Workload 조회 금지")):
            relocator.isolate(x)
        return x

    def fence(self, existing, **spec):
        co = FakeCO()
        co.mkc = {"worker2": existing}
        with mock.patch.object(relocator.kube, "now_rfc3339", return_value="T1"):
            self.isolate(co, "evacuateCluster", excludeClusters=["worker2"], **spec)
        self.assertEqual([p[2:4] for p in co.cluster_patches], [("multikueueclusters", "worker2")])
        return co, co.cluster_patches[0][4]["metadata"]

    def test_evacuate_fences_spec_exclude_clusters(self):
        # 새 회차: 붙인 쪽·시작 시각·요청 목록(이 요청)을 함께 남긴다 (GPU-341). 라벨 없이 남은 옛 표시는 버린다
        co, body = self.fence({"name": "worker2", "resourceVersion": "5",
                               "annotations": {K.ANN_FENCED_REQUESTS: "training/old:u0", K.ANN_FENCED_BY: "eks-off"}})
        self.assertEqual(body, {"labels": {"devoops/fenced": "true"}, "resourceVersion": "5", "annotations": {
            "devoops/fenced-by": "relocator", K.ANN_FENCED_WORKER: None, K.ANN_FENCED_AT: "T1",
            K.ANN_FENCED_REQUESTS: "training/rr1:u1"}})
        self.assertEqual(co.status["phase"], "Executing")
        self.assertIn("isolatedAt", co.status)

    def test_evacuate_joins_existing_fence_without_overwriting_owner(self):
        # EKS OFF 펜싱 위: 붙인 쪽에 relocator를 더하고 요청을 목록 뒤에 붙인다. 시작 시각은 그대로
        _, body = self.fence({"name": "worker2", "resourceVersion": "5", "labels": {K.LABEL_FENCED: "true"},
                              "annotations": {K.ANN_FENCED_BY: "eks-off", K.ANN_FENCED_AT: "T0",
                                              K.ANN_FENCED_REQUESTS: "training/rr0:u0"}})
        self.assertEqual(body["annotations"], {K.ANN_FENCED_BY: "eks-off,relocator",
                                               K.ANN_FENCED_REQUESTS: "training/rr0:u0,training/rr1:u1"})
        # 다시 해도(단계 재시도) 목록에 두 번 들어가지 않는다
        _, body = self.fence({"name": "worker2", "labels": {K.LABEL_FENCED: "true"},
                              "annotations": {K.ANN_FENCED_BY: "relocator", K.ANN_FENCED_AT: "T0",
                                              K.ANN_FENCED_REQUESTS: "training/rr1:u1"}})
        self.assertEqual(body["annotations"], {})

    def test_evacuate_keeps_unmarked_or_malformed_fence(self):
        # 표시 없는 라벨(사람)은 붙인 쪽을 그대로 둬서 자동 해제되지 않게, 형식 틀린 목록은 고치지 않는다
        _, body = self.fence({"name": "worker2", "labels": {K.LABEL_FENCED: "true"},
                              "annotations": {K.ANN_FENCED_REQUESTS: "garbage"}})
        self.assertEqual(body["annotations"], {K.ANN_FENCED_AT: "T1"})

    def test_evacuate_rereads_on_conflict(self):
        co = FakeCO()
        co.mkc = {"worker2": {"name": "worker2", "resourceVersion": "5"}}
        calls = []

        def patch(*a):
            calls.append(a)
            if len(calls) == 1:   # 읽은 뒤 다른 요청이 먼저 펜싱함
                co.mkc["worker2"] = {"name": "worker2", "resourceVersion": "6", "labels": {K.LABEL_FENCED: "true"},
                                     "annotations": {K.ANN_FENCED_BY: "relocator", K.ANN_FENCED_AT: "T0",
                                                     K.ANN_FENCED_REQUESTS: "training/rr0:u0"}}
                raise client.ApiException(status=409)
        co.patch_cluster_custom_object = patch
        self.isolate(co, "evacuateCluster", excludeClusters=["worker2"])
        self.assertEqual(calls[1][4]["metadata"], {
            "labels": {K.LABEL_FENCED: "true"}, "resourceVersion": "6",
            "annotations": {K.ANN_FENCED_REQUESTS: "training/rr0:u0,training/rr1:u1"}})

    def test_evacuate_without_exclude_clusters_fails(self):
        co = FakeCO()
        for bad in (None, [], [""], "worker2"):
            with self.subTest(bad=bad), self.assertRaises(PermissionError):
                self.isolate(co, "evacuateCluster", excludeClusters=bad)
        self.assertEqual(co.cluster_patches, [])

    def test_evacuate_unknown_cluster_fails(self):
        co = FakeCO()   # MultiKueueCluster 없음 (get 404)
        with self.assertRaises(PermissionError):
            self.isolate(co, "evacuateCluster", excludeClusters=["nope"])

    def test_move_to_spare_cordons_on_spec_source(self):
        core = FakeCore(["gpu-node-1"])
        api = object()
        workers = mock.Mock(get=mock.Mock(return_value={"worker1": api}))
        with mock.patch.object(relocator.client, "CoreV1Api", return_value=core) as made:
            self.isolate(FakeCO(), "moveToSpare", workers=workers, sourceCluster="worker1")
        made.assert_called_once_with(api)
        self.assertEqual(core.patched, ["gpu-node-1"])

    def cordon(self, core, **spec):
        workers = mock.Mock(get=mock.Mock(return_value={"worker1": object()}))
        with mock.patch.object(relocator.client, "CoreV1Api", return_value=core),                 mock.patch.object(relocator.kube, "now_rfc3339", return_value="2026-12-02T00:00:00Z"):
            x = self.isolate(FakeCO(), "moveToSpare", workers=workers, sourceCluster="worker1", **spec)
        return x

    def test_cordon_records_reason_time_and_request_on_node(self):
        # 격리 원인은 spec.reason 그대로, 격리 시각과 요청 이름을 주석으로 남긴다 (GPU-341). taint 값은 그대로 true
        core = FakeCore(["gpu-node-1"])
        x = self.cordon(core, reason="straggler")
        body = core.bodies["gpu-node-1"]
        self.assertEqual(body["metadata"]["annotations"],
                         {"devoops/faulty-reason": "straggler", "devoops/faulty-at": "2026-12-02T00:00:00Z",
                          "devoops/faulty-by": f"{x.ns}/{x.name}"})
        self.assertEqual(body["metadata"]["resourceVersion"], "1")
        self.assertTrue(body["spec"]["unschedulable"])
        self.assertEqual([(t["key"], t["value"]) for t in body["spec"]["taints"]], [("devoops/faulty", "true")])

    def test_cordon_without_usable_reason_records_unknown(self):
        for bad in (None, "", 7, ["straggler"]):
            with self.subTest(bad=bad):
                core = FakeCore(["gpu-node-1"])
                self.cordon(core, reason=bad)
                self.assertEqual(core.bodies["gpu-node-1"]["metadata"]["annotations"]["devoops/faulty-reason"], "unknown")

    def test_cordon_keeps_record_of_earlier_isolation(self):
        # 먼저 격리한 요청의 기록이 있으면 덮어쓰지 않는다. cordon·taint는 다시 맞춘다
        earlier = {"devoops/faulty-reason": "straggler", "devoops/faulty-at": "2026-12-01T08:10:00Z",
                   "devoops/faulty-by": "training/rr-old"}
        core = FakeCore(["gpu-node-1"], annotations={"gpu-node-1": earlier})
        self.cordon(core, reason="hardware")
        body = core.bodies["gpu-node-1"]
        self.assertNotIn("annotations", body["metadata"])
        self.assertTrue(body["spec"]["unschedulable"])

    def test_move_to_spare_without_source_fails(self):
        with self.assertRaises(PermissionError):
            self.isolate(FakeCO(), "moveToSpare", sourceCluster=None)

    def test_stop_and_release_isolates_nothing(self):
        # 격리 대상이 spec에 있어도 cordon·펜싱하지 않는다 (워커·MultiKueueCluster 접근 없음)
        co = FakeCO()
        self.isolate(co, "stopAndRelease", excludeNodes=["gpu-node-1"], excludeClusters=["worker2"])
        self.assertEqual(co.cluster_patches, [])
        self.assertIn("isolatedAt", co.status)

    def test_restart_in_place_isolates_nothing(self):
        co = FakeCO()
        x = self.isolate(co, "restartInPlace")
        self.assertEqual(co.cluster_patches, [])
        self.assertNotIn("oldNodes", x.st)   # 워커에서 옛 노드를 찾아 적지 않는다


def elapsed(seconds):
    """kube.since가 항상 seconds를 돌려주게 (요청 생성·격리·재제출 뒤 지난 시간)"""
    return mock.patch.object(relocator.kube, "since", return_value=seconds)


class StopOld(unittest.TestCase):
    """옛 실행 종료 확인: 결과는 status.recoveryProgress로만. 마감(spec.stopDeadline) 뒤에는 자동 확인으로 진행하지 않는다"""

    def run_stop(self, seconds, gone, confirmed=False, phase="Executing", spec=None):
        co = FakeCO()
        co.delete_namespaced_custom_object = mock.Mock()
        ann = {K.ANN_STOP_CONFIRMED: "true"} if confirmed else None
        x = ctx(co, annotations=ann, spec=spec, phase=phase, sourceCluster="worker1",
                isolatedAt="2026-11-06T00:00:01Z")
        with elapsed(seconds), on_worker(None), \
                mock.patch.object(relocator, "old_gone_on_worker", return_value=(gone, "why")):
            relocator.stop_old(x)
        return co

    def test_manager_gone_waits_for_stop_immediately(self):
        # 관리 Workload가 사라지면 바로 WaitingForStop: 컨트롤러가 워커 조회를 시작한다 (GPU-318). 재제출은 안 함
        co = self.run_stop(5, gone=False)
        self.assertEqual(co.status["phase"], "WaitingForStop")
        self.assertNotIn("recoveryProgress", co.status)
        self.assertNotIn("stoppedAt", co.status)

    def test_manager_workload_left_is_not_waiting_for_stop(self):
        # 관리 Workload가 남아 있으면 다시 지명될 수 있어 컨트롤러 조회 대상(WaitingForStop)으로 두지 않는다
        co = FakeCO()
        co.delete_namespaced_custom_object = mock.Mock()
        x = ctx(co, phase="Executing", sourceCluster="worker1", isolatedAt="2026-11-06T00:00:01Z")
        with elapsed(1), on_worker("worker1"):   # 이유는 기다리지 않고 바로 남긴다 (GPU-350)
            relocator.stop_old(x)
        self.assertEqual(co.status["phase"], "Executing")
        self.assertIn("옛 Workload가 사라지길 기다림", co.status["message"])

    def test_stop_evidence_is_reported_in_status(self):
        co = self.run_stop(30, gone=True)
        p = co.status["recoveryProgress"]
        self.assertEqual((p["schemaVersion"], p["requestId"], p["jobId"], p["fromGeneration"], p["toGeneration"],
                          p["phase"]), (1, "r1", "abc", 1, 2, "OLD_RUN_STOPPED"))
        self.assertNotIn("newJobSet", p)
        ev = p["oldRunStopEvidence"]
        self.assertEqual(ev["generation"], 1)
        self.assertEqual(ev["jobset_name"], "job-abc-g0001")
        self.assertEqual(ev["namespace"], "training")
        self.assertEqual(ev["clusters"], ["worker1"])
        self.assertEqual(ev["kind"], "automatic")
        self.assertEqual(ev["confirmed_at"], co.status["stoppedAt"])
        self.assertEqual(ev["confirmed_by"], "relocator")
        self.assertTrue(ev["recorded_by"])

    def test_self_fence_evidence_for_every_worker(self):
        # relocator는 워커를 조회하지 않으므로 워커마다 컨트롤러가 준 자기 펜싱 확인이 있어야 한다 (GPU-303)
        co = FakeCO()
        co.delete_namespaced_custom_object = mock.Mock()
        x = ctx(co, sourceCluster="worker1", seenClusters=["worker2"], isolatedAt="t")
        x.workers = mock.Mock()
        with elapsed(30), on_worker(None), mock.patch.object(
                relocator, "self_fence_stop_evidence", return_value=(True, "controller verified stop")):
            relocator.stop_old(x)
        x.workers.get.assert_not_called()
        ev = co.status["recoveryProgress"]["oldRunStopEvidence"]
        self.assertEqual(ev["kind"], "self_fence")
        self.assertEqual(ev["clusters"], ["worker1", "worker2"])
        self.assertEqual(ev["checks"], [
            {"cluster": "worker1", "kind": "self_fence", "detail": "controller verified stop"},
            {"cluster": "worker2", "kind": "self_fence", "detail": "controller verified stop"}])

    def test_spec_deadline_controls_stop_transition(self):
        for deadline, expected in ((2100, "Executing"), (2000, "Held")):
            with self.subTest(deadline=deadline):
                co = FakeCO()
                co.delete_namespaced_custom_object = mock.Mock()
                x = ctx(co, spec={"stopDeadline": deadline}, sourceCluster="worker1", isolatedAt="t")
                with elapsed(9999), on_worker(None), mock.patch.object(relocator.time, "time", return_value=2000), \
                        mock.patch.object(relocator, "old_gone_on_worker", return_value=(True, "absent")):
                    relocator.stop_old(x)
                self.assertEqual(co.status["phase"], expected)
                self.assertEqual("recoveryProgress" in co.status, expected == "Executing")

    def test_manual_evidence_does_not_claim_known_human_identity(self):
        co = self.run_stop(1000, gone=False, confirmed=True)
        ev = co.status["recoveryProgress"]["oldRunStopEvidence"]
        self.assertEqual(ev["kind"], "manual")
        self.assertEqual(ev["confirmed_by"], "unknown (RR annotation)")
        self.assertEqual(ev["checks"], [])

    def test_not_gone_after_wait_is_waiting(self):
        co = self.run_stop(121, gone=False)
        self.assertEqual(co.status["phase"], "WaitingForStop")
        self.assertNotIn("recoveryProgress", co.status)

    def test_gone_after_hold_does_not_advance(self):
        co = self.run_stop(relocator.STOP_HOLD_SECONDS + 1, gone=True, phase="WaitingForStop")
        self.assertEqual(co.status["phase"], "Held")
        self.assertNotIn("stoppedAt", co.status)

    def test_confirm_annotation_resumes_after_hold(self):
        co = self.run_stop(relocator.STOP_HOLD_SECONDS + 1, gone=False, confirmed=True, phase="Held")
        self.assertEqual(co.status["phase"], "Executing")
        self.assertEqual(co.status["recoveryProgress"]["phase"], "OLD_RUN_STOPPED")


class StopDeadline(unittest.TestCase):
    def held(self, deadline, now=2000, rr_age=10):
        spec = {} if deadline is None else {"stopDeadline": deadline}
        x = ctx(FakeCO(), spec=spec)
        with mock.patch.object(relocator.time, "time", return_value=now), elapsed(rr_age):
            return relocator.stop_held(x)

    def test_deadline_overrides_old_rr(self):
        self.assertFalse(self.held(2100, rr_age=9999))
        self.assertTrue(self.held(2000))

    def test_rfc3339_and_epoch_strings(self):
        self.assertTrue(self.held("2000"))
        self.assertTrue(self.held("1970-01-01T00:33:20Z"))
        self.assertFalse(self.held("1970-01-01T00:35:00+00:00"))

    def test_missing_deadline_falls_back_to_rr_age(self):
        self.assertFalse(self.held(None, rr_age=899))
        self.assertTrue(self.held("", rr_age=901))

    def test_invalid_deadline_does_not_fall_back_and_resume(self):
        for bad in ("invalid", "2026-11-06T00:00:00"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.held(bad)


class WatchAdmit(unittest.TestCase):
    """입장 대기 시간을 넘겨도 실패로 끝내지 않는다 (복구 판단은 복구 컨트롤러)"""

    def run_watch(self, seconds, wl, jobset_404=False, phase="Executing"):
        co = FakeCO()
        co.get_namespaced_custom_object = (mock.Mock(side_effect=client.ApiException(status=404)) if jobset_404
                                           else mock.Mock(return_value={}))
        x = ctx(co, phase=phase, newJob="training/job-abc-g0002", resubmittedAt="2026-11-06T00:01:00Z")
        with elapsed(seconds), mock.patch.object(relocator.kube, "workload_for_jobset", return_value=wl):
            relocator.watch_admit(x)
        return co

    def test_timeout_marks_delayed_not_failed(self):
        co = self.run_watch(relocator.ADMIT_TIMEOUT_SECONDS + 1, {"status": {}})
        self.assertEqual(co.status["phase"], "AdmitDelayed")

    def test_late_admission_is_done(self):
        wl = {"status": {"clusterName": "worker1", "conditions": [{"type": "Admitted", "status": "True"}]}}
        co = self.run_watch(relocator.ADMIT_TIMEOUT_SECONDS * 2, wl, phase="AdmitDelayed")
        self.assertEqual(co.status["phase"], "Done")
        self.assertEqual(co.status["targetCluster"], "worker1")

    def test_vanished_jobset_fails(self):
        co = self.run_watch(relocator.ADMIT_TIMEOUT_SECONDS + 1, None, jobset_404=True)
        self.assertEqual(co.status["phase"], "Failed")


class Scope(unittest.TestCase):
    def test_request_outside_training_namespace_rejected(self):
        r = rr()
        r["metadata"]["namespace"] = "other"
        r["spec"]["jobRef"] = "other/job-abc-g0001"
        with self.assertRaises(PermissionError):
            relocator.Ctx(None, None, r).job()


if __name__ == "__main__":
    unittest.main()


class ExplicitCancelManagerOnly(unittest.TestCase):
    def test_cancels_both_generations_and_waits_on_manager_only(self):
        from types import SimpleNamespace

        co = FakeCO()
        co.list_cluster_custom_object = mock.Mock(return_value={"items": []})
        co.get_namespaced_custom_object = mock.Mock(side_effect=[
            {"metadata": {"uid": "old", "labels": {K.LABEL_JOB_ID: "abc", K.LABEL_GENERATION: "1"}}},
            {"metadata": {"uid": "new", "labels": {K.LABEL_JOB_ID: "abc", K.LABEL_GENERATION: "2"},
                          "annotations": {K.ANN_RECOVERY_ID: "r1"}}},
        ])
        x = ctx(co, annotations={K.ANN_CANCEL: K.CANCEL_OPERATOR})
        x.mgr = object()
        x.workers = mock.Mock()
        with mock.patch.object(relocator, "gone_on_manager", side_effect=[(True, ""), (False, "남아 있음")]):
            relocator.step(x, [])
        self.assertEqual([item[2] for item in co.deleted], ["old", "new"])
        self.assertNotEqual(co.status.get("phase"), "Cancelled")
        co.get_namespaced_custom_object.side_effect = client.ApiException(status=404)
        with mock.patch.object(relocator, "gone_on_manager", return_value=(True, "")) as gone:
            relocator.step(x, [])
        self.assertEqual(gone.call_count, 2)   # 옛·새 세대, 관리 클러스터만
        self.assertEqual(co.status["phase"], "Cancelled")
        x.workers.get.assert_not_called()


class GoneOnManager(unittest.TestCase):
    """관리 클러스터 확인은 JobSet·Workload까지만. relocator에는 Pod 조회 권한이 없다 (GPU-354)"""

    def check(self, jobset_error, workloads):
        co = mock.Mock()
        co.get_namespaced_custom_object.side_effect = jobset_error
        co.list_namespaced_custom_object.return_value = {"items": workloads}
        x = ctx(FakeCO())
        x.mgr = object()
        with mock.patch.object(relocator.kube, "kueue", return_value=co),                 mock.patch.object(relocator.client, "CoreV1Api") as core:
            result = relocator.gone_on_manager(x, "training", "job-abc-g0002")
        core.assert_not_called()   # Pod 조회 없음: 403으로 취소가 끝나지 않던 원인
        return result

    def test_gone_without_listing_pods(self):
        self.assertEqual(self.check(client.ApiException(status=404), []), (True, "관리 클러스터에서 사라짐"))

    def test_waits_while_jobset_or_workload_remains(self):
        self.assertFalse(self.check(None, [])[0])
        owned = {"metadata": {"ownerReferences": [{"kind": "JobSet", "name": "job-abc-g0002"}]}}
        self.assertEqual(self.check(client.ApiException(status=404), [owned]),
                         (False, "관리 클러스터에 Workload 남아 있음"))

    def test_other_api_errors_still_raise(self):
        with self.assertRaises(client.ApiException):
            self.check(client.ApiException(status=403), [])


class Store(FakeCO):
    """이름별 JobSet을 들고 있다가 지우면 사라지는 가짜 API"""

    def __init__(self, *jobsets, **kw):
        super().__init__(**kw)
        self.jobsets = {j["metadata"]["name"]: j for j in jobsets}

    def get_namespaced_custom_object(self, g, v, ns, plural, name):
        if name not in self.jobsets:
            raise client.ApiException(status=404)
        return copy.deepcopy(self.jobsets[name])

    def delete_namespaced_custom_object(self, g, v, ns, plural, name, **kw):
        super().delete_namespaced_custom_object(g, v, ns, plural, name, **kw)
        self.jobsets.pop(name, None)


def jobset(generation, recovery_id=None, job_id="abc"):
    return {"metadata": {"name": f"job-abc-g{generation:04d}", "uid": f"uid-{generation}",
                         "labels": {K.LABEL_JOB_ID: job_id, K.LABEL_GENERATION: str(generation)},
                         "annotations": {K.ANN_RECOVERY_ID: recovery_id} if recovery_id else {}}}


class ExplicitCancel(unittest.TestCase):
    """학습 중단·운영자 취소: 어느 단계에서든 옛·새 JobSet을 모두 정리한다 (GPU-305)"""

    REASONS = (K.CANCEL_USER_STOP, K.CANCEL_OPERATOR)

    def run_step(self, co, reason, action="moveToSpare", spec=None, **status):
        x = ctx(co, action=action, annotations={K.ANN_CANCEL: reason, **ACK}, spec=spec, **status)
        with mock.patch.object(relocator, "gone_on_manager",
                               side_effect=lambda _x, _ns, name: (name not in co.jobsets, "남아 있음")):
            relocator.step(x, [x.rr])
        return co

    def test_every_stage_removes_what_exists(self):
        old, new = jobset(1), jobset(2, "r1")
        isolated = dict(acceptedAt="t", isolatedAt="t", oldJobUid="uid-1")
        submitted = dict(isolated, **stopped(resubmittedAt="t", newJob="training/job-abc-g0002", newJobUid="uid-2"))
        stages = {
            "접수 전": ([old], {}),
            "격리 뒤": ([old], isolated),
            "종료 확인 중": ([old], dict(isolated, phase="WaitingForStop")),
            "Held": ([], dict(isolated, phase="Held")),
            "재제출 전": ([], dict(isolated, **stopped())),
            "만들고 기록 전에 죽음": ([new], dict(isolated, **stopped())),
            "재제출 뒤": ([new], submitted),
            "Done": ([new], dict(submitted, phase="Done")),
            "Failed": ([old, new], dict(submitted, phase="Failed")),
        }
        for reason in self.REASONS:
            for stage, (existing, status) in stages.items():
                with self.subTest(reason=reason, stage=stage):
                    co = self.run_step(Store(*existing), reason, **status)
                    self.assertEqual([d[2] for d in co.deleted], [j["metadata"]["uid"] for j in existing])
                    self.assertEqual((co.status["phase"], co.created), ("Cancelled", []))

    def test_all_nodes_or_cluster_down(self):
        """여러 노드·클러스터 전체 장애 요청도 같다. 격리나 워커 조회 없이 관리 클러스터에서만 정리"""
        cases = (("moveToSpare", {"excludeNodes": ["gpu-node-1", "gpu-node-2", "gpu-node-3", "gpu-node-4"]}),
                 ("evacuateCluster", {"excludeNodes": [], "excludeClusters": ["worker1"]}))
        for action, spec in cases:
            with self.subTest(action=action):
                co = self.run_step(Store(jobset(1)), K.CANCEL_USER_STOP, action=action, spec=spec)
                self.assertEqual((co.status["phase"], co.cluster_patches), ("Cancelled", []))

    def test_lost_authority_keeps_old_generation(self):
        co = self.run_step(Store(jobset(1), jobset(2, "r1")), "recovery authority changed", **stopped())
        self.assertEqual([d[2] for d in co.deleted], ["uid-2"])
        self.assertEqual(co.status["phase"], "Cancelled")

    @mock.patch.object(relocator.time, "sleep")
    def test_delete_failure_then_next_leader_finishes(self, _sleep):
        co = Store(jobset(1), jobset(2, "r1"), delete_error=client.ApiException(status=500))
        self.run_step(co, K.CANCEL_USER_STOP, **stopped(oldJobUid="uid-1"))
        self.assertNotEqual(co.status.get("phase"), "Cancelled")
        self.assertEqual(len(co.jobsets), 2)
        co.delete_error = None
        self.run_step(co, K.CANCEL_USER_STOP, **co.status)   # 새 Ctx = 재시작·리더 교체
        self.assertEqual((co.status["phase"], co.jobsets), ("Cancelled", {}))

    def test_recreated_jobset_is_kept(self):
        """기록한 UID와 다르면 이름·라벨·복구 ID가 같아도 지우지 않고, 나머지 하나는 정리한다"""
        uids = dict(oldJobUid="uid-1", newJobUid="uid-2")
        cases = {
            "옛 세대 재생성": (1, dict(stopped(), **uids), ["uid-2"]),
            "새 세대 재생성": (2, dict(stopped(), **uids), ["uid-1"]),
            "접수 때 옛 잡 없음": (1, dict(stopped(), **dict(uids, oldJobUid="")), ["uid-2"]),
            "UID 기록 전 버전이 접수": (1, stopped(newJobUid="uid-2"), ["uid-2"]),
        }
        for label, (generation, status, deleted) in cases.items():
            with self.subTest(label):
                old, new = jobset(1), jobset(2, "r1")
                (old if generation == 1 else new)["metadata"]["uid"] = "recreated"
                co = self.run_step(Store(old, new), K.CANCEL_USER_STOP, **status)
                self.assertEqual([d[2] for d in co.deleted], deleted)
                self.assertNotEqual(co.status.get("phase"), "Cancelled")

    def test_cancel_before_accept_then_recreated(self):
        """접수 전 취소도 지우기 전에 UID를 남겨, 다음 루프에서 다시 만든 잡을 지우지 않는다"""
        co = Store(jobset(1))
        with mock.patch.object(relocator, "gone_on_manager", return_value=(False, "남아 있음")):
            x = ctx(co, annotations={K.ANN_CANCEL: K.CANCEL_USER_STOP})
            relocator.step(x, [x.rr])
        self.assertEqual(co.status["oldJobUid"], "uid-1")
        again = jobset(1)
        again["metadata"]["uid"] = "recreated"
        co.jobsets[again["metadata"]["name"]] = again
        self.run_step(co, K.CANCEL_USER_STOP, **co.status)
        self.assertEqual([d[2] for d in co.deleted], ["uid-1"])
        self.assertNotEqual(co.status.get("phase"), "Cancelled")

    def test_never_deletes_jobset_of_others(self):
        for foreign in (jobset(1, job_id="other"), jobset(2, "other-recovery")):
            with self.subTest(name=foreign["metadata"]["name"]):
                co = self.run_step(Store(foreign), K.CANCEL_OPERATOR, **stopped())
                self.assertEqual(co.deleted, [])
                self.assertNotEqual(co.status.get("phase"), "Cancelled")
                self.assertIn("소유권", co.status["message"])
