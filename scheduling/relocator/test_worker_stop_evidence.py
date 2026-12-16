"""python -m unittest -v test_worker_stop_evidence.py  (쿠버네티스·AWS 없이 돈다)
평소 경로 (GPU-318): 복구 컨트롤러가 워커 API로 옛 JobSet·Workload·Pod 소멸을 확인해 붙인
devoops/worker-stop-verified를 relocator가 WaitingForStop·마감 전에만 받아 그대로 OLD_RUN_STOPPED로 옮기는지 본다."""
import copy
import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import relocator
from test_relocator_flow import ACK, FakeCO, on_worker, original

K = relocator.K
NOW = 2_000_000_000
CREATED = datetime.fromtimestamp(NOW - 10, timezone.utc).isoformat()
CLUSTERS = ["eks-a", "eks-b"]


def proof(**kw):
    """컨트롤러 WorkerStopInput이 주석으로 붙이는 증거 모양 (worker_stop.py)"""
    p = {"schemaVersion": 1, "source": "recovery-controller-worker-api", "kind": "automatic",
         "requestId": "fault-1", "requestUid": "rr-uid", "jobId": "j1", "generation": 2, "toGeneration": 3,
         "namespace": "training", "jobset_name": "job-j1-g0002", "clusters": list(CLUSTERS),
         "confirmed_at": datetime.fromtimestamp(NOW, timezone.utc).isoformat(),
         "checks": [{"cluster": c, "kind": "automatic", "detail": "JobSet, Workload and Pod absent"} for c in CLUSTERS]}
    p.update(kw)
    return p


def rr(value=None, **status):
    ann = {} if value is None else {K.ANN_WORKER_STOP: value if isinstance(value, str) else json.dumps(value)}
    js = original()
    js["metadata"]["name"] = "job-j1-g0002"
    js["metadata"]["labels"][K.LABEL_JOB_ID] = "j1"
    return {"metadata": {"name": "rr1", "namespace": "training", "uid": "rr-uid", "creationTimestamp": CREATED,
                         "resourceVersion": "3", "annotations": ann},
            "spec": {"requestId": "fault-1", "jobRef": "training/job-j1-g0002", "action": "evacuateCluster",
                     "excludeClusters": ["eks-a"], "toGeneration": 3, "stopDeadline": NOW + 20, "jobSet": js,
                     "sourceCluster": "eks-a", "nodes": [{"name": "n1"}]},
            "status": {"phase": "WaitingForStop", "sourceCluster": "eks-a", "seenClusters": ["eks-b"],
                       "isolatedAt": CREATED, **status}}


def ctx(value=None, **status):
    x = relocator.Ctx(None, None, rr(value, **status))
    x.co = FakeCO()
    x.co.live_rr = x.rr
    x.co.delete_namespaced_custom_object = mock.Mock()
    return x


def run_stop(x, mgr_cluster=None, now=NOW, worker=(False, "eks-a 접속 안 됨")):
    with on_worker(mgr_cluster), mock.patch.object(relocator.time, "time", return_value=now), \
            mock.patch.object(relocator.kube, "since", return_value=5), \
            mock.patch.object(relocator, "old_gone_on_worker", return_value=worker) as checked:
        relocator.stop_old(x)
    return checked


class Judge(unittest.TestCase):
    def judge(self, value, **status):
        return relocator.worker_stop_evidence(ctx(value, **status))

    def test_valid_evidence_accepted_verbatim(self):
        rec, why = self.judge(proof())
        self.assertEqual(rec, proof())
        self.assertIn("eks-a, eks-b", why)

    def test_missing_or_broken(self):
        for value in (None, "not-json", "[1]"):
            self.assertIsNone(self.judge(value)[0], value)

    def test_identity_must_match_this_request(self):
        for kw in ({"requestId": "r2"}, {"requestUid": "other"}, {"jobId": "x"}, {"generation": 3},
                   {"generation": "2"}, {"toGeneration": 4}, {"jobset_name": "job-j1-g0003"},
                   {"namespace": "default"}, {"schemaVersion": 2}, {"source": "relocator"}, {"kind": "manual"},
                   {"confirmed_at": ""}):
            self.assertIsNone(self.judge(proof(**kw))[0], kw)

    def test_clusters_must_equal_current_worker_union(self):
        # 워커 목록이 바뀌면(지명된 워커 추가) 새 증거를 기다린다
        rec, why = self.judge(proof(), seenClusters=["eks-b", "eks-c"])
        self.assertIsNone(rec)
        self.assertIn("eks-c", why)
        for clusters in (["eks-a"], ["eks-b", "eks-a"], ["eks-a", "eks-b", "eks-c"], "eks-a"):
            self.assertIsNone(self.judge(proof(clusters=clusters))[0], clusters)
        self.assertIsNone(self.judge(proof(), sourceCluster="")[0])

    def test_one_automatic_check_per_worker(self):
        ok = proof()["checks"]
        for checks in ([], ok[:1], ok + ok[:1], [ok[0], {**ok[1], "kind": "self_fence"}],
                       [ok[0], {**ok[1], "cluster": "eks-c"}], [ok[0], {**ok[1], "detail": ""}], None):
            self.assertIsNone(self.judge(proof(checks=checks))[0], checks)


class StopPath(unittest.TestCase):
    def test_waiting_for_stop_advances_on_worker_evidence(self):
        x = ctx(proof())
        checked = run_stop(x)
        self.assertEqual(x.co.status["phase"], "Executing")
        self.assertTrue(x.co.status["stoppedAt"])
        p = x.co.status["recoveryProgress"]
        self.assertEqual((p["phase"], p["requestId"], p["fromGeneration"], p["toGeneration"]),
                         ("OLD_RUN_STOPPED", "fault-1", 2, 3))
        self.assertEqual(p["oldRunStopEvidence"], proof())   # 컨트롤러가 주석과 완전 일치를 대조한다
        checked.assert_not_called()   # relocator 자체 워커 조회 없이

    def test_only_from_waiting_for_stop(self):
        # 컨트롤러가 조회를 시작하기 전 단계에서 붙은 값은 쓰지 않고 먼저 WaitingForStop을 알린다
        x = ctx(proof(), phase="Executing")
        run_stop(x)
        self.assertEqual(x.co.status["phase"], "WaitingForStop")
        self.assertNotIn("recoveryProgress", x.co.status)

    def test_manager_workload_must_be_gone(self):
        x = ctx(proof())
        run_stop(x, mgr_cluster="eks-a")
        self.assertNotIn("recoveryProgress", x.co.status or {})

    def test_does_not_release_held_or_pass_deadline(self):
        for phase, now in (("Held", NOW + 20), ("WaitingForStop", NOW + 20), ("WaitingForStop", NOW + 999)):
            with self.subTest(phase=phase, now=now):
                x = ctx(proof(), phase=phase)
                run_stop(x, now=now)
                self.assertEqual((x.co.status or {}).get("phase", phase), "Held")
                self.assertNotIn("recoveryProgress", x.co.status or {})

    def test_invalid_evidence_keeps_waiting_and_shows_reason(self):
        x = ctx(proof(), seenClusters=["eks-b", "eks-c"], phase="Executing")
        run_stop(x)
        self.assertEqual(x.co.status["phase"], "WaitingForStop")
        self.assertIn("eks-c", x.co.status["message"])

    def test_own_worker_check_still_works_without_annotation(self):
        x = ctx(None)
        run_stop(x, worker=(True, "eks-a에서도 사라짐"))
        ev = x.co.status["recoveryProgress"]["oldRunStopEvidence"]
        self.assertEqual(ev["confirmed_by"], "relocator")

    def test_resubmit_keeps_evidence_unchanged(self):
        x = ctx(proof())
        run_stop(x)
        x.st = dict(x.co.status)
        x.rr["metadata"]["annotations"].update(ACK)
        relocator.resubmit(x)
        p = x.co.status["recoveryProgress"]
        self.assertEqual(p["phase"], "NEW_RUN_SUBMITTED")
        self.assertEqual(p["oldRunStopEvidence"], proof())


RC = Path(__file__).resolve().parents[2] / "recovery-controller"
try:
    sys.path[:0] = [str(RC)]
    from integrations.relocation_status import RelocationStatusInput   # noqa: E402
    from integrations.worker_stop import ANNOTATION, SOURCE, WorkerStopInput   # noqa: E402
except Exception as e:  # noqa: BLE001
    RelocationStatusInput = None
    WHY = f"recovery-controller import 실패: {e}"
else:
    WHY = ""


@unittest.skipIf(RelocationStatusInput is None, WHY)
class ControllerRoundTrip(unittest.TestCase):
    """컨트롤러가 실제로 만든 주석 -> relocator status -> 컨트롤러 status 검사 통과"""
    EVENT = {"event_id": "fault-1", "job_id": "j1", "generation": 2, "cluster": "eks-a"}

    def setUp(self):
        self.fence = {"recovery_id": "fault-1", "generation": 3, "recovery_from_gen": 2, "recovery_to_gen": 3,
                      "recovery_phase": "GENERATION_ADVANCED", "stop_wait_deadline": NOW + 20}
        self.store = mock.Mock()
        self.store.fencing_record.side_effect = lambda job_id: self.fence
        api = mock.Mock()
        api.get.side_effect = self.response
        self.input = WorkerStopInput(self.store, api, lambda: NOW)

    @staticmethod
    def response(cluster, path):
        if "/jobsets/" in path:
            return 404, {"kind": "Status", "reason": "NotFound", "details": {"name": "job-j1-g0002"}}
        return 200, {"kind": "WorkloadList" if path.endswith("/workloads") else "PodList", "metadata": {}, "items": []}

    def project(self, x):
        req = copy.deepcopy(x.rr)
        req["status"] = copy.deepcopy(x.co.status)
        return RelocationStatusInput(self.store, "training", lambda: NOW, worker_stop_input=self.input)(self.EVENT, req)

    def test_names_match(self):
        self.assertEqual((ANNOTATION, SOURCE), (K.ANN_WORKER_STOP, K.WORKER_STOP_SOURCE))

    def test_controller_annotation_accepted_end_to_end(self):
        x = ctx()
        value = self.input(self.EVENT, x.rr)
        self.assertIsNotNone(value)
        self.assertEqual(json.loads(value), proof())
        x.rr["metadata"]["annotations"][K.ANN_WORKER_STOP] = value
        run_stop(x)
        self.assertEqual(x.co.status["recoveryProgress"]["phase"], "OLD_RUN_STOPPED")
        self.assertTrue(self.project(x))

        self.fence["recovery_phase"] = "OLD_RUN_STOPPED"
        x.st = dict(x.co.status)
        x.rr["status"] = dict(x.co.status)
        x.rr["metadata"]["annotations"].update(ACK)
        relocator.resubmit(x)
        self.assertTrue(self.project(x))

    def test_tampered_status_rejected_by_controller(self):
        x = ctx()
        x.rr["metadata"]["annotations"][K.ANN_WORKER_STOP] = self.input(self.EVENT, x.rr)
        run_stop(x)
        x.co.status["recoveryProgress"]["oldRunStopEvidence"]["checks"][0]["detail"] = "changed"
        with self.assertRaises(Exception):
            self.project(x)


if __name__ == "__main__":
    unittest.main()
