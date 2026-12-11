"""python -m unittest -v test_dispatcher.py  (쿠버네티스 없이 돈다: 조회·patch를 가짜로 바꿈)"""
import json
import unittest
from unittest import mock

from kubernetes import client

import dispatcher as D
import keys as K
from placement import Cluster

# 쿼터 예약은 기본 켜짐이지만 여기서는 지명·찜 동작만 본다 (쿼터 예약은 test_quota_hold.py)
_quota_hold_off = mock.patch.object(D.quota_hold, "ENABLED", False)


def setUpModule():
    _quota_hold_off.start()


def tearDownModule():
    _quota_hold_off.stop()


def wl(name, gpus, created, *, priority=100, reserved=None, nominated=None):
    ann = {K.ANN_RESERVED: reserved} if reserved else {}
    return {"metadata": {"name": name, "namespace": "training", "creationTimestamp": created, "annotations": ann,
                         "ownerReferences": [{"kind": "JobSet", "name": name}]},
            "spec": {"priority": priority, "podSets": [{"count": gpus, "template": {"spec": {"containers": [
                {"resources": {"requests": {K.GPU: 1}}}]}}}]},
            "status": {"conditions": [{"type": "QuotaReserved", "status": "True",
                                       "lastTransitionTime": "2026-11-10T00:00:00Z"}],
                       **({"nominatedClusterNames": nominated} if nominated else {})}}


def cl(name, free, total=4, **kw):
    return Cluster(name=name, quota_free=free, node_free=free, quota_total=total, node_total=total, **kw)


class Reconcile(unittest.TestCase):
    def run_loop(self, clusters, wls, owner=None, holds=None):
        self.nominated, self.reserved = {}, {}
        owner = owner or (lambda _api, _w: {})
        with mock.patch.object(D, "submission_ready", return_value=True), \
             mock.patch.object(D, "cluster_state", return_value=clusters), \
             mock.patch.object(D, "relocation_holds", return_value=holds or {}), \
             mock.patch.object(D.kube, "list_workloads", return_value=wls), \
             mock.patch.object(D.kube, "owner_annotations", side_effect=owner), \
             mock.patch.object(D, "patch_nomination",
                               side_effect=lambda _m, w, c, _t: self.nominated.__setitem__(w["metadata"]["name"], c)), \
             mock.patch.object(D, "set_reserved",
                               side_effect=lambda _m, w, c: self.reserved.__setitem__(w["metadata"]["name"], c)), \
             mock.patch.object(D, "touch_nomination"):
            D.reconcile(None, None)

    def test_big_job_reserves_and_small_jobs_go_elsewhere(self):
        # 11/10 compare 상황: big(4장)은 들어갈 곳이 없고, 뒤에 온 1장 잡이 빈 칸을 메우려 함
        cs = [cl("worker1", 2), cl("worker2", 1), cl("worker3", 1)]
        self.run_loop(cs, [wl("big", 4, "T1"), wl("s1", 1, "T2"), wl("s2", 1, "T3"), wl("s3", 1, "T4")])
        self.assertEqual(self.nominated, {"s1": "worker2", "s2": "worker3"})   # s3: 찜한 worker1에는 안 감
        # s3도 들어갈 곳이 없으니 남은 워커를 찜한다 (크기와 상관없이 같은 규칙, 먼저 온 순)
        self.assertEqual(self.reserved, {"big": "worker1", "s3": "worker2"})

    def test_older_small_job_goes_first(self):
        # 찜은 뒤 순서 잡만 막는다. 먼저 온 잡은 그대로 빈 패킹
        cs = [cl("worker1", 1), cl("worker2", 0), cl("worker3", 0)]
        self.run_loop(cs, [wl("old", 1, "T1"), wl("big", 4, "T2")])
        self.assertEqual(self.nominated, {"old": "worker1"})
        self.assertEqual(self.reserved, {"big": "worker1"})

    def test_reservation_is_sticky_and_not_rewritten(self):
        cs = [cl("worker1", 2), cl("worker2", 3), cl("worker3", 0)]
        self.run_loop(cs, [wl("big", 4, "T1", reserved="worker1"), wl("s1", 1, "T2")])
        self.assertEqual(self.reserved, {})                      # 그대로라 다시 안 적음
        self.assertEqual(self.nominated, {"s1": "worker2"})

    def test_reserved_job_nominated_when_any_worker_fits(self):
        cs = [cl("worker1", 3), cl("worker2", 4), cl("worker3", 0)]
        self.run_loop(cs, [wl("big", 4, "T1", reserved="worker1"), wl("s1", 1, "T2")])
        self.assertEqual(self.nominated, {"big": "worker2", "s1": "worker1"})   # 찜이 풀려 worker1도 열림

    def test_recovery_ignores_training_reservation(self):
        cs = [cl("worker1", 2), cl("worker2", 0), cl("worker3", 0)]
        self.run_loop(cs, [wl("big", 4, "T1", reserved="worker1"),
                           wl("rec", 1, "T2", priority=K.RECOVERY_PRIORITY_VALUE)])
        self.assertEqual(self.nominated, {"rec": "worker1"})

    def test_training_respects_recovery_reservation(self):
        cs = [cl("worker1", 2), cl("worker2", 0), cl("worker3", 0)]
        self.run_loop(cs, [wl("rec", 4, "T2", priority=K.RECOVERY_PRIORITY_VALUE), wl("s1", 1, "T1")])
        self.assertEqual(self.reserved["rec"], "worker1")
        self.assertEqual(self.nominated, {})

    def test_one_reservation_per_worker(self):
        cs = [cl("worker1", 2), cl("worker2", 1), cl("worker3", 0)]
        self.run_loop(cs, [wl("big1", 4, "T1"), wl("big2", 4, "T2"), wl("s1", 1, "T3")])
        self.assertEqual((self.reserved["big1"], self.reserved["big2"]), ("worker1", "worker2"))
        self.assertEqual(self.nominated, {})                     # s1: worker1·2는 찜, worker3은 빈 자리 없음

    def test_reservation_moves_off_fenced_worker(self):
        cs = [cl("worker1", 2, fenced=True), cl("worker2", 1), cl("worker3", 0)]
        self.run_loop(cs, [wl("big", 4, "T1", reserved="worker1")])
        self.assertEqual(self.reserved, {"big": "worker2"})

    def test_one_failing_job_does_not_stop_the_rest(self):
        def owner(_api, w):
            if w["metadata"]["name"] == "bad":
                raise client.ApiException(status=500, reason="boom")
            return {}
        cs = [cl("worker1", 2), cl("worker2", 0), cl("worker3", 0)]
        with self.assertLogs("dispatcher", level="ERROR"):
            self.run_loop(cs, [wl("bad", 1, "T1"), wl("ok", 1, "T2")], owner)
        self.assertEqual(self.nominated, {"ok": "worker1"})

    def test_failing_job_keeps_its_reservation(self):
        def owner(_api, w):
            if w["metadata"]["name"] == "big":
                raise client.ApiException(status=500, reason="boom")
            return {}
        cs = [cl("worker1", 2), cl("worker2", 1), cl("worker3", 0)]
        with self.assertLogs("dispatcher", level="ERROR"):
            self.run_loop(cs, [wl("big", 4, "T1", reserved="worker1"), wl("s1", 1, "T2")], owner)
        self.assertEqual(self.nominated, {"s1": "worker2"})

    def test_owner_lookup_failure_skips_instead_of_ignoring_exclude(self):
        # 조회 실패를 빈 어노테이션으로 넘기면 exclude한 worker1로 보내게 됨
        def owner(_api, _w):
            raise client.ApiException(status=503, reason="unavailable")
        with self.assertLogs("dispatcher", level="ERROR"):
            self.run_loop([cl("worker1", 4)], [wl("rec", 1, "T1", priority=K.RECOVERY_PRIORITY_VALUE)], owner)
        self.assertEqual(self.nominated, {})

    def test_relocation_hold_keeps_freed_seats_for_new_job(self):
        # 옛 잡이 내려가 worker1에 4장이 비었고, 쿼터를 쥔 학습 잡 wait-c가 기다리는 중 (시나리오 11)
        cs = [cl("worker1", 4), cl("worker2", 0), cl("worker3", 0)]
        self.run_loop(cs, [wl("wait-c", 4, "T1")], holds={"job-a-g0002": ("worker1", 4)})
        self.assertEqual(self.nominated, {})
        # 재제출 잡이 쿼터를 받으면 그 잡만 지켜 둔 클러스터로 들어간다
        cs = [cl("worker1", 4), cl("worker2", 0), cl("worker3", 0)]
        self.run_loop(cs, [wl("wait-c", 4, "T1"), wl("job-a-g0002", 4, "T2", priority=K.RECOVERY_PRIORITY_VALUE)],
                      holds={"job-a-g0002": ("worker1", 4)})
        self.assertEqual(self.nominated, {"job-a-g0002": "worker1"})

    def test_failed_job_seat_is_not_taken_before_the_recovery_request(self):
        # 12/8 eks-b: 4장 잡이 노드 하나를 잃고 실패로 끝남. 남은 노드 3 + 예비 1이 비었고 복구 요청은 아직 없다.
        # worker1을 찜하고 기다리던 학습 3장 잡이 그 자리로 들어가면 복구 잡이 들어갈 곳이 없다 (GPU-354)
        cs = [cl("worker1", 3, spare_free=1, recovery_free=4), cl("worker2", 0)]
        self.run_loop(cs, [wl("wait-3", 3, "T1", reserved="worker1")])
        self.assertEqual(self.nominated, {"wait-3": "worker1"})   # 지키지 않으면 가져간다
        cs = [cl("worker1", 3, spare_free=1, recovery_free=4), cl("worker2", 1)]
        self.run_loop(cs, [wl("wait-3", 3, "T1", reserved="worker1"), wl("small", 1, "T2")],
                      holds={"job-b-g0002": ("worker1", 4)})   # 끝난 잡 이름으로 지킨다
        self.assertEqual(self.nominated, {"small": "worker2"})   # 다른 워커는 그대로 쓴다

    def test_relocation_hold_blocks_other_recovery_jobs_too(self):
        cs = [cl("worker1", 4), cl("worker2", 1), cl("worker3", 0)]
        self.run_loop(cs, [wl("job-b-g0002", 1, "T1", priority=K.RECOVERY_PRIORITY_VALUE)],
                      holds={"job-a-g0002": ("worker1", 4)})
        self.assertEqual(self.nominated, {"job-b-g0002": "worker2"})

    def test_relocation_hold_keeps_only_the_gpus_it_needs(self):
        # 12/4 eks-a: 빈 GPU 5장(예비 1). 1장 복구가 진행 중이어도 먼저 온 3장 복구는 바로 들어간다 (GPU-354)
        rec = dict(priority=K.RECOVERY_PRIORITY_VALUE)
        cs = [cl("worker1", 4, recovery_free=1, spare_free=1)]
        self.run_loop(cs, [wl("job-b-g0002", 3, "T1", **rec), wl("job-a-g0002", 1, "T2", **rec)],
                      holds={"job-a-g0002": ("worker1", 1)})
        self.assertEqual(self.nominated, {"job-b-g0002": "worker1", "job-a-g0002": "worker1"})
        self.assertEqual((cs[0].free_for(True), cs[0].quota_for(True)), (1, 1))   # 5 - 3 - 1, 두 번 빼지 않음

    def test_relocation_hold_seat_survives_another_jobs_reservation(self):
        # 자리가 모자란 다른 복구 잡이 worker1을 찜해도, 지켜 둔 자리의 주인은 들어간다
        rec = dict(priority=K.RECOVERY_PRIORITY_VALUE)
        self.run_loop([cl("worker1", 3)], [wl("job-b-g0002", 3, "T1", **rec), wl("job-a-g0002", 1, "T2", **rec)],
                      holds={"job-a-g0002": ("worker1", 1)})
        self.assertEqual(self.reserved, {"job-b-g0002": "worker1"})
        self.assertEqual(self.nominated, {"job-a-g0002": "worker1"})

    def test_failed_lookup_keeps_relocation_seat(self):
        def owner(_api, w):
            if w["metadata"]["name"] == "job-a-g0002":
                raise client.ApiException(status=500, reason="boom")
            return {}
        with self.assertLogs("dispatcher", level="ERROR"):
            self.run_loop([cl("worker1", 4)], [wl("job-a-g0002", 4, "T1", priority=K.RECOVERY_PRIORITY_VALUE),
                                               wl("small", 1, "T2")], owner, holds={"job-a-g0002": ("worker1", 4)})
        self.assertEqual(self.nominated, {})


class NominatedShare(unittest.TestCase):
    """GPU-372: 지명했지만 관리 쪽 입장 확정 전인 잡의 몫. 워커가 이미 쿼터를 예약했으면 두 번 빼지 않는다"""
    run_loop = Reconcile.run_loop

    @staticmethod
    def just_nominated(name, gpus, cluster="eks-b", **kw):
        w = wl(name, gpus, "T1", nominated=[cluster], **kw)
        w["metadata"]["annotations"][K.ANN_NOMINATED_AT] = str(int(D.time.time()))   # 방금 지명: 다시 지명할 때가 아님
        return w

    def r5(self, b):
        # 12/7 R5: eks-a는 꽉 참, q1(3장)은 방금 eks-b로 지명, q2(1장)가 다음 차례, eks-c는 비어 있음
        cs = [cl("eks-a", 0), b, cl("eks-c", 4)]
        self.run_loop(cs, [self.just_nominated("q1", 3), wl("q2", 1, "T2")])
        return cs

    def test_worker_already_reserved_is_not_deducted_twice(self):
        # 워커 예약량에 q1의 3장이 이미 들어 있고(남은 1), Pod도 떠 있다 -> q2는 eks-b의 남은 1장으로
        b = cl("eks-b", 1, reserved={("training", "q1"): ("train-cq", 3)}, jobset_gpus={("training", "q1"): 3})
        cs = self.r5(b)
        self.assertEqual(self.nominated, {"q2": "eks-b"})
        self.assertEqual((cs[1].quota_free, cs[1].node_free), (0, 0))

    def test_before_worker_reserves_whole_share_is_deducted(self):
        # 워커가 아직 예약하지 않았다: 워커 숫자에 q1이 없으므로 3장을 미리 뺀다 (같은 자리 이중 배정 방지)
        cs = self.r5(cl("eks-b", 4, reserved={}))
        self.assertEqual(self.nominated, {"q2": "eks-b"})
        self.assertEqual((cs[1].quota_free, cs[1].node_free), (0, 0))

    def test_unread_worker_workloads_keep_old_behaviour(self):
        # 워커 Workload를 못 읽었으면 예전처럼 전부 뺀다: eks-b가 1 - 3 = -2로 보여 q2는 eks-c로 (적게 보는 쪽)
        self.r5(cl("eks-b", 1))
        self.assertEqual(self.nominated, {"q2": "eks-c"})

    def test_reserved_job_without_pods_still_takes_nodes(self):
        # 워커가 q1(2장)의 쿼터는 예약했지만 Pod는 아직 없다. eks-b는 노드 1대가 격리돼 3대뿐.
        # 노드에서 2장을 빼지 않으면 쿼터 2·노드 3으로 보여 q2(2장)를 또 보내고, Pod 하나가 갈 노드가 없다
        b = Cluster(name="eks-b", quota_free=2, node_free=3, quota_total=4, node_total=3,
                    reserved={("training", "q1"): ("train-cq", 2)})
        cs = [cl("eks-a", 0), b, cl("eks-c", 4)]
        self.run_loop(cs, [self.just_nominated("q1", 2), wl("q2", 2, "T2")])
        self.assertEqual(self.nominated, {"q2": "eks-c"})
        self.assertEqual((b.quota_free, b.node_free), (2, 1))

    def test_only_unseen_pods_take_nodes(self):
        # q1(3장) Pod 3개 중 1개만 보인다(이미 node_free에서 빠짐) -> 나머지 2장만 노드에서 뺀다
        b = Cluster(name="eks-b", quota_free=1, node_free=3, quota_total=4, node_total=4,
                    reserved={("training", "q1"): ("train-cq", 3)}, jobset_gpus={("training", "q1"): 1})
        self.r5(b)
        self.assertEqual(self.nominated, {"q2": "eks-b"})
        self.assertEqual((b.quota_free, b.node_free), (0, 0))

    def test_recovery_job_takes_spare_node_first(self):
        b = Cluster(name="eks-b", quota_free=4, recovery_free=0, node_free=4, spare_free=1,
                    reserved={("training", "rec"): ("recovery-cq", 1)})
        D.deduct_nominated(b, self.just_nominated("rec", 1, priority=K.RECOVERY_PRIORITY_VALUE))
        self.assertEqual((b.quota_free, b.recovery_free, b.node_free, b.spare_free), (4, 0, 4, 0))

    def test_nomination_log_shows_what_each_worker_had(self):
        b = cl("eks-b", 1, reserved={("training", "q1"): ("train-cq", 3)}, jobset_gpus={("training", "q1"): 3})
        cs = [cl("eks-a", 0), b, cl("eks-c", 4), cl("eks-d", 4, fenced=True), cl("eks-e", 4, active=False)]
        with self.assertLogs("dispatcher", level="INFO") as logs:
            self.run_loop(cs, [self.just_nominated("q1", 3), wl("q2", 1, "T2")])
        line = next(x for x in logs.output if "q2 (GPU 1) -> eks-b" in x)
        self.assertIn("고를 때 쿼터/노드: eks-a 0/0, eks-b 1/1, eks-c 4/4, eks-d 펜싱, eks-e 끊김]", line)


class RecoveryFallback(unittest.TestCase):
    run_loop = Reconcile.run_loop
    def annotations(self, _api, workload):
        if workload['metadata']['name'].startswith('rec'):
            return {K.ANN_RECOVERY_ID: 'r1', K.ANN_PREFERRED: 'eks-a'}
        return {}

    def recovery(self, name='rec', nominated=None):
        return wl(name, 4, 'T1', priority=K.RECOVERY_PRIORITY_VALUE, nominated=nominated)

    def test_source_wins_even_when_another_cluster_has_tighter_fit(self):
        self.run_loop([cl('eks-a', 5, total=5), cl('eks-b', 4)], [self.recovery()], self.annotations)
        self.assertEqual(self.nominated, {'rec': 'eks-a'})

    def test_source_uses_training_plus_spare(self):
        self.run_loop([cl('eks-a', 3, spare_free=1, recovery_free=1), cl('eks-b', 4)],
                      [self.recovery()], self.annotations)
        self.assertEqual(self.nominated, {'rec': 'eks-a'})

    def test_insufficient_source_falls_back_and_releases_its_hold(self):
        self.run_loop([cl('eks-a', 3), cl('eks-b', 4)],
                      [self.recovery(), wl('small', 1, 'T2')], self.annotations,
                      holds={'rec': ('eks-a', 4)})
        self.assertEqual(self.nominated, {'rec': 'eks-b', 'small': 'eks-a'})

    def test_no_cluster_fits_reserves_by_normal_rule_without_partial_nomination(self):
        # GPU-330: 어디에도 자리가 없으면 원래 클러스터가 아니라 평소 찜 규칙(빈 GPU 가장 많은 곳)으로 찜
        self.run_loop([cl('eks-a', 2), cl('eks-b', 3)], [self.recovery()], self.annotations)
        self.assertEqual(self.nominated, {})
        self.assertEqual(self.reserved, {'rec': 'eks-b'})

    def test_source_that_can_never_fit_is_not_reserved(self):
        # GPU-330: eks-a에서 GPU 2장이 cordon돼 일반 2 + 예비 1 = 3장뿐 -> 4장 복구 잡은 영영 못 들어감
        source = Cluster(name='eks-a', quota_free=3, recovery_free=1, node_free=2, spare_free=1,
                         quota_total=4, node_total=2)
        self.run_loop([source, cl('eks-b', 1)], [self.recovery(), wl('small', 1, 'T2')], self.annotations)
        self.assertEqual(self.reserved, {'rec': 'eks-b'})
        self.assertEqual(self.nominated, {'small': 'eks-a'})   # 찜하지 않은 원래 클러스터는 학습 잡이 쓴다

    def test_fenced_source_reserves_another_cluster(self):
        # GPU-330: 원래 클러스터가 펜싱이면 찜 없이 기다리지 않고 다른 클러스터를 찜
        self.run_loop([cl('eks-a', 4, fenced=True), cl('eks-b', 2), cl('eks-c', 3)],
                      [self.recovery()], self.annotations)
        self.assertEqual(self.nominated, {})
        self.assertEqual(self.reserved, {'rec': 'eks-c'})

    def test_source_still_wins_after_reserving_elsewhere(self):
        # GPU-330: 다른 클러스터를 찜해 둔 뒤 원래 클러스터에 자리가 나면 원래 클러스터로 지명
        rec = wl('rec', 4, 'T1', priority=K.RECOVERY_PRIORITY_VALUE, reserved='eks-b')
        self.run_loop([cl('eks-a', 4), cl('eks-b', 4)], [rec], self.annotations)
        self.assertEqual(self.nominated, {'rec': 'eks-a'})

    def test_unreserved_destination_precedes_training_reservation(self):
        self.run_loop([cl('eks-a', 3), cl('eks-b', 4), cl('eks-c', 4)],
                      [wl('heavy', 4, 'T0', reserved='eks-b'), self.recovery()], self.annotations)
        self.assertEqual(self.nominated['rec'], 'eks-c')

    def test_only_reserved_destination_is_used_and_audited(self):
        with self.assertLogs('dispatcher', level='WARNING') as logs:
            self.run_loop([cl('eks-a', 3), cl('eks-b', 4)],
                          [wl('heavy', 4, 'T0', reserved='eks-b'), self.recovery()], self.annotations)
        self.assertEqual(self.nominated['rec'], 'eks-b')
        self.assertTrue(any('heavy' in line and 'rec' in line and 'eks-b' in line for line in logs.output))

    def test_fenced_inactive_and_excluded_destinations_are_not_used(self):
        for changes in ({'fenced': True}, {'active': False}, {}):
            def annotations(api, w):
                return dict(self.annotations(api, w), **{K.ANN_EXCLUDE: 'eks-b' if not changes else ''})
            with self.subTest(changes=changes):
                self.run_loop([cl('eks-a', 3), cl('eks-b', 4, **changes)], [self.recovery()], annotations)
                self.assertEqual(self.nominated, {})

    def test_explicit_target_stays_hard_for_normal_and_recovery_jobs(self):
        for priority in (100, K.RECOVERY_PRIORITY_VALUE):
            self.run_loop([cl('eks-a', 3), cl('eks-b', 4)], [wl('pinned', 4, 'T1', priority=priority)],
                          lambda _a, _w: {K.ANN_TARGET: 'eks-a', K.ANN_PREFERRED: 'eks-a', K.ANN_RECOVERY_ID: 'r'})
            self.assertEqual(self.nominated, {})

    def test_failed_nomination_can_be_replaced_after_existing_retry_interval(self):
        self.run_loop([cl('eks-a', 3), cl('eks-b', 4)], [self.recovery(nominated=['eks-a'])], self.annotations)
        self.assertEqual(self.nominated, {'rec': 'eks-b'})

    def test_same_loop_does_not_double_book_fallback(self):
        self.run_loop([cl('eks-a', 3), cl('eks-b', 4)], [self.recovery('rec1'), self.recovery('rec2')], self.annotations)
        self.assertEqual(self.nominated, {'rec1': 'eks-b'})


class FencedAck(unittest.TestCase):
    """GPU-125: 끝까지 돈 루프만, fenced로 본 클러스터에만 그 루프 시작 시각을 남긴다"""

    def test_marks_only_fenced_clusters_with_loop_start(self):
        co = mock.Mock()
        with mock.patch.object(D.kube, "kueue", return_value=co):
            D.ack_fenced(None, [cl("eks-a", 0, fenced=True), cl("eks-b", 4)], "2026-11-11T05:00:00Z")
        co.patch_cluster_custom_object.assert_called_once_with(
            K.KUEUE_GROUP, K.KUEUE_VERSION, "multikueueclusters", "eks-a",
            {"metadata": {"annotations": {K.ANN_FENCED_ACK: "2026-11-11T05:00:00Z"}}})

    def test_patch_failure_does_not_raise(self):
        co = mock.Mock()
        co.patch_cluster_custom_object.side_effect = client.ApiException(status=403)
        with mock.patch.object(D.kube, "kueue", return_value=co):
            D.ack_fenced(None, [cl("eks-a", 0, fenced=True), cl("eks-b", 0, fenced=True)], "t")
        self.assertEqual(co.patch_cluster_custom_object.call_count, 2)

    def test_reconcile_returns_what_it_saw_even_when_all_disconnected(self):
        cs = [cl("eks-a", 0, fenced=True, active=False)]
        with mock.patch.object(D, "cluster_state", return_value=cs), \
                mock.patch.object(D.kube, "list_workloads", return_value=[]):
            self.assertIs(D.reconcile(None, None), cs)

    def test_failed_loop_leaves_no_ack(self):
        class Stop(Exception):
            pass
        elector = mock.Mock()
        elector.is_leader.return_value = True
        with mock.patch.object(D.kube, "manager_client"), mock.patch.object(D.kube, "Workers"), \
             mock.patch.object(D.leader, "Elector", return_value=elector), \
             mock.patch.object(D, "reconcile", side_effect=RuntimeError("boom")), \
             mock.patch.object(D, "ack_fenced") as ack, \
             mock.patch.object(D.time, "sleep", side_effect=Stop):
            with self.assertRaises(Stop):
                D.main()
        ack.assert_not_called()


OLD_ID, NEW_ID = "uid-train-1,uid-rec-1", "uid-train-2,uid-rec-2"


def fenced_cluster(by=K.FENCED_BY_EKS_OFF, seen=None, worker=NEW_ID, fenced=True, active=True, spare=1):
    """worker: 지금 워커 ClusterQueue UID ("train,recovery"), None이면 ClusterQueue 없음"""
    ann = {k: v for k, v in ((K.ANN_FENCED_BY, by), (K.ANN_FENCED_WORKER, seen)) if v}
    queues = dict(zip(("train-cq", "recovery-cq"), worker.split(","))) if worker else {}
    return cl("eks-a", 4, fenced=fenced, active=active, meta={"name": "eks-a", "resourceVersion": "7", "annotations": ann},
              queues=queues, spare_total=spare)


class AutoUnfence(unittest.TestCase):
    """GPU-277: EKS OFF 펜싱만 워커가 다시 만들어지면 푼다. relocator 펜싱·겹친 펜싱은 남긴다"""

    def setUp(self):
        D._unfence_wait.clear()

    def run_once(self, c, error=None):
        co = mock.Mock()
        if error:
            co.patch_cluster_custom_object.side_effect = error
        with mock.patch.object(D.kube, "kueue", return_value=co):
            D.auto_unfence(None, [c])
        return [call.args[4]["metadata"] for call in co.patch_cluster_custom_object.call_args_list]

    def test_records_worker_while_still_up(self):
        self.assertEqual(self.run_once(fenced_cluster(worker=OLD_ID)),
                         [{"annotations": {K.ANN_FENCED_WORKER: OLD_ID}, "resourceVersion": "7"}])

    def test_same_worker_keeps_fence(self):
        # 펜싱 뒤 EKS를 내리기 전이거나 잠깐 끊겼다 돌아온 같은 워커
        self.assertEqual(self.run_once(fenced_cluster(seen=OLD_ID, worker=OLD_ID)), [])

    def test_down_worker_waits(self):
        for c in (fenced_cluster(seen=OLD_ID, active=False), fenced_cluster(seen=OLD_ID, worker=None)):
            self.assertEqual(self.run_once(c), [])

    def test_recreated_worker_unfences(self):
        patches = self.run_once(fenced_cluster(seen=OLD_ID))
        self.assertEqual(len(patches), 1)
        record = json.loads(patches[0]["annotations"].pop(K.ANN_AUTO_UNFENCED))
        self.assertEqual(patches, [{
            "labels": {K.LABEL_FENCED: None},
            "annotations": {k: None for k in K.FENCE_MARKS}, "resourceVersion": "7"}])
        self.assertEqual((record["by"], record["owners"]), ("dispatcher", [K.FENCED_BY_EKS_OFF]))

    def test_recreated_without_spare_waits_and_warns_once(self):
        with self.assertLogs("dispatcher", "WARNING") as logs:
            self.assertEqual(self.run_once(fenced_cluster(seen=OLD_ID, spare=0)), [])
            self.assertEqual(self.run_once(fenced_cluster(seen=OLD_ID, spare=0)), [])
            D.log.warning("끝")
        self.assertEqual(sum("자동 해제 대기" in line for line in logs.output), 1)

    def test_unmarked_unknown_and_unrecorded_relocator_fences_are_left(self):
        # 표시 없음·모르는 쪽은 사람이 푼다. relocator 표시뿐이고 회차 요청 목록이 없으면(옛 relocator) 풀지 않는다
        with mock.patch.object(D, "RELOCATOR_UNFENCE", "on"):
            for by in (None, "someone", "eks-off,someone", K.FENCED_BY_RELOCATOR):
                self.assertEqual(self.run_once(fenced_cluster(by=by, seen=OLD_ID)), [])

    def test_eks_off_waits_for_relocator_when_both_fenced(self):
        # EKS를 다시 만들었어도 같이 펜싱한 relocator 쪽 조건(요청 목록 없음)이 안 맞으면 남는다
        with mock.patch.object(D, "RELOCATOR_UNFENCE", "on"):
            self.assertEqual(self.run_once(fenced_cluster(by="eks-off,relocator", seen=OLD_ID)), [])

    def test_stale_marks_cleared_after_manual_unfence(self):
        self.assertEqual(self.run_once(fenced_cluster(fenced=False, seen=OLD_ID)), [{
            "annotations": {K.ANN_FENCED_BY: None, K.ANN_FENCED_WORKER: None}, "resourceVersion": "7"}])
        self.assertEqual(self.run_once(fenced_cluster(by=None, fenced=False)), [])

    def test_conflict_is_left_for_next_loop(self):
        self.run_once(fenced_cluster(seen=OLD_ID), error=client.ApiException(status=409))   # 예외 없이 끝남

    def test_reconcile_runs_it_and_survives_failure(self):
        with mock.patch.object(D, "cluster_state", return_value=[]), \
                mock.patch.object(D.kube, "list_workloads", return_value=[]), \
                mock.patch.object(D, "relocation_holds", return_value={}), \
                mock.patch.object(D, "auto_unfence", side_effect=RuntimeError("boom")) as run:
            D.reconcile(None, None)
        run.assert_called_once()

    def test_disabled(self):
        with mock.patch.object(D, "AUTO_UNFENCE", False), mock.patch.object(D, "RELOCATOR_UNFENCE", "off"), \
                mock.patch.object(D, "cluster_state", return_value=[]), \
                mock.patch.object(D.kube, "list_workloads", return_value=[]), \
                mock.patch.object(D, "relocation_holds", return_value={}), \
                mock.patch.object(D, "auto_unfence") as run:
            D.reconcile(None, None)
        run.assert_not_called()

    def test_capacity_fill_records_queue_uids_and_spare(self):
        def node(name, spare):
            n = mock.Mock()
            n.metadata.name = name
            n.status.conditions = [mock.Mock(type="Ready", status="True")]
            n.status.allocatable = {K.GPU: "1"}
            n.spec.unschedulable = False
            n.spec.taints = [mock.Mock(key=K.TAINT_SPARE)] if spare else []
            return n
        api = mock.Mock()
        api.list_cluster_custom_object.return_value = {"items": [
            {"metadata": {"name": "train-cq", "uid": "u1"}, "spec": {},
             "status": {"conditions": [{"type": "Active", "status": "True"}]}},
            {"metadata": {"name": "recovery-cq", "uid": "u2"}, "spec": {}}]}
        core = mock.Mock()
        pod = mock.Mock()
        pod.metadata.namespace, pod.metadata.labels = "training", {"jobset.sigs.k8s.io/jobset-name": "job-a-g0001"}
        pod.metadata.deletion_timestamp = None
        pod.status.phase, pod.spec.node_name, pod.spec.containers = "Pending", None, []
        core.list_pod_for_all_namespaces.return_value.items = [pod]
        core.list_node.return_value.items = [node("n1", False), node("n2", True)]
        c = Cluster("eks-a")
        self.assertIsNone(c.pod_jobsets)
        with mock.patch.object(D.kube, "kueue", return_value=api), \
                mock.patch.object(D.client, "CoreV1Api", return_value=core):
            D.fill_capacity(c, None)
        self.assertEqual(D.worker_identity(c), "u1,u2")
        self.assertEqual(c.spare_total, 1)
        self.assertEqual(c.queues_active, {"train-cq": True, "recovery-cq": False})
        self.assertEqual(c.pod_jobsets, {("training", "job-a-g0001")})


REQS = "training/rr1:u1"


def fence_rr(name="rr1", uid="u1", stop=True, phase="Executing", clusters=("eks-a",), checks=("eks-a",),
             action="evacuateCluster", exclude=("eks-a",), job="job-a-g0001"):
    ann = {K.ANN_STOP_RECORDED: "true"} if stop else {}
    ev = {"clusters": list(clusters), "checks": [{"cluster": x, "kind": "automatic", "detail": "gone"} for x in checks]}
    return {"metadata": {"name": name, "namespace": "training", "uid": uid, "annotations": ann},
            "spec": {"action": action, "excludeClusters": list(exclude), "jobRef": f"training/{job}"},
            "status": {"phase": phase, "recoveryProgress": {"oldRunStopEvidence": ev}}}


def reloc_cluster(by=K.FENCED_BY_RELOCATOR, reqs=REQS, seen=None, worker=NEW_ID, active=True, spare=1, train=4,
                  queues_active=True, pods=()):
    ann = {k: v for k, v in ((K.ANN_FENCED_BY, by), (K.ANN_FENCED_REQUESTS, reqs), (K.ANN_FENCED_WORKER, seen),
                             (K.ANN_FENCED_AT, "2026-12-02T03:00:00Z")) if v}
    queues = dict(zip(("train-cq", "recovery-cq"), worker.split(",")))
    return Cluster(name="eks-a", fenced=True, active=active, node_total=train, spare_total=spare,
                   meta={"name": "eks-a", "resourceVersion": "7", "annotations": ann}, queues=queues,
                   queues_active={q: queues_active for q in queues}, pod_jobsets=None if pods is None else set(pods))


class RelocatorAutoUnfence(unittest.TestCase):
    """GPU-341: relocator 펜싱은 회차 요청 전부 종료 확인 + 워커 정상이 AUTO_UNFENCE_STABLE_SECONDS 연속일 때만 푼다"""

    def setUp(self):
        D._unfence_wait.clear()
        D._unfence_stable.clear()
        self.now = 1000.0
        patches = [mock.patch.object(D, "RELOCATOR_UNFENCE", "on"), mock.patch.object(D, "UNFENCE_STABLE_SECONDS", 300),
                   mock.patch.object(D, "UNFENCE_STABLE_GAP", 30),
                   mock.patch.object(D.time, "time", side_effect=lambda: self.now)]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def run_at(self, t, c, rrs=None, error=None):
        self.now = t
        co = mock.Mock()
        if isinstance(rrs, Exception):
            co.list_namespaced_custom_object.side_effect = rrs
        else:
            co.list_namespaced_custom_object.return_value = {"items": [fence_rr()] if rrs is None else rrs}
        if error:
            co.patch_cluster_custom_object.side_effect = error
        with mock.patch.object(D.kube, "kueue", return_value=co):
            D.auto_unfence(None, [c])
        return [call.args[4]["metadata"] for call in co.patch_cluster_custom_object.call_args_list]

    def steady(self, until, c_fn=reloc_cluster, step=10, rrs=None, start=1000):
        out = []
        for t in range(start, until + 1, step):
            out = self.run_at(t, c_fn(), rrs)
            if out:
                return t, out
        return None, out

    def test_unfences_after_stable_seconds_with_record(self):
        t, patches = self.steady(1400)
        self.assertEqual(t, 1300)   # 1000에 확인 시작, 300초 연속
        record = json.loads(patches[0]["annotations"].pop(K.ANN_AUTO_UNFENCED))
        self.assertEqual(patches, [{"labels": {K.LABEL_FENCED: None},
                                    "annotations": {k: None for k in K.FENCE_MARKS}, "resourceVersion": "7"}])
        self.assertEqual((record["owners"], record["requests"], record["fencedAt"]),
                         ([K.FENCED_BY_RELOCATOR], REQS, "2026-12-02T03:00:00Z"))
        self.assertTrue(record["stableSince"].endswith("Z"))

    def test_unfences_with_only_training_or_only_spare_gpu(self):
        # 스팟 용량 부족으로 한쪽 노드만 돌아온 워커도 푼다 (GPU-354)
        for kw in ({"train": 1, "spare": 0}, {"train": 0, "spare": 1}):
            with self.subTest(kw=kw):
                D._unfence_stable.clear()
                t, patches = self.steady(1400, c_fn=lambda kw=kw: reloc_cluster(**kw))
                self.assertEqual(t, 1300)
                self.assertEqual(patches[0]["labels"], {K.LABEL_FENCED: None})

    def test_dry_run_only_logs(self):
        with mock.patch.object(D, "RELOCATOR_UNFENCE", "dry-run"), self.assertLogs("dispatcher", "WARNING") as logs:
            self.assertEqual(self.steady(1590), (None, []))
        self.assertEqual(sum("dry-run" in line for line in logs.output), 1)

    def test_off_ignores_relocator_fence(self):
        with mock.patch.object(D, "RELOCATOR_UNFENCE", "off"):
            self.assertEqual(self.steady(1600), (None, []))

    def test_failure_in_between_restarts_count(self):
        self.steady(1200)
        self.run_at(1210, reloc_cluster(queues_active=False))   # 한 번 실패
        t, _ = self.steady(1600, start=1220)
        self.assertEqual(t, 1520)

    def test_gap_restarts_count(self):
        self.run_at(1000, reloc_cluster())
        self.run_at(1200, reloc_cluster())   # 확인 사이 200초 (루프 멈춤·재시작) -> 여기서 다시 시작
        self.assertEqual(self.run_at(1210, reloc_cluster()), [])
        self.assertEqual(D._unfence_stable["eks-a"]["since"], 1200)

    def test_new_request_restarts_count(self):
        self.steady(1250)
        reqs = REQS + ",training/rr2:u2"
        rrs = [fence_rr(), fence_rr("rr2", "u2")]
        t, _ = self.steady(1700, c_fn=lambda: reloc_cluster(reqs=reqs), rrs=rrs, start=1260)
        self.assertEqual(t, 1560)

    def test_conflict_on_unfence_restarts_count(self):
        self.steady(1290)
        self.run_at(1300, reloc_cluster(), error=client.ApiException(status=409))
        self.assertNotIn("eks-a", D._unfence_stable)

    def assert_blocked(self, c=None, rrs=None, reason=""):
        with self.assertLogs("dispatcher", "WARNING") as logs:
            self.assertEqual(self.run_at(1000, c or reloc_cluster(), rrs), [])
            self.assertEqual(self.run_at(2000, c or reloc_cluster(), rrs), [])
        self.assertNotIn("eks-a", D._unfence_stable)
        self.assertTrue(any(reason in line for line in logs.output), logs.output)

    def test_blocked_by_request_state(self):
        cases = [
            ([fence_rr(stop=False, phase="Held")], "옛 실행 종료 기록 없음 (Held)"),
            ([fence_rr(phase="WaitingForStop")], "rr1 WaitingForStop"),
            ([fence_rr(stop=False, phase="Cancelled")], "옛 실행 종료 기록 없음 (Cancelled)"),
            ([fence_rr(clusters=("eks-b",), checks=("eks-b",))], "clusters에 eks-a 없음"),
            ([fence_rr(checks=())], "checks에 eks-a 없음"),
            ([], "rr1 요청 없음"),
            ([fence_rr(uid="u9")], "UID 다름"),
            ([fence_rr(), fence_rr("rr2", "u2", stop=False, phase="Accepted")], "rr2 이 클러스터를 비우는 중"),
            (RuntimeError("down"), "재배치 요청 조회 실패"),
        ]
        for rrs, reason in cases:
            with self.subTest(reason=reason):
                D._unfence_wait.clear()
                self.assert_blocked(rrs=rrs, reason=reason)

    def test_blocked_by_fence_record_or_worker(self):
        cases = [
            (reloc_cluster(reqs=None), "요청 목록 없음"),
            (reloc_cluster(reqs="rr1"), "요청 목록 형식 오류"),
            (reloc_cluster(active=False), "워커 연결 안 됨"),
            (reloc_cluster(queues_active=False), "ClusterQueue 준비 안 됨"),
            (reloc_cluster(train=0, spare=0), "GPU 없음"),
            (reloc_cluster(pods=None), "워커 Pod 조회 안 됨"),
            (reloc_cluster(pods=[("training", "job-a-g0001")]), "옛 JobSet Pod 남음 job-a-g0001"),
        ]
        for c, reason in cases:
            with self.subTest(reason=reason):
                D._unfence_wait.clear()
                self.assert_blocked(c=c, reason=reason)

    def test_other_jobs_pods_and_finished_unlisted_requests_do_not_block(self):
        rrs = [fence_rr(), fence_rr("old", "u0", stop=False, phase="Done"), fence_rr("x", "u3", exclude=("eks-b",),
                                                                                       stop=False)]
        t, _ = self.steady(1400, c_fn=lambda: reloc_cluster(pods=[("training", "job-b-g0001")]), rrs=rrs)
        self.assertEqual(t, 1300)

    def test_both_owners_need_both_conditions(self):
        both = "eks-off,relocator"
        # EKS가 그대로(식별값 같음)면 relocator 조건이 맞아도 남는다
        self.assertEqual(self.steady(1600, c_fn=lambda: reloc_cluster(by=both, seen=NEW_ID)), (None, []))
        # 다시 만들어졌으면 relocator 조건이 정한 시간 연속 맞을 때 푼다
        t, patches = self.steady(2000, c_fn=lambda: reloc_cluster(by=both, seen=OLD_ID), start=1610)
        self.assertEqual(t, 1910)
        self.assertEqual(json.loads(patches[0]["annotations"][K.ANN_AUTO_UNFENCED])["owners"],
                         [K.FENCED_BY_EKS_OFF, K.FENCED_BY_RELOCATOR])

    def test_stale_relocator_marks_cleared_when_label_gone(self):
        c = reloc_cluster()
        c.fenced = False
        self.assertEqual(self.run_at(1000, c), [{"annotations": {
            K.ANN_FENCED_BY: None, K.ANN_FENCED_AT: None, K.ANN_FENCED_REQUESTS: None}, "resourceVersion": "7"}])


def rr(action="moveToSpare", phase="Executing", **st):
    status = {"phase": phase, "sourceCluster": "worker1", "jobId": "a", "toGeneration": 2,
              "isolatedAt": D.kube.now_rfc3339(), **st}
    return {"spec": {"action": action}, "status": {k: v for k, v in status.items() if v is not None}}


def failed(name, gpus, cluster="worker1", reason="Failed", at=None):
    """돌다가 끝난 Workload"""
    w = wl(name, gpus, "T0")
    w["metadata"]["ownerReferences"][0]["uid"] = f"uid-{name}"
    w["status"]["clusterName"] = cluster
    w["status"]["conditions"].append({"type": "Finished", "status": "True", "reason": reason,
                                      "lastTransitionTime": at or D.kube.now_rfc3339()})
    return w


def pending_rr(job="job-a-g0001", action="restartInPlace", phase=None, **st):
    """복구 컨트롤러가 만들었고 relocator가 아직 접수하지 않은 요청"""
    return {"spec": {"action": action, "jobRef": f"training/{job}"},
            "status": {k: v for k, v in {"phase": phase, **st}.items() if v is not None}}


def rejected_js(name="job-a-g0001", gen="1", state="REJECTED", uid=None):
    """복구 컨트롤러가 거절 표시를 남긴 관리 JobSet (GPU-380 계약)"""
    return {"metadata": {"name": name, "namespace": "training", "uid": uid or f"uid-{name}", "annotations": {
        K.ANN_RECOVERY_STATE: state, K.ANN_RECOVERY_EVENT_ID: "evt-1", K.ANN_RECOVERY_GENERATION: gen,
        K.ANN_RECOVERY_REASON: "NEEDS_CONFIG_FIX"}}}


class FailedHolds(unittest.TestCase):
    """돌던 잡이 실패로 끝난 자리를 복구 요청이 접수될 때까지 지킨다 (GPU-354)"""

    def setUp(self):
        D._rejected.clear()
        D._reject_warned.clear()

    def holds(self, rrs, wls, clusters=None, jobsets=()):
        """jobsets: 관리 클러스터에 있는 JobSet. 없는 이름은 404, 예외를 넣으면 그 조회는 그 예외로 실패"""
        by_name = {j["metadata"]["name"]: j for j in jobsets if isinstance(j, dict)}
        errors = [j for j in jobsets if isinstance(j, Exception)]

        def get(_group, _version, _ns, _plural, name):
            if errors:
                raise errors[0]
            if name not in by_name:
                raise client.ApiException(status=404)
            return by_name[name]

        co = self.co = mock.Mock()
        co.list_namespaced_custom_object.return_value = {"items": rrs}
        co.get_namespaced_custom_object.side_effect = get
        with mock.patch.object(D.kube, "kueue", return_value=co):
            return D.relocation_holds(None, list(wls), clusters)

    def test_failed_job_holds_its_cluster_before_any_request(self):
        self.assertEqual(self.holds([], [failed("job-a-g0001", 4, "worker2")]), {"job-a-g0001": ("worker2", 4)})
        # 요청이 생겼지만 relocator가 아직 접수하지 않은 동안에도 지킨다
        self.assertEqual(self.holds([pending_rr()], [failed("job-a-g0001", 3)]), {"job-a-g0001": ("worker1", 3)})

    def test_accepted_request_hands_over_to_relocation_hold(self):
        accepted = {"spec": {"action": "restartInPlace", "jobRef": "training/job-a-g0001"},
                    "status": {"phase": "Executing", "sourceCluster": "worker1", "jobId": "a", "toGeneration": 2,
                               "gpus": 4, "isolatedAt": D.kube.now_rfc3339()}}
        self.assertEqual(self.holds([accepted], [failed("job-a-g0001", 4)]), {"job-a-g0002": ("worker1", 4)})

    def test_leaving_or_ended_requests_do_not_hold(self):
        for r in (pending_rr(action="evacuateCluster"), pending_rr(action="stopAndRelease"),
                  pending_rr(phase="Failed"), pending_rr(phase="Done"),
                  pending_rr(phase="Duplicate"), pending_rr(phase="Cancelled")):
            self.assertEqual(self.holds([r], [failed("job-a-g0001", 4)]), {}, r)
        # 다른 잡의 요청은 상관없다
        self.assertEqual(self.holds([pending_rr("job-b-g0001", phase="Done")], [failed("job-a-g0001", 4)]),
                         {"job-a-g0001": ("worker1", 4)})

    def test_only_failures_of_jobs_that_ran(self):
        self.assertEqual(self.holds([], [failed("job-a-g0001", 4, reason="Succeeded")]), {})
        self.assertEqual(self.holds([], [failed("job-a-g0001", 4, cluster=None)]), {})   # 입장 전에 끝남
        no_reason = failed("job-a-g0001", 4)
        del no_reason["status"]["conditions"][-1]["reason"]
        self.assertEqual(self.holds([], [no_reason]), {})
        deleting = failed("job-a-g0001", 4)
        deleting["metadata"]["deletionTimestamp"] = "T9"   # 사용자 중단: 지워지는 중
        self.assertEqual(self.holds([], [deleting]), {})

    def test_expires(self):
        self.assertEqual(self.holds([], [failed("job-a-g0001", 4, at="2020-01-01T00:00:00Z")]), {})
        self.assertEqual(D.FAILED_HOLD_SECONDS, 80)

    def test_pending_request_keeps_the_seat_past_the_limit(self):
        # 요청이 생긴 뒤 접수되기 직전에 상한이 지나도 풀지 않는다. 재배치 자리 지키기와 같은 상한까지만
        late = D.time.strftime("%Y-%m-%dT%H:%M:%SZ", D.time.gmtime(D.time.time() - D.FAILED_HOLD_SECONDS - 5))
        self.assertEqual(self.holds([], [failed("job-a-g0001", 4, at=late)]), {})
        self.assertEqual(self.holds([pending_rr()], [failed("job-a-g0001", 4, at=late)]),
                         {"job-a-g0001": ("worker1", 4)})
        self.assertEqual(self.holds([pending_rr()], [failed("job-a-g0001", 4, at="2020-01-01T00:00:00Z")]), {})

    def test_another_generation_of_the_same_job_is_not_blocked(self):
        # 요청 없이 새 세대가 온 경우(사용자 재시작): 지키면 자기 새 세대를 막는다
        self.assertEqual(self.holds([], [failed("job-a-g0001", 4), wl("job-a-g0002", 4, "T1")]), {})
        self.assertEqual(self.holds([], [failed("job-a-g0001", 4), wl("job-b-g0001", 4, "T1")]),
                         {"job-a-g0001": ("worker1", 4)})

    def test_switch_off(self):
        with mock.patch.object(D, "FAILED_HOLD", False):
            self.assertEqual(self.holds([], [failed("job-a-g0001", 4)]), {})

    def test_rejected_recovery_releases_the_seat_at_once(self):
        # 복구 컨트롤러가 거절을 남기면 요청이 오지 않는다 -> FAILED_HOLD_SECONDS를 기다리지 않는다 (GPU-380)
        with self.assertLogs("dispatcher", level="INFO") as logs:
            self.assertEqual(self.holds([], [failed("job-a-g0001", 4)], jobsets=[rejected_js()]), {})
        self.assertEqual(len([m for m in logs.output if "복구 거절됨" in m and "evt-1" in m]), 1)
        # 다른 잡의 자리는 그대로 지킨다
        self.assertEqual(self.holds([], [failed("job-a-g0001", 4), failed("job-b-g0001", 2, "worker2")],
                                    jobsets=[rejected_js()]), {"job-b-g0001": ("worker2", 2)})

    def test_rejection_is_trusted_only_for_this_execution(self):
        held = {"job-a-g0002": ("worker1", 4)}
        for js in (rejected_js("job-a-g0002", gen="1"),            # 표시의 세대가 이 JobSet의 세대가 아님
                   rejected_js("job-a-g0002", gen="2", uid="other"),  # 같은 이름으로 다시 만들어진 JobSet
                   rejected_js("job-a-g0002", gen="2", state="HOLD"),  # 거절이 아닌 표시
                   {"metadata": {"name": "job-a-g0002", "uid": "uid-job-a-g0002"}}):   # 표시 없음
            self.assertEqual(self.holds([], [failed("job-a-g0002", 4)], jobsets=[js]), held, js)
        self.assertEqual(self.holds([], [failed("job-a-g0002", 4)], jobsets=[rejected_js("job-a-g0002", gen="2")]), {})

    def test_pending_request_wins_over_rejection(self):
        # 요청이 이미 있으면 복구가 온다: 표시를 보지 않고 계속 지킨다
        self.assertEqual(self.holds([pending_rr()], [failed("job-a-g0001", 4)], jobsets=[rejected_js()]),
                         {"job-a-g0001": ("worker1", 4)})
        self.co.get_namespaced_custom_object.assert_not_called()

    def test_unknown_rejection_keeps_the_seat(self):
        # 조회가 안 되면 거절 여부를 모른다 -> 지금까지처럼 지킨다. 경고는 한 번만
        held = {"job-a-g0001": ("worker1", 4)}
        with self.assertLogs("dispatcher", level="WARNING") as logs:
            for _ in range(2):
                self.assertEqual(self.holds([], [failed("job-a-g0001", 4)],
                                            jobsets=[client.ApiException(status=403)]), held)
        self.assertEqual(len([m for m in logs.output if "거절 표시 조회 실패" in m]), 1)
        with self.assertNoLogs("dispatcher", level="WARNING"):   # JobSet이 이미 없음: 조용히 지킨다
            self.assertEqual(self.holds([], [failed("job-a-g0001", 4)]), held)

    def test_rejection_is_looked_up_once_and_forgotten_after_the_window(self):
        w = failed("job-a-g0001", 4)
        self.assertEqual(self.holds([], [w], jobsets=[rejected_js()]), {})
        self.assertEqual(self.holds([], [w], jobsets=[rejected_js()]), {})   # 확인한 거절은 다시 조회하지 않는다
        self.co.get_namespaced_custom_object.assert_not_called()
        self.assertEqual(D._rejected, {"uid-job-a-g0001"})
        self.holds([], [failed("job-a-g0001", 4, at="2020-01-01T00:00:00Z")])   # 지킬 구간이 끝남
        self.assertEqual(D._rejected, set())

    def test_lookup_only_while_waiting_for_a_request(self):
        # 지킬 대상이 아닌 잡(정상 완료·입장 전 종료·기한 지남)은 JobSet을 조회하지 않는다
        self.holds([], [failed("job-a-g0001", 4, reason="Succeeded"), failed("job-b-g0001", 4, cluster=None),
                        failed("job-c-g0001", 4, at="2020-01-01T00:00:00Z")])
        self.co.get_namespaced_custom_object.assert_not_called()

    def test_logged_once(self):
        D._failed_hold_logged.clear()
        with self.assertLogs("dispatcher", level="INFO") as logs:
            self.holds([], [failed("job-a-g0001", 4)])
            self.holds([], [failed("job-a-g0001", 4)])
        self.assertEqual(len([m for m in logs.output if "실패로 끝남" in m]), 1)

    # ---- 관리 쪽 반영 전에 워커에서 먼저 끝난 잡 (12/8 17:00: 한 루프 늦게 지켜 대기 잡이 자리를 가져감)
    @staticmethod
    def running(name="job-a-g0001", gpus=2, cluster="worker1"):
        """관리 쪽에서는 아직 실행 중인 Workload"""
        w = wl(name, gpus, "T0")
        w["metadata"]["ownerReferences"][0]["uid"] = f"uid-{name}"
        w["status"]["clusterName"] = cluster
        return w

    @staticmethod
    def worker(name="worker1", seen=(), finished=None, **kw):
        """워커에서 읽은 Workload: seen = 있는 이름, finished = {이름: (reason, 시각)}"""
        finished = {("training", n): v for n, v in (finished or {}).items()}
        return cl(name, 0, worker_seen={("training", n) for n in seen} | set(finished), worker_finished=finished, **kw)

    def setUp_gone(self):
        D._worker_gone.clear()
        self.addCleanup(D._worker_gone.clear)

    def test_failed_on_worker_is_held_in_the_same_loop(self):
        self.setUp_gone()
        now = D.kube.now_rfc3339()
        ws = [self.worker(finished={"job-a-g0001": ("Failed", now)})]
        D._failed_hold_logged.clear()
        with self.assertLogs("dispatcher", level="INFO") as logs:
            self.assertEqual(self.holds([], [self.running()], ws), {"job-a-g0001": ("worker1", 2)})
        self.assertTrue(any("워커에서 (관리 쪽 반영 전) 실패로 끝남" in m for m in logs.output))
        # 다음 루프에 관리 쪽에도 실패가 찍히면 기존 지키기가 그대로 이어받는다
        self.assertEqual(self.holds([], [failed("job-a-g0001", 2)], ws), {"job-a-g0001": ("worker1", 2)})
        # 복구 요청이 접수되면 재배치 자리 지키기로 넘어간다
        accepted = {"spec": {"action": "restartInPlace", "jobRef": "training/job-a-g0001"},
                    "status": {"phase": "Executing", "sourceCluster": "worker1", "jobId": "a", "toGeneration": 2,
                               "gpus": 2, "isolatedAt": D.kube.now_rfc3339()}}
        self.assertEqual(self.holds([accepted], [self.running()], ws), {"job-a-g0002": ("worker1", 2)})

    def test_worker_states_that_are_not_held(self):
        self.setUp_gone()
        now = D.kube.now_rfc3339()
        for ws in ([self.worker(finished={"job-a-g0001": ("Succeeded", now)})],   # 정상 완료
                   [self.worker(seen=["job-a-g0001"])],                         # 워커에서도 아직 실행 중
                   [cl("worker1", 0)],                                          # 워커 Workload를 못 읽음
                   [self.worker(active=False)],                                 # 워커 끊김
                   [self.worker("worker2")],                                    # 다른 워커의 목록
                   []):
            self.assertEqual(self.holds([], [self.running()], ws), {}, ws)
        # 오래전에 끝난 실패는 상한이 지났다
        self.assertEqual(self.holds([], [self.running()],
                                    [self.worker(finished={"job-a-g0001": ("Failed", "2020-01-01T00:00:00Z")})]), {})
        # 같은 잡의 새 세대가 이미 있으면 막지 않는다
        self.assertEqual(self.holds([], [self.running(), wl("job-a-g0002", 2, "T1")],
                                    [self.worker(finished={"job-a-g0001": ("Failed", now)})]), {})
        # 사용자 중단: 관리 쪽에서 지워지는 중
        stopping = self.running()
        stopping["metadata"]["deletionTimestamp"] = "T9"
        self.assertEqual(self.holds([], [stopping], [self.worker()]), {})

    def test_gone_from_worker_is_held_up_to_the_limit(self):
        # 워커에 Workload가 없으면 이유를 모르므로 지킨다. 처음 본 시각부터 FAILED_HOLD_SECONDS까지
        self.setUp_gone()
        ws = [self.worker(seen=["other"])]
        self.assertEqual(self.holds([], [self.running()], ws), {"job-a-g0001": ("worker1", 2)})
        (k, first), = D._worker_gone.items()
        self.assertEqual(self.holds([], [self.running()], ws), {"job-a-g0001": ("worker1", 2)})
        self.assertEqual(D._worker_gone, {k: first})   # 처음 본 시각을 유지
        D._worker_gone[k] = "2020-01-01T00:00:00Z"
        self.assertEqual(self.holds([], [self.running()], ws), {})
        # 다시 보이면 잊는다
        self.assertEqual(self.holds([], [self.running()], [self.worker(seen=["job-a-g0001"])]), {})
        self.assertEqual(D._worker_gone, {})

    def test_worker_failure_respects_rejection(self):
        # 복구 거절 표시가 이미 있으면 워커에서 본 실패도 지키지 않는다
        self.setUp_gone()
        ws = [self.worker(finished={"job-a-g0001": ("Failed", D.kube.now_rfc3339())})]
        self.assertEqual(self.holds([], [self.running()], ws, jobsets=[rejected_js()]), {})


class RelocationHolds(unittest.TestCase):
    def holds(self, rrs, wls=(), clusters=None):
        co = mock.Mock()
        co.list_namespaced_custom_object.return_value = {"items": rrs}
        with mock.patch.object(D.kube, "kueue", return_value=co):
            return D.relocation_holds(None, list(wls), clusters)

    def test_submitted_job_releases_insufficient_source_hold(self):
        self.assertEqual(self.holds([rr()], [wl('job-a-g0002', 4, 'T1')], [cl('worker1', 3)]), {})
        self.assertEqual(self.holds([rr()], [wl('job-a-g0002', 4, 'T1')], [cl('worker1', 4)]),
                         {'job-a-g0002': ('worker1', 4)})

    def test_in_place_actions_hold_source(self):
        self.assertEqual(self.holds([rr(gpus=3)]), {"job-a-g0002": ("worker1", 3)})
        self.assertEqual(self.holds([rr("restartInPlace")]), {"job-a-g0002": ("worker1", D.MAX_JOB_GPUS)})

    def test_overlapping_relocations_on_one_cluster_are_both_held(self):
        rrs = [rr(gpus=3, jobId="b", isolatedAt=D.kube.now_rfc3339()), rr(gpus=1, stoppedAt=D.kube.now_rfc3339())]
        self.assertEqual(self.holds(rrs), {"job-b-g0002": ("worker1", 3), "job-a-g0002": ("worker1", 1)})
        # 앞 재배치가 지킨 수를 빼고 남은 GPU로 제출본이 들어갈 수 있는지 본다
        self.assertEqual(self.holds(rrs, [wl("job-a-g0002", 2, "T1")], [cl("worker1", 4)]),
                         {"job-b-g0002": ("worker1", 3)})

    def test_leaving_actions_and_finished_requests_do_not_hold(self):
        self.assertEqual(self.holds([rr("evacuateCluster")]), {})
        # 권한·설정 오류 HOLD 정리(GPU-410): 수정될 때까지 재제출이 없으니 자리를 지키지 않는다
        self.assertEqual(self.holds([rr("stopAndRelease"), rr("stopAndRelease", stoppedAt=D.kube.now_rfc3339())]), {})
        self.assertEqual(self.holds([rr(phase="Done"), rr(phase="Failed"), rr(phase="Duplicate"), rr(phase="Cancelled")]), {})

    def test_not_before_isolation_or_without_source(self):
        self.assertEqual(self.holds([rr(phase="Accepted", isolatedAt=None)]), {})
        self.assertEqual(self.holds([rr(sourceCluster="")]), {})

    @staticmethod
    def running_old(name="job-a-g0001", gpus=3, cluster="worker1"):
        w = wl(name, gpus, "T0")
        w["status"]["clusterName"] = cluster
        return w

    @staticmethod
    def new_rr(action="moveToSpare", created=None, phase=None, **spec):
        """복구 컨트롤러가 막 만든 요청 (relocator가 아직 격리 전)"""
        spec = {"action": action, "jobRef": "training/job-a-g0001", "sourceCluster": "worker1", "toGeneration": 2,
                **spec}
        return {"metadata": {"creationTimestamp": created or D.kube.now_rfc3339()},
                "spec": {k: v for k, v in spec.items() if v is not None},
                "status": {"phase": phase} if phase else {}}

    def test_running_job_held_from_request_creation(self):
        # GPU-415: 스트래글러 이전은 옛 실행이 도는 중에 요청이 온다. 접수·격리 전부터 옛 잡 크기만큼 지킨다
        self.assertEqual(self.holds([self.new_rr()], [self.running_old()]), {"job-a-g0002": ("worker1", 3)})
        self.assertEqual(self.holds([self.new_rr(phase="Accepted")], [self.running_old()]),
                         {"job-a-g0002": ("worker1", 3)})
        self.assertEqual(self.holds([self.new_rr("restartInPlace")], [self.running_old()]),
                         {"job-a-g0002": ("worker1", 3)})

    def test_request_hold_needs_running_old_job_and_spec(self):
        self.assertEqual(self.holds([self.new_rr()]), {})   # 옛 잡이 이미 없음
        gone = self.running_old()
        gone["metadata"]["deletionTimestamp"] = D.kube.now_rfc3339()
        self.assertEqual(self.holds([self.new_rr()], [gone]), {})
        for bad in (self.new_rr(sourceCluster=None), self.new_rr(toGeneration=None), self.new_rr(toGeneration="2"),
                    self.new_rr(jobRef="training/not-a-job"), self.new_rr("evacuateCluster"),
                    self.new_rr(phase="Failed"), self.new_rr(created="2020-01-01T00:00:00Z")):
            self.assertEqual(self.holds([bad], [self.running_old()]), {}, bad)

    def test_request_hold_released_when_new_job_placed(self):
        wls = [self.running_old(), wl("job-a-g0002", 3, "T1", nominated=["worker1"])]
        self.assertEqual(self.holds([self.new_rr()], wls), {})

    def test_failed_old_job_is_not_held_twice(self):
        # 이미 실패로 끝난 잡은 실패한 잡 자리 지키기가 옛 이름으로 지킨다. 새 이름으로 또 빼지 않는다
        self.assertEqual(self.holds([self.new_rr()], [failed("job-a-g0001", 3)]), {"job-a-g0001": ("worker1", 3)})

    def test_released_when_new_job_is_placed(self):
        self.assertEqual(self.holds([rr()], [wl("job-a-g0002", 4, "T1", nominated=["worker1"])]), {})
        self.assertEqual(self.holds([rr()], [wl("job-a-g0002", 4, "T1")]), {"job-a-g0002": ("worker1", 4)})   # 대기 중

    def test_expires(self):
        self.assertEqual(self.holds([rr(isolatedAt="2020-01-01T00:00:00Z")]), {})
        # 옛 실행 종료가 늦었으면 종료 시각부터 다시 센다
        self.assertEqual(self.holds([rr(isolatedAt="2020-01-01T00:00:00Z", stoppedAt=D.kube.now_rfc3339())]),
                         {"job-a-g0002": ("worker1", D.MAX_JOB_GPUS)})

    def test_lookup_failure_means_no_holds(self):
        self.assertEqual(self._lookup_failure([]), {})
        self.assertEqual(self._lookup_failure([failed("job-a-g0001", 4)]), {})   # 요청을 못 보면 실패한 잡 자리도 안 지킨다

    def _lookup_failure(self, wls):
        co = mock.Mock()
        co.list_namespaced_custom_object.side_effect = client.ApiException(status=403)
        with mock.patch.object(D.kube, "kueue", return_value=co), self.assertLogs("dispatcher", level="WARNING"):
            return D.relocation_holds(None, wls)





class FillCapacity(unittest.TestCase):
    """예비 노드(devoops/spare taint)의 GPU는 자리 표시 Pod가 있든 없든 복구 잡 몫 (11/10 정본 I4)"""

    @staticmethod
    def node(name, *, spare=False, gpus=1, ready=True, cordon=False):
        from types import SimpleNamespace as N
        taints = [N(key=K.TAINT_SPARE)] if spare else []
        return N(metadata=N(name=name), spec=N(unschedulable=cordon, taints=taints),
                 status=N(allocatable={K.GPU: str(gpus)}, conditions=[N(type="Ready", status="True" if ready else "False")]))

    @staticmethod
    def pod(node, gpus=1, placeholder=False):
        from types import SimpleNamespace as N
        ct = N(resources=N(requests={K.GPU: str(gpus)}))
        return N(spec=N(node_name=node, containers=[ct],
                        priority_class_name=K.PLACEHOLDER_PRIORITY_CLASS if placeholder else None))

    def fill(self, nodes, pods):
        from types import SimpleNamespace as N
        core = mock.Mock()
        core.list_pod_for_all_namespaces.return_value = N(items=pods)
        core.list_node.return_value = N(items=nodes)
        kq = mock.Mock()
        kq.list_cluster_custom_object.return_value = {"items": [
            {"spec": {"resourceGroups": [{"flavors": [{"resources": [{"name": K.GPU, "nominalQuota": "4"}]}]}]},
             "status": {}},
            {"spec": {"resourceGroups": [{"flavors": [{"resources": [{"name": K.GPU, "nominalQuota": "1",
                                                                       "lendingLimit": "0"}]}]}]}, "status": {}}]}
        c = Cluster(name="w", active=True)
        with mock.patch.object(D.client, "CoreV1Api", return_value=core), mock.patch.object(D.kube, "kueue", return_value=kq):
            D.fill_capacity(c, object())
        return c

    def test_spare_without_placeholder_is_recovery_only(self):
        nodes = [self.node(f"g{i}") for i in range(4)] + [self.node("s", spare=True)]
        c = self.fill(nodes, [])
        self.assertEqual((c.node_free, c.spare_free, c.node_total), (4, 1, 4))
        self.assertEqual(c.free_for(False), 4)
        self.assertEqual(c.free_for(True), 5)

    def test_spare_with_placeholder_and_busy_spare(self):
        nodes = [self.node("g0"), self.node("s1", spare=True), self.node("s2", spare=True)]
        c = self.fill(nodes, [self.pod("s1", placeholder=True), self.pod("s2")])   # s2는 복구 잡이 쓰는 중
        self.assertEqual((c.node_free, c.spare_free), (1, 1))

    def test_cordoned_spare_not_counted(self):
        c = self.fill([self.node("s", spare=True, cordon=True)], [])
        self.assertEqual(c.spare_free, 0)

    @staticmethod
    def pending(gpus=1, *, spare_toleration=False, placeholder=False):
        from types import SimpleNamespace as N
        p = FillCapacity.pod(None, gpus, placeholder)
        p.spec.tolerations = [N(key=K.TAINT_SPARE)] if spare_toleration else None
        return p

    def test_unscheduled_gpu_pods_take_normal_nodes(self):
        """GPU-260: 입장했지만 노드를 아직 못 잡은 Pod도 자리를 쓴다 (blockAdmission 끈 뒤 이중 배정 방지)"""
        nodes = [self.node(f"g{i}") for i in range(4)] + [self.node("s", spare=True)]
        c = self.fill(nodes, [self.pod("g0"), self.pending(), self.pending()])
        self.assertEqual((c.node_free, c.spare_free, c.node_total), (1, 1, 4))

    def test_unscheduled_recovery_pods_use_spare_first(self):
        nodes = [self.node(f"g{i}") for i in range(4)] + [self.node("s", spare=True)]
        c = self.fill(nodes, [self.pending(spare_toleration=True), self.pending(spare_toleration=True)])
        self.assertEqual((c.node_free, c.spare_free), (3, 0))

    def test_unscheduled_ignores_cpu_and_placeholder_pods(self):
        nodes = [self.node(f"g{i}") for i in range(2)]
        c = self.fill(nodes, [self.pending(0), self.pending(placeholder=True)])
        self.assertEqual(c.node_free, 2)

    def test_unscheduled_never_below_zero(self):
        c = self.fill([self.node("g0")], [self.pending(), self.pending()])
        self.assertEqual(c.node_free, 0)

    # ---- GPU-372: 워커가 이미 예약한 Workload, 지워지는 중인 Pod
    @staticmethod
    def worker_wl(name, gpus, cq="train-cq", reserved=True, finished=False):
        """finished: True 또는 Finished reason 문자열"""
        conds = [{"type": "QuotaReserved", "status": "True" if reserved else "False"}]
        if finished:
            conds.append({"type": "Finished", "status": "True", "lastTransitionTime": "2026-12-08T08:00:29Z",
                          **({"reason": finished} if isinstance(finished, str) else {})})
        return {"metadata": {"namespace": "training", "name": name},
                "spec": {"podSets": [{"count": gpus, "template": {"spec": {"containers": [
                    {"resources": {"requests": {K.GPU: 1}}}]}}}]},
                "status": {"conditions": conds, **({"admission": {"clusterQueue": cq}} if reserved else {})}}

    def fill_worker(self, workloads, train_reserved=0, pods=(), nodes=None):
        """워커 Workload 목록과 ClusterQueue 예약량을 따로 준다. workloads가 예외면 그 조회만 실패"""
        from types import SimpleNamespace as N
        core = mock.Mock()
        core.list_pod_for_all_namespaces.return_value = N(items=list(pods))
        core.list_node.return_value = N(items=nodes if nodes is not None else [self.node(f"g{i}") for i in range(4)])
        cqs = {"items": [
            {"metadata": {"name": "train-cq", "uid": "u1"},
             "spec": {"resourceGroups": [{"flavors": [{"resources": [{"name": K.GPU, "nominalQuota": "4"}]}]}]},
             "status": {"flavorsReservation": [{"resources": [{"name": K.GPU, "total": str(train_reserved)}]}]}},
            {"metadata": {"name": "recovery-cq", "uid": "u2"},
             "spec": {"resourceGroups": [{"flavors": [{"resources": [{"name": K.GPU, "nominalQuota": "1",
                                                                       "lendingLimit": "0"}]}]}]}, "status": {}}]}
        self.asked = []

        def listing(_group, _version, plural, **_kw):
            self.asked.append(plural)
            if plural != "workloads":
                return cqs
            if isinstance(workloads, Exception):
                raise workloads
            return {"items": workloads}
        kq = mock.Mock()
        kq.list_cluster_custom_object.side_effect = listing
        c = Cluster(name="w", active=True)
        with mock.patch.object(D.client, "CoreV1Api", return_value=core), mock.patch.object(D.kube, "kueue", return_value=kq):
            D.fill_capacity(c, object())
        return c

    def test_reserved_workloads_are_read_before_queues(self):
        c = self.fill_worker([self.worker_wl("q1", 3), self.worker_wl("pending", 2, reserved=False),
                              self.worker_wl("done", 1, finished=True)], train_reserved=3)
        self.assertEqual(c.reserved, {("training", "q1"): ("train-cq", 3)})
        self.assertEqual(self.asked, ["workloads", "clusterqueues"])
        self.assertEqual(c.quota_free, 1)

    def test_worker_workloads_seen_and_finished(self):
        # 실패한 잡 자리 지키기용: 워커에 있는 Workload 전부와 끝난 것의 reason·시각 (GPU-354)
        c = self.fill_worker([self.worker_wl("q1", 3), self.worker_wl("pending", 2, reserved=False),
                              self.worker_wl("bad", 2, finished="Failed"), self.worker_wl("ok", 1, finished="Succeeded")])
        self.assertEqual(c.worker_seen, {("training", n) for n in ("q1", "pending", "bad", "ok")})
        self.assertEqual(c.worker_finished, {("training", "bad"): ("Failed", "2026-12-08T08:00:29Z"),
                                             ("training", "ok"): ("Succeeded", "2026-12-08T08:00:29Z")})
        self.assertEqual(c.reserved, {("training", "q1"): ("train-cq", 3)})
        with mock.patch.dict(D._reserved_warn, clear=True), self.assertLogs("dispatcher", level="WARNING"):
            self.assertIsNone(self.fill_worker(client.ApiException(status=403, reason="Forbidden")).worker_seen)

    def test_queue_status_behind_workload_uses_workload_sum(self):
        # Workload에는 예약이 찍혔는데 ClusterQueue status는 아직 0 -> 3장을 예약된 것으로 센다 (같은 자리 이중 배정 방지)
        c = self.fill_worker([self.worker_wl("q1", 3), self.worker_wl("r1", 1, cq="recovery-cq")], train_reserved=0)
        self.assertEqual((c.quota_free, c.recovery_free), (1, 0))
        # 반대로 ClusterQueue가 더 크면(목록을 읽은 뒤 예약됨) 그 값을 쓴다
        c = self.fill_worker([self.worker_wl("q1", 1)], train_reserved=3)
        self.assertEqual(c.quota_free, 1)

    def test_workload_list_denied_keeps_worker_usable(self):
        with mock.patch.dict(D._reserved_warn, clear=True), self.assertLogs("dispatcher", level="WARNING") as logs:
            c = self.fill_worker(client.ApiException(status=403, reason="Forbidden"), train_reserved=3)
            again = self.fill_worker(client.ApiException(status=403, reason="Forbidden"), train_reserved=3)
        self.assertIsNone(c.reserved)
        self.assertIsNone(again.reserved)
        self.assertEqual((c.quota_free, c.node_free), (1, 4))
        self.assertEqual(len([x for x in logs.output if "워커 Workload 조회 실패" in x]), 1)   # 같은 이유는 한 번만

    def test_workload_list_connection_error_fails_like_capacity_read(self):
        with self.assertRaises(OSError):
            self.fill_worker(OSError("timed out"))
        self.assertEqual(self.asked, ["workloads"])   # 끊긴 워커에서 timeout을 한 번만 기다린다

    @staticmethod
    def job_pod(node, jobset, *, deleting=False, gpus=1):
        from types import SimpleNamespace as N
        p = FillCapacity.pod(node, gpus)
        p.metadata = N(namespace="training", labels={"jobset.sigs.k8s.io/jobset-name": jobset},
                       deletion_timestamp="2026-12-07T06:44:02Z" if deleting else None)
        p.status = N(phase="Running" if node else "Pending")
        p.spec.tolerations = None
        return p

    def test_leaving_pods_and_jobset_gpus(self):
        nodes = [self.node(f"g{i}") for i in range(3)] + [self.node("gx", cordon=True), self.node("s", spare=True)]
        pods = [self.job_pod("g0", "old", deleting=True), self.job_pod("gx", "old", deleting=True),
                self.job_pod("s", "rec", deleting=True), self.job_pod("g1", "new"), self.job_pod(None, "new")]
        c = self.fill_worker([], pods=pods, nodes=nodes)
        # 지워지는 중이어도 지금은 노드를 쓰고 있다. 격리된 노드(gx)의 자리는 비어도 못 쓰므로 세지 않는다
        self.assertEqual((c.node_free, c.spare_free, c.node_leaving, c.spare_leaving), (0, 0, 1, 1))
        self.assertEqual(c.jobset_gpus, {("training", "old"): 2, ("training", "rec"): 1, ("training", "new"): 2})
        self.assertEqual((c.packing_free(False), c.packing_free(True)), (1, 2))


class PlacementRecord(unittest.TestCase):
    """실제 배치 기록 devoops/placement (GPU-268·287): 전원 Running이고 배치가 바뀔 때만 쓰고, 지우지 않는다"""

    JS = "job-j1-g0002"

    @staticmethod
    def pod(node, *, jobset="job-j1-g0002", ns="training", phase="Running", gpus=1, placeholder=False, deleting=False):
        from types import SimpleNamespace as N
        ct = N(resources=N(requests={K.GPU: str(gpus)}))
        return N(metadata=N(namespace=ns, labels={"jobset.sigs.k8s.io/jobset-name": jobset},
                            deletion_timestamp="x" if deleting else None),
                 status=N(phase=phase),
                 spec=N(node_name=node, containers=[ct],
                        priority_class_name=K.PLACEHOLDER_PRIORITY_CLASS if placeholder else None))

    def workload(self, gpus=2, cluster="eks-a", old=None, finished=False, name=None):
        w = wl("wl-1", gpus, "2026-11-24T00:00:00Z")
        w["metadata"]["ownerReferences"] = [{"kind": "JobSet", "name": name or self.JS}]
        w["status"]["clusterName"] = cluster
        if finished:
            w["status"]["conditions"].append({"type": "Finished", "status": "True"})
        if old is not None:
            w["metadata"]["annotations"][K.ANN_PLACEMENT] = old if isinstance(old, str) else D.json.dumps(old)
        return w

    def cluster(self, pods, name="eks-a", at=1000, active=True):
        c = Cluster(name=name, active=active)
        c.observed_at = at
        D.collect_running(pods, c.running)
        return c

    def record(self, wls, clusters, fail=False):
        written = []

        def fake(_m, w, rec):
            if fail:
                raise RuntimeError("patch 실패")
            written.append((w["metadata"]["name"], rec))
        with mock.patch.object(D, "set_placement", side_effect=fake):
            D.record_placements(None, wls, clusters)
        return written

    def test_all_running_is_recorded(self):
        out = self.record([self.workload()], [self.cluster([self.pod("n2"), self.pod("n1")])])
        self.assertEqual(out, [("wl-1", {"version": 1, "jobset": self.JS, "generation": 2, "cluster": "eks-a",
                                          "nodes": ["n1", "n2"], "observed_at": 1000})])

    def test_partial_pods_do_not_overwrite_last_snapshot(self):
        old = {"version": 1, "jobset": self.JS, "generation": 2, "cluster": "eks-a", "nodes": ["n1", "n2"],
               "observed_at": 900}
        pods = [self.pod("n1"), self.pod("n2", phase="Pending")]
        self.assertEqual(self.record([self.workload(old=old)], [self.cluster(pods)]), [])

    def test_not_scheduled_deleting_placeholder_and_cpu_pods_are_ignored(self):
        pods = [self.pod("n1"), self.pod(None), self.pod("n3", deleting=True),
                self.pod("n4", placeholder=True), self.pod("n5", gpus=0)]
        self.assertEqual(self.record([self.workload()], [self.cluster(pods)]), [])

    def test_same_content_is_never_rewritten(self):
        """GPU-287: 내용이 같으면 시간이 아무리 지나도 patch 0회 (관측 시각만 바꾸는 갱신 없음)"""
        old = {"version": 1, "jobset": self.JS, "generation": 2, "cluster": "eks-a", "nodes": ["n1", "n2"],
               "observed_at": 1000}
        pods = [self.pod("n2"), self.pod("n1")]
        for at in (1001, 1060, 1061, 100000):
            self.assertEqual(self.record([self.workload(old=old)], [self.cluster(pods, at=at)]), [])
        self.assertFalse(hasattr(D, "PLACEMENT_REFRESH_SECONDS"))

    def test_each_change_written_once(self):
        """노드가 바뀌면 1회, 그 뒤 같은 내용이면 다시 안 씀. 세대·클러스터가 달라도 1회"""
        old = {"version": 1, "jobset": self.JS, "generation": 2, "cluster": "eks-a", "nodes": ["n1", "n9"],
               "observed_at": 999}
        pods = [self.pod("n1"), self.pod("n2")]
        out = self.record([self.workload(old=old)], [self.cluster(pods)])
        self.assertEqual(len(out), 1)
        self.assertEqual(self.record([self.workload(old=out[0][1])], [self.cluster(pods, at=1500)]), [])
        for changed in ({"generation": 1}, {"cluster": "eks-b"}, {"jobset": "job-j1-g0001"}):
            stale = dict(out[0][1], **changed)
            self.assertEqual(len(self.record([self.workload(old=stale)], [self.cluster(pods, at=1500)])), 1)

    def test_changed_content_with_same_observation_time_skipped(self):
        old = {"version": 1, "jobset": self.JS, "generation": 2, "cluster": "eks-a", "nodes": ["n1", "n9"],
               "observed_at": 1000}
        self.assertEqual(self.record([self.workload(old=old)], [self.cluster([self.pod("n1"), self.pod("n2")])]), [])

    def test_changed_nodes_written_immediately(self):
        old = {"version": 1, "jobset": self.JS, "generation": 2, "cluster": "eks-a", "nodes": ["n1", "n9"],
               "observed_at": 999}
        out = self.record([self.workload(old=old)], [self.cluster([self.pod("n1"), self.pod("n2")])])
        self.assertEqual(out[0][1]["nodes"], ["n1", "n2"])

    def test_older_observation_never_replaces_newer(self):
        old = {"version": 1, "jobset": self.JS, "generation": 2, "cluster": "eks-a", "nodes": ["n1", "n9"],
               "observed_at": 2000}
        self.assertEqual(self.record([self.workload(old=old)], [self.cluster([self.pod("n1"), self.pod("n2")])]), [])

    def test_broken_old_annotation_is_replaced(self):
        out = self.record([self.workload(old="{not json")], [self.cluster([self.pod("n1"), self.pod("n2")])])
        self.assertEqual(len(out), 1)

    def test_inactive_or_unread_worker_is_skipped(self):
        pods = [self.pod("n1"), self.pod("n2")]
        self.assertEqual(self.record([self.workload()], [self.cluster(pods, active=False)]), [])
        self.assertEqual(self.record([self.workload()], [self.cluster(pods, at=None)]), [])

    def test_pods_of_other_cluster_namespace_or_jobset_do_not_count(self):
        pods = [self.pod("n1"), self.pod("n2", jobset="job-j1-g0001"), self.pod("n3", ns="other")]
        self.assertEqual(self.record([self.workload()], [self.cluster(pods)]), [])
        self.assertEqual(self.record([self.workload(cluster="eks-b")],
                                     [self.cluster([self.pod("n1"), self.pod("n2")])]), [])

    def test_duplicate_nodes_or_count_mismatch_skipped(self):
        self.assertEqual(self.record([self.workload()], [self.cluster([self.pod("n1"), self.pod("n1")])]), [])
        self.assertEqual(self.record([self.workload()],
                                     [self.cluster([self.pod("n1"), self.pod("n2"), self.pod("n3")])]), [])

    def test_finished_or_unnamed_generation_skipped(self):
        pods = [self.pod("n1"), self.pod("n2")]
        self.assertEqual(self.record([self.workload(finished=True)], [self.cluster(pods)]), [])
        self.assertEqual(self.record([self.workload(name="free-name")],
                                     [self.cluster([self.pod("n1", jobset="free-name"),
                                                    self.pod("n2", jobset="free-name")])]), [])

    def test_patch_failure_does_not_raise(self):
        self.assertEqual(self.record([self.workload()], [self.cluster([self.pod("n1"), self.pod("n2")])],
                                     fail=True), [])

    def test_record_failure_does_not_stop_nomination(self):
        nominated = {}
        with mock.patch.object(D, "cluster_state", return_value=[cl("w1", 4)]), \
             mock.patch.object(D, "relocation_holds", return_value={}), \
             mock.patch.object(D.kube, "list_workloads", return_value=[wl("a", 2, "2026-11-10T00:00:00Z")]), \
             mock.patch.object(D.kube, "owner_annotations", return_value={}), \
             mock.patch.object(D, "record_placements", side_effect=RuntimeError("boom")), \
             mock.patch.object(D, "patch_nomination",
                               side_effect=lambda _m, w, c, _t: nominated.__setitem__(w["metadata"]["name"], c)):
            D.reconcile(None, None)
        self.assertEqual(nominated, {"a": "w1"})

    def test_fill_capacity_collects_running_from_same_pod_list(self):
        from types import SimpleNamespace as N
        core = mock.Mock()
        core.list_pod_for_all_namespaces.return_value = N(items=[self.pod("g0"), self.pod("g1")])
        core.list_node.return_value = N(items=[])
        kq = mock.Mock()
        kq.list_cluster_custom_object.return_value = {"items": []}
        c = Cluster(name="eks-a")
        c.running[("old", "x")] = ["stale"]
        with mock.patch.object(D.client, "CoreV1Api", return_value=core), \
             mock.patch.object(D.kube, "kueue", return_value=kq), mock.patch.object(D.time, "time", return_value=1234.9):
            D.fill_capacity(c, object())
        self.assertEqual(c.running, {("training", self.JS): ["g0", "g1"]})
        self.assertEqual(c.observed_at, 1234)
        core.list_pod_for_all_namespaces.assert_called_once()


class RecoveryCapacity(unittest.TestCase):
    """복구 자리 조회 API (ADR-37 조건 4): 원래 클러스터 우선, 없으면 다른 워커"""

    REQ = {"job_id": "j1", "generation": 1, "cluster": "w1", "node": "g0", "gpu_count": 2}

    @staticmethod
    def mkc(name, active=True, fenced=False):
        return {"metadata": {"name": name, "labels": {K.LABEL_FENCED: "true"} if fenced else {}},
                "status": {"conditions": [{"type": "Active", "status": "True" if active else "False"}]}}

    def ask(self, free, mkcs=None, exclude="", apis=None, failing=()):
        """free: 클러스터 이름 → (node_free, spare_free)"""
        mkcs = mkcs or [self.mkc(n) for n in free]
        by_name = {m["metadata"]["name"]: m for m in mkcs}
        kq = mock.Mock()
        kq.get_cluster_custom_object.side_effect = lambda *a, **k: by_name[a[3]]
        kq.list_cluster_custom_object.return_value = {"items": mkcs}
        workers = mock.Mock()
        workers.get.return_value = apis if apis is not None else {n: n for n in free}

        def fill(c, api, **_):
            if api in failing:
                raise RuntimeError("down")
            c.node_free, c.spare_free = free[api]

        workload = {"metadata": {"namespace": "training", "ownerReferences": [{"kind": "JobSet", "name": "x"}]},
                    "status": {"clusterName": "w1"}}
        with mock.patch.object(D.kube, "workload_for_jobset", return_value=workload), \
                mock.patch.object(D.kube, "kueue", return_value=kq), \
                mock.patch.object(D.kube, "owner_annotations", return_value={K.ANN_EXCLUDE: exclude}), \
                mock.patch.object(D, "fill_node_capacity", side_effect=fill):
            return D.recovery_capacity(object(), workers, dict(self.REQ))

    def test_source_spare_first(self):
        r = self.ask({"w1": (1, 1), "w2": (4, 1)})
        self.assertEqual((r["available"], r["cluster"]), (True, "w1"))

    def test_source_without_spare_uses_normal_nodes(self):
        # GPU-415: 예비를 복구 잡이 쓰는 중이어도 일반 노드에 자리가 있으면 원래 클러스터 (12/10 eks-b)
        r = self.ask({"w1": (4, 0), "w2": (1, 1)})
        self.assertEqual((r["available"], r["cluster"]), (True, "w1"))
        self.assertEqual((r["spare_free"], r["normal_free_after_stop"]), (0, 4))   # 원래 클러스터 값

    def test_source_without_spare_too_small_falls_back(self):
        r = self.ask({"w1": (1, 0), "w2": (1, 1)})
        self.assertEqual((r["available"], r["cluster"]), (True, "w2"))

    def test_source_too_small_falls_back(self):
        r = self.ask({"w1": (0, 1), "w2": (2, 0)})
        self.assertEqual(r["cluster"], "w2")

    def test_other_worker_skipped_when_fenced_inactive_excluded_or_failing(self):
        free = {"w1": (0, 0), "w2": (4, 1), "w3": (4, 1), "w4": (4, 1), "w5": (4, 1)}
        mkcs = [self.mkc("w1"), self.mkc("w2", fenced=True), self.mkc("w3", active=False),
                self.mkc("w4"), self.mkc("w5")]
        r = self.ask(free, mkcs=mkcs, exclude="w4", failing=("w5",))
        self.assertEqual((r["available"], r["cluster"]), (False, None))

    def test_no_room_anywhere(self):
        r = self.ask({"w1": (1, 0), "w2": (1, 0)})
        self.assertFalse(r["available"])

    def test_source_unusable_is_error(self):
        with self.assertRaises(RuntimeError):
            self.ask({"w1": (4, 1)}, mkcs=[self.mkc("w1", fenced=True)])



class UnplacedWarning(unittest.TestCase):
    """갈 곳 없는 잡 경고 (GPU-237): 2026-11-20 워커 둘 다 펜싱인데 로그가 없어 68분 동안 원인을 못 봤다"""

    def setUp(self):
        D._unplaced.clear()
        self.addCleanup(D._unplaced.clear)

    def run_loop(self, clusters, wls):
        with mock.patch.object(D, "cluster_state", return_value=clusters), \
             mock.patch.object(D, "relocation_holds", return_value={}), \
             mock.patch.object(D.kube, "list_workloads", return_value=wls), \
             mock.patch.object(D.kube, "owner_annotations", return_value={}), \
             mock.patch.object(D, "patch_nomination"), mock.patch.object(D, "set_reserved"), \
             mock.patch.object(D, "touch_nomination"), \
             self.assertNoLogs(D.log, "ERROR"):
            with mock.patch.object(D.log, "warning") as warning:
                D.reconcile(None, None)
        return [c for c in warning.call_args_list if "찜할 워커도 없음 -> 대기" in c.args[0]]

    def fenced_all(self):
        return [cl("eks-a", 4, fenced=True), cl("eks-b", 4, fenced=True)]

    def test_all_fenced_warns_once_per_job_with_reason(self):
        calls = self.run_loop(self.fenced_all(), [wl("j1", 2, "T1"), wl("j2", 4, "T2")])
        self.assertEqual([c.args[1] for c in calls], ["j1", "j2"])
        self.assertEqual(calls[0].args[-1], "eks-a 펜싱, eks-b 펜싱")

    def test_same_reason_not_repeated_every_loop(self):
        self.run_loop(self.fenced_all(), [wl("j1", 2, "T1")])
        self.assertEqual(self.run_loop(self.fenced_all(), [wl("j1", 2, "T1")]), [])

    def test_repeats_after_interval_or_when_reason_changes(self):
        self.run_loop(self.fenced_all(), [wl("j1", 2, "T1")])
        D._unplaced["j1"] = (D._unplaced["j1"][0], 0)   # 간격이 지난 것처럼
        self.assertEqual(len(self.run_loop(self.fenced_all(), [wl("j1", 2, "T1")])), 1)
        changed = [cl("eks-a", 4, active=False), cl("eks-b", 4, fenced=True)]
        calls = self.run_loop(changed, [wl("j1", 2, "T1")])
        self.assertEqual(calls[0].args[-1], "eks-a 끊김, eks-b 펜싱")

    def test_no_warning_when_nominated_or_reserved(self):
        # 들어갈 곳이 있으면 지명, 자리만 없으면 찜 -> 둘 다 이 경고 대상이 아님
        self.assertEqual(self.run_loop([cl("eks-a", 4), cl("eks-b", 0)], [wl("j1", 2, "T1"), wl("big", 4, "T2")]), [])
        self.assertEqual(D._unplaced, {})

    def test_forgets_jobs_that_stop_waiting(self):
        self.run_loop(self.fenced_all(), [wl("j1", 2, "T1")])
        self.run_loop(self.fenced_all(), [])
        self.assertEqual(D._unplaced, {})

    def test_reason_lists_capacity_and_exclusion(self):
        cs = [cl("w1", 0, total=1), cl("w2", 4, fenced=True), cl("w3", 2)]
        self.assertEqual(D.unplaced_reason(cs, 4, False, {"w3"}, None), "w1 GPU 부족, w2 펜싱, w3 exclude·다른 잡의 찜")
        self.assertEqual(D.unplaced_reason(cs, 4, False, set(), "w9"), "target w9 없음")



class Tracing(unittest.TestCase):
    """GPU-324: 재제출 JobSet 주석 devoops/traceparent를 부모로 지명·찜 span"""
    run_loop = Reconcile.run_loop
    TRACE = "0af7651916cd43dd8448eb211c80319c"
    PARENT = "1111111111111111"

    def setUp(self):
        self.tracer = D.otlp.Exporter("dispatcher", {"enabled": False, "endpoint": D.otlp.DEFAULT_ENDPOINT,
                                                     "timeout": 2, "queue_size": 8}, send=lambda _p: None)
        self.tracer.config["enabled"] = True   # 스레드 없이 큐만 본다
        patcher = mock.patch.object(D, "_tracer", self.tracer)
        patcher.start()
        self.addCleanup(patcher.stop)

    def annotations(self, parent):
        def owner(_api, workload):
            if workload["metadata"]["name"].startswith("rec"):
                ann = {K.ANN_RECOVERY_ID: "fault-1"}
                if parent:
                    ann[K.ANN_TRACEPARENT] = parent
                return ann
            return {}
        return owner

    def spans(self):
        out = []
        while not self.tracer.queue.empty():
            out.append(self.tracer.queue.get_nowait()["resourceSpans"][0]["scopeSpans"][0]["spans"][0])
        return out

    def recovery(self, **kw):
        return wl("rec", 2, "T1", priority=K.RECOVERY_PRIORITY_VALUE, **kw)

    def good(self):
        return f"00-{self.TRACE}-{self.PARENT}-01"

    def test_nominate_span_from_quota_time(self):
        self.run_loop([cl("eks-a", 4)], [self.recovery(), wl("train", 1, "T2")], self.annotations(self.good()))
        self.assertEqual(self.nominated, {"rec": "eks-a", "train": "eks-a"})
        (span,) = self.spans()   # 문맥 없는 학습 잡은 span 없음
        self.assertEqual((span["name"], span["traceId"], span["parentSpanId"]),
                         ("dispatcher.nominate", self.TRACE, self.PARENT))
        self.assertEqual(span["startTimeUnixNano"], str(1794268800 * 10**9))   # 2026-11-10T00:00:00Z
        attrs = {a["key"]: list(a["value"].values())[0] for a in span["attributes"]}
        self.assertEqual(attrs, {"event_id": "fault-1", "job": "rec", "gpus": "2", "cluster": "eks-a",
                                 "dispatcher.renominate": "false"})

    def test_reserve_span(self):
        self.run_loop([cl("eks-a", 1), cl("eks-b", 0)], [self.recovery()], self.annotations(self.good()))
        self.assertEqual(self.reserved, {"rec": "eks-a"})
        (span,) = self.spans()
        self.assertEqual(span["name"], "dispatcher.reserve")

    def test_no_span_without_valid_sampled_context(self):
        for parent in (None, "garbage", f"00-{self.TRACE}-{self.PARENT}-00"):
            self.run_loop([cl("eks-a", 4)], [self.recovery()], self.annotations(parent))
            self.assertEqual(self.nominated, {"rec": "eks-a"})
            self.assertEqual(self.spans(), [], parent)

    def test_tracing_failure_does_not_block_nomination(self):
        with mock.patch.object(self.tracer, "emit", side_effect=RuntimeError("boom")):
            self.run_loop([cl("eks-a", 4)], [self.recovery()], self.annotations(self.good()))
        self.assertEqual(self.nominated, {"rec": "eks-a"})

    def test_without_tracer(self):
        with mock.patch.object(D, "_tracer", None):
            self.run_loop([cl("eks-a", 4)], [self.recovery()], self.annotations(self.good()))
        self.assertEqual((self.nominated, self.spans()), ({"rec": "eks-a"}, []))


if __name__ == "__main__":
    unittest.main()
