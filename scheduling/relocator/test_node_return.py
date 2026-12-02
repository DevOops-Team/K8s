"""GPU-341: 격리한 노드의 검사 Job 생성, 결과 적용(해제·교체 대상 표시·유지), 격리 건 대조."""
import unittest
from types import SimpleNamespace
from unittest import mock

from kubernetes import client

import keys as K
import node_return as N

TEMPLATE = """
apiVersion: batch/v1
kind: Job
metadata:
  name: gpu-check-NODE_NAME
  namespace: monitoring
  labels: {app.kubernetes.io/name: gpu-check}
spec:
  backoffLimit: 0
  template:
    spec:
      nodeSelector: {kubernetes.io/hostname: NODE_NAME}
      containers: [{name: gpu-check, image: trainer}]
"""


def taint(key):
    return client.V1Taint(key=key, value="true", effect="NoSchedule")


def node(name="n1", reason="straggler", uid="uid-1", by="training/rr-1", at="2026-12-02T01:00:00Z",
         taints=(K.TAINT_FAULTY,), **extra):
    ann = {K.ANN_FAULTY_REASON: reason, K.ANN_FAULTY_BY: by, K.ANN_FAULTY_AT: at, **extra}
    return SimpleNamespace(
        metadata=SimpleNamespace(name=name, uid=uid, resource_version="7",
                                 annotations={k: v for k, v in ann.items() if v}),
        spec=SimpleNamespace(taints=[taint(k) for k in taints], unschedulable=True,
                             provider_id="aws:///us-east-2a/i-0abc"))


def job_for(n, *conditions, attempt=1, **override):
    inc = N.incident(n)
    ann = {K.ANN_CHECK_NODE: n.metadata.name, K.ANN_CHECK_NODE_UID: inc[0],
           K.ANN_FAULTY_BY: inc[1], K.ANN_FAULTY_AT: inc[2], K.ANN_CHECK_ATTEMPT: str(attempt), **override}
    return SimpleNamespace(
        metadata=SimpleNamespace(name=N.job_name(inc, attempt), annotations=ann),
        status=SimpleNamespace(conditions=[SimpleNamespace(type=t, status="True", reason=r) for t, r in conditions]))


def pod(*codes):
    """끝난 컨테이너의 종료 코드들. None은 아직 안 끝난 컨테이너"""
    return SimpleNamespace(status=SimpleNamespace(container_statuses=[
        SimpleNamespace(state=SimpleNamespace(terminated=None if c is None else SimpleNamespace(exit_code=c)))
        for c in codes]))


class NodeReturn(unittest.TestCase):
    def run_once(self, nodes, job=None, template=TEMPLATE, pods=(), ec2=None):
        core, batch = mock.Mock(), mock.Mock()
        core.list_node.return_value.items = nodes
        core.list_namespaced_pod.return_value.items = list(pods)
        if template is None:
            core.read_namespaced_config_map.side_effect = client.ApiException(status=404)
        else:
            core.read_namespaced_config_map.return_value = SimpleNamespace(data={"job.yaml": template})
        if job is None:
            batch.read_namespaced_job.side_effect = client.ApiException(status=404)
        else:
            batch.read_namespaced_job.return_value = job
        with mock.patch.object(N.client, "CoreV1Api", return_value=core), \
                mock.patch.object(N.client, "BatchV1Api", return_value=batch):
            N.reconcile(mock.Mock(get=mock.Mock(return_value={"eks-a": object()})), ec2)
        return core, batch

    # ---- 검사 Job 생성

    def test_straggler_creates_check_job_from_template(self):
        n = node()
        core, batch = self.run_once([n])
        ns, body = batch.create_namespaced_job.call_args.args
        self.assertEqual(ns, "monitoring")
        self.assertEqual(body["metadata"]["name"], N.job_name(N.incident(n), 1))
        self.assertEqual(body["metadata"]["namespace"], "monitoring")
        self.assertEqual(body["spec"]["template"]["spec"]["nodeSelector"], {"kubernetes.io/hostname": "n1"})
        self.assertEqual(body["metadata"]["labels"], {"app.kubernetes.io/name": "gpu-check"})
        self.assertEqual(body["metadata"]["annotations"], {
            K.ANN_CHECK_NODE: "n1", K.ANN_CHECK_NODE_UID: "uid-1",
            K.ANN_FAULTY_BY: "training/rr-1", K.ANN_FAULTY_AT: "2026-12-02T01:00:00Z", K.ANN_CHECK_ATTEMPT: "1"})
        core.patch_node.assert_not_called()

    def test_job_name_differs_per_incident_and_attempt_and_fits(self):
        long = node(name="ip-172-28-92-168.ap-northeast-2.compute.internal")
        names = {N.job_name(N.incident(x), 1) for x in (
            node(), node(at="2026-12-02T02:00:00Z"), node(uid="uid-2"), node(by="training/rr-2"), long)}
        self.assertEqual(len(names), 4)   # 노드 이름은 격리 건에 들어가지 않는다 (UID가 구별)
        names |= {N.job_name(N.incident(node()), a) for a in (2, 3)}
        self.assertEqual(len(names), 6)
        self.assertTrue(all(len(x) <= 63 for x in names))

    def test_missing_template_skips_check_and_keeps_isolation(self):
        core, batch = self.run_once([node()], template=None)
        batch.create_namespaced_job.assert_not_called()
        core.patch_node.assert_not_called()

    def test_template_that_is_not_a_job_is_not_created(self):
        core, batch = self.run_once([node()], template="kind: Pod\nspec: {}\n")
        batch.create_namespaced_job.assert_not_called()
        core.patch_node.assert_not_called()

    def test_job_created_by_another_loop_is_fine(self):
        core, batch = mock.Mock(), mock.Mock()
        batch.read_namespaced_job.side_effect = client.ApiException(status=404)
        batch.create_namespaced_job.side_effect = client.ApiException(status=409)
        core.read_namespaced_config_map.return_value = SimpleNamespace(data={"job.yaml": TEMPLATE})
        n = node()
        N.check("eks-a", core, batch, None, n, N.incident(n))   # 예외 없이 지나간다
        core.patch_node.assert_not_called()

    # ---- 결과 적용

    def test_pass_releases_only_our_marks(self):
        n = node(taints=(K.TAINT_SPARE, K.TAINT_FAULTY))
        core, batch = self.run_once([n], job_for(n, ("Complete", None)))
        name, body = core.patch_node.call_args.args
        self.assertEqual(name, "n1")
        self.assertEqual(body["metadata"]["resourceVersion"], "7")
        ann = body["metadata"]["annotations"]
        self.assertTrue(ann.pop(K.ANN_FAULTY_RETURNED_AT))   # 복귀 이력은 남긴다
        self.assertEqual(ann, dict.fromkeys(
            (K.ANN_FAULTY_REASON, K.ANN_FAULTY_AT, K.ANN_FAULTY_BY, K.ANN_FAULTY_CHECK, K.ANN_FAULTY_CHECK_ATTEMPTS,
             K.ANN_FAULTY_REPLACE, K.ANN_FAULTY_REPLACED_AT)))
        self.assertIsNone(body["spec"]["unschedulable"])
        self.assertEqual([t["key"] for t in body["spec"]["taints"]], [K.TAINT_SPARE])   # 다른 taint는 남긴다
        batch.create_namespaced_job.assert_not_called()
        core.list_namespaced_pod.assert_not_called()   # 통과는 Job 상태만으로 안다

    def test_pass_with_no_other_taint_clears_taints(self):
        n = node()
        core, _ = self.run_once([n], job_for(n, ("Complete", None)))
        self.assertIsNone(core.patch_node.call_args.args[1]["spec"]["taints"])

    def test_slow_marks_replace_and_keeps_isolation(self):
        n = node()
        job = job_for(n, ("FailureTarget", "BackoffLimitExceeded"), ("Failed", "BackoffLimitExceeded"))
        core, _ = self.run_once([n], job, pods=[pod(10)])
        body = core.patch_node.call_args.args[1]
        self.assertEqual(body["metadata"]["annotations"], {K.ANN_FAULTY_CHECK: "slow", K.ANN_FAULTY_REPLACE: "slow"})
        self.assertNotIn("spec", body)
        self.assertEqual(core.list_namespaced_pod.call_args.args[0], "monitoring")
        self.assertEqual(core.list_namespaced_pod.call_args.kwargs["label_selector"],
                         f"batch.kubernetes.io/job-name={job.metadata.name}")

    def test_first_error_deadline_and_unreadable_exit_code_count_an_attempt(self):
        cases = [("BackoffLimitExceeded", [pod(1)]),      # GPU가 안 보임 등
                 ("BackoffLimitExceeded", [pod(137)]),
                 ("DeadlineExceeded", [pod(None)]),       # 시간 초과로 끝나지 못한 Pod
                 ("DeadlineExceeded", []),                # Pending인 채 시간 초과
                 ("BackoffLimitExceeded", [])]            # Pod가 이미 지워져 종료 코드를 못 읽음
        for reason, pods in cases:
            n = node()
            core, _ = self.run_once([n], job_for(n, ("Failed", reason)), pods=pods)
            body = core.patch_node.call_args.args[1]
            self.assertEqual(body["metadata"]["annotations"], {K.ANN_FAULTY_CHECK_ATTEMPTS: "1"})
            self.assertNotIn("spec", body)

    def test_failed_job_whose_pods_cannot_be_read_is_retried_next_loop(self):
        n = node()
        core, batch = mock.Mock(), mock.Mock()
        core.list_node.return_value.items = [n]
        core.list_namespaced_pod.side_effect = client.ApiException(status=403)
        batch.read_namespaced_job.return_value = job_for(n, ("Failed", "BackoffLimitExceeded"))
        with mock.patch.object(N.client, "CoreV1Api", return_value=core), mock.patch.object(
                N.client, "BatchV1Api", return_value=batch):
            N.reconcile(mock.Mock(get=mock.Mock(return_value={"eks-a": object()})))
        core.patch_node.assert_not_called()   # 권한이 없어 못 읽은 것을 오류 결과로 적지 않는다

    def test_running_job_waits(self):
        n = node()
        core, batch = self.run_once([n], job_for(n))
        core.patch_node.assert_not_called()
        batch.create_namespaced_job.assert_not_called()

    def test_recorded_result_is_not_checked_again(self):
        for recorded in ({K.ANN_FAULTY_CHECK: "slow", K.ANN_FAULTY_REPLACE: "slow"},
                         {K.ANN_FAULTY_CHECK: "error", K.ANN_FAULTY_REPLACE: "error", K.ANN_FAULTY_CHECK_ATTEMPTS: "3"}):
            core, batch = self.run_once([node(**recorded)])
            batch.read_namespaced_job.assert_not_called()
            batch.create_namespaced_job.assert_not_called()
            core.patch_node.assert_not_called()

    # ---- 격리 건 대조

    def test_result_of_another_incident_is_not_applied(self):
        n = node()
        for override in ({K.ANN_CHECK_NODE_UID: "old-uid"}, {K.ANN_FAULTY_AT: "2026-12-01T00:00:00Z"},
                         {K.ANN_FAULTY_BY: "training/rr-0"}, {K.ANN_CHECK_NODE: "n2"}, {K.ANN_CHECK_ATTEMPT: "2"}):
            core, _ = self.run_once([n], job_for(n, ("Complete", None), **override))
            core.patch_node.assert_not_called()

    def test_node_changed_since_read_is_left_for_next_loop(self):
        n = node()
        core, batch = mock.Mock(), mock.Mock()
        batch.read_namespaced_job.return_value = job_for(n, ("Complete", None))
        for status in (409, 404):
            core.patch_node.side_effect = client.ApiException(status=status)
            N.check("eks-a", core, batch, None, n, N.incident(n))   # 예외 없이 지나간다

    # ---- 원인별

    def test_hardware_marks_replace_without_check(self):
        core, batch = self.run_once([node(reason="hardware")])
        self.assertEqual(core.patch_node.call_args.args[1]["metadata"]["annotations"], {K.ANN_FAULTY_REPLACE: "hardware"})
        batch.read_namespaced_job.assert_not_called()
        core, _ = self.run_once([node(reason="hardware", **{K.ANN_FAULTY_REPLACE: "hardware"})])
        core.patch_node.assert_not_called()   # 이미 표시했으면 다시 쓰지 않는다

    def test_other_reasons_are_left_alone(self):
        for reason in ("spot", "software", "az", "unknown", None):
            core, batch = self.run_once([node(reason=reason)])
            core.patch_node.assert_not_called()
            batch.read_namespaced_job.assert_not_called()

    def test_nodes_not_isolated_by_relocator_are_left_alone(self):
        nodes = [node(by=None),                 # 사람이 cordon·taint만 건 노드
                 node(at=None),                 # 기록이 덜 된 노드
                 node(taints=())]               # 사람이 taint를 이미 푼 노드
        core, batch = self.run_once(nodes)
        core.patch_node.assert_not_called()
        batch.read_namespaced_job.assert_not_called()

    # ---- 한 곳이 막혀도 나머지는 본다

    def test_one_failing_node_does_not_block_the_next(self):
        a, b = node(name="a", uid="ua", reason="hardware"), node(name="b", uid="ub", reason="hardware")
        core, batch = mock.Mock(), mock.Mock()
        core.list_node.return_value.items = [a, b]
        core.patch_node.side_effect = [client.ApiException(status=500), None]
        with mock.patch.object(N.client, "CoreV1Api", return_value=core), \
                mock.patch.object(N.client, "BatchV1Api", return_value=batch):
            N.reconcile(mock.Mock(get=mock.Mock(return_value={"eks-a": object()})))
        self.assertEqual([c.args[0] for c in core.patch_node.call_args_list], ["a", "b"])

    def test_unreachable_worker_does_not_block_the_next(self):
        down, up = mock.Mock(), mock.Mock()
        down.list_node.side_effect = OSError("timeout")
        up.list_node.return_value.items = [node(reason="hardware")]
        with mock.patch.object(N.client, "CoreV1Api", side_effect=[down, up]), \
                mock.patch.object(N.client, "BatchV1Api", return_value=mock.Mock()):
            N.reconcile(mock.Mock(get=mock.Mock(return_value={"eks-a": object(), "eks-b": object()})))
        up.patch_node.assert_called_once()

    def test_on_by_default_and_off_means_no_aws(self):
        self.assertTrue(N.ENABLED)
        self.assertTrue(N.REPLACE_ENABLED)
        with mock.patch.object(N, "REPLACE_ENABLED", False), mock.patch.dict("sys.modules", {"boto3": None}):
            self.assertIsNone(N.ec2_from_env())   # 꺼져 있으면 boto3를 불러오지도 않는다

    def test_broken_aws_setup_only_disables_replacement(self):
        with mock.patch.dict("sys.modules", {"boto3": None}):   # import 실패
            self.assertIsNone(N.ec2_from_env())
        boto3 = mock.Mock()
        with mock.patch.dict("sys.modules", {"boto3": boto3}):
            self.assertIs(N.ec2_from_env(), boto3.client.return_value)
            boto3.client.assert_called_once_with("ec2", region_name="us-east-2")

    def test_missing_permission_is_logged_briefly_and_retried(self):
        n = node()
        core, batch = mock.Mock(), mock.Mock()
        core.list_node.return_value.items = [n]
        batch.read_namespaced_job.side_effect = client.ApiException(status=403, reason="Forbidden")
        with mock.patch.object(N.client, "CoreV1Api", return_value=core), mock.patch.object(
                N.client, "BatchV1Api", return_value=batch), self.assertLogs("relocator", "WARNING") as logs:
            N.reconcile(mock.Mock(get=mock.Mock(return_value={"eks-a": object()})))
        self.assertIn("403 Forbidden", logs.output[0])
        self.assertNotIn("Traceback", logs.output[0])
        core.patch_node.assert_not_called()

    # ---- 교체 (인스턴스 종료)

    def test_hardware_terminates_instance_and_records_time(self):
        ec2 = mock.Mock()
        core, batch = self.run_once([node(reason="hardware")], ec2=ec2)
        ec2.terminate_instances.assert_called_once_with(InstanceIds=["i-0abc"])
        ann = core.patch_node.call_args.args[1]["metadata"]["annotations"]
        self.assertEqual(ann[K.ANN_FAULTY_REPLACE], "hardware")
        self.assertTrue(ann[K.ANN_FAULTY_REPLACED_AT])
        batch.read_namespaced_job.assert_not_called()

    def test_slow_terminates_instance_with_the_result(self):
        n, ec2 = node(), mock.Mock()
        core, _ = self.run_once([n], job_for(n, ("Failed", "BackoffLimitExceeded")), pods=[pod(10)], ec2=ec2)
        ec2.terminate_instances.assert_called_once_with(InstanceIds=["i-0abc"])
        ann = core.patch_node.call_args.args[1]["metadata"]["annotations"]
        self.assertEqual((ann[K.ANN_FAULTY_CHECK], ann[K.ANN_FAULTY_REPLACE]), ("slow", "slow"))
        self.assertTrue(ann[K.ANN_FAULTY_REPLACED_AT])

    def test_pass_error_and_other_reasons_never_terminate(self):
        ec2 = mock.Mock()
        n = node()
        self.run_once([n], job_for(n, ("Complete", None)), ec2=ec2)
        self.run_once([n], job_for(n, ("Failed", "DeadlineExceeded")), ec2=ec2)
        self.run_once([n], job_for(n), ec2=ec2)                                    # 검사 중
        self.run_once([node(**{K.ANN_FAULTY_CHECK_ATTEMPTS: "2"})], ec2=ec2)    # 3번째 검사를 만든다
        self.run_once([node(reason=r) for r in ("spot", "software", "az", "unknown")], ec2=ec2)
        self.run_once([node(reason="hardware", by=None), node(reason="hardware", taints=())], ec2=ec2)   # 우리 격리가 아님
        ec2.terminate_instances.assert_not_called()

    def test_already_replaced_node_is_not_terminated_again(self):
        ec2 = mock.Mock()
        done = {K.ANN_FAULTY_REPLACE: "hardware", K.ANN_FAULTY_REPLACED_AT: "2026-12-02T01:01:00Z"}
        core, _ = self.run_once([node(reason="hardware", **done)], ec2=ec2)
        ec2.terminate_instances.assert_not_called()
        core.patch_node.assert_not_called()

    def test_replace_turned_on_later_covers_nodes_already_marked(self):
        ec2 = mock.Mock()
        marked_hw = node(name="a", uid="ua", reason="hardware", **{K.ANN_FAULTY_REPLACE: "hardware"})
        marked_slow = node(name="b", uid="ub", **{K.ANN_FAULTY_CHECK: "slow", K.ANN_FAULTY_REPLACE: "slow"})
        core, batch = self.run_once([marked_hw, marked_slow], ec2=ec2)
        self.assertEqual(ec2.terminate_instances.call_count, 2)
        for call in core.patch_node.call_args_list:   # 이미 있는 표시는 다시 쓰지 않고 종료 시각만 더한다
            self.assertEqual(list(call.args[1]["metadata"]["annotations"]), [K.ANN_FAULTY_REPLACED_AT])
        batch.read_namespaced_job.assert_not_called()

    def test_failed_terminate_leaves_no_mark_and_retries(self):
        ec2 = mock.Mock()
        ec2.terminate_instances.side_effect = RuntimeError("AccessDenied")
        core, _ = self.run_once([node(reason="hardware")], ec2=ec2)
        core.patch_node.assert_not_called()   # 종료하지 못했는데 교체했다고 적지 않는다

    def test_node_without_aws_instance_id_is_only_marked(self):
        ec2 = mock.Mock()
        for pid in (None, "", "kind://docker/kind/worker", "aws:///us-east-2a/not-an-id"):
            n = node(reason="hardware")
            n.spec.provider_id = pid
            core, _ = self.run_once([n], ec2=ec2)
            self.assertEqual(core.patch_node.call_args.args[1]["metadata"]["annotations"],
                             {K.ANN_FAULTY_REPLACE: "hardware"})
        ec2.terminate_instances.assert_not_called()

    # ---- 오류 재시도

    def test_error_retries_with_a_new_job(self):
        n = node(**{K.ANN_FAULTY_CHECK_ATTEMPTS: "1"})
        core, batch = self.run_once([n])
        body = batch.create_namespaced_job.call_args.args[1]
        self.assertEqual(body["metadata"]["name"], N.job_name(N.incident(n), 2))
        self.assertEqual(body["metadata"]["annotations"][K.ANN_CHECK_ATTEMPT], "2")
        core.patch_node.assert_not_called()

    def test_second_error_counts_and_keeps_isolation(self):
        n, ec2 = node(**{K.ANN_FAULTY_CHECK_ATTEMPTS: "1"}), mock.Mock()
        core, _ = self.run_once([n], job_for(n, ("Failed", "DeadlineExceeded"), attempt=2), ec2=ec2)
        self.assertEqual(core.patch_node.call_args.args[1]["metadata"]["annotations"],
                         {K.ANN_FAULTY_CHECK_ATTEMPTS: "2"})
        ec2.terminate_instances.assert_not_called()

    def test_last_error_replaces(self):
        n, ec2 = node(**{K.ANN_FAULTY_CHECK_ATTEMPTS: "2"}), mock.Mock()
        core, _ = self.run_once([n], job_for(n, ("Failed", "BackoffLimitExceeded"), attempt=3), pods=[pod(1)], ec2=ec2)
        ec2.terminate_instances.assert_called_once_with(InstanceIds=["i-0abc"])
        ann = core.patch_node.call_args.args[1]["metadata"]["annotations"]
        self.assertEqual((ann[K.ANN_FAULTY_CHECK], ann[K.ANN_FAULTY_REPLACE], ann[K.ANN_FAULTY_CHECK_ATTEMPTS]),
                         ("error", "error", "3"))
        self.assertTrue(ann[K.ANN_FAULTY_REPLACED_AT])

    def test_slow_on_a_retry_replaces_as_slow(self):
        n, ec2 = node(**{K.ANN_FAULTY_CHECK_ATTEMPTS: "1"}), mock.Mock()
        core, _ = self.run_once([n], job_for(n, ("Failed", "BackoffLimitExceeded"), attempt=2), pods=[pod(10)], ec2=ec2)
        ec2.terminate_instances.assert_called_once()
        self.assertEqual(core.patch_node.call_args.args[1]["metadata"]["annotations"][K.ANN_FAULTY_REPLACE], "slow")

    def test_pass_on_a_retry_releases_and_clears_attempts(self):
        n = node(**{K.ANN_FAULTY_CHECK_ATTEMPTS: "2"})
        core, _ = self.run_once([n], job_for(n, ("Complete", None), attempt=3))
        ann = core.patch_node.call_args.args[1]["metadata"]["annotations"]
        self.assertIsNone(ann[K.ANN_FAULTY_CHECK_ATTEMPTS])
        self.assertTrue(ann[K.ANN_FAULTY_RETURNED_AT])

    def test_broken_attempt_count_starts_over(self):
        for bad in ("x", "-4"):
            n = node(**{K.ANN_FAULTY_CHECK_ATTEMPTS: bad})
            _, batch = self.run_once([n])
            self.assertEqual(batch.create_namespaced_job.call_args.args[1]["metadata"]["annotations"][K.ANN_CHECK_ATTEMPT], "1")

    def test_max_attempts_one_replaces_on_first_error(self):
        n, ec2 = node(), mock.Mock()
        with mock.patch.object(N, "MAX_ATTEMPTS", 1):
            core, _ = self.run_once([n], job_for(n, ("Failed", "DeadlineExceeded")), ec2=ec2)
        ec2.terminate_instances.assert_called_once()

    # ---- 재발

    def test_returned_node_isolated_again_as_straggler_is_replaced_without_check(self):
        ec2 = mock.Mock()
        core, batch = self.run_once([node(**{K.ANN_FAULTY_RETURNED_AT: "2026-12-01T00:00:00Z"})], ec2=ec2)
        ec2.terminate_instances.assert_called_once_with(InstanceIds=["i-0abc"])
        self.assertEqual(core.patch_node.call_args.args[1]["metadata"]["annotations"][K.ANN_FAULTY_REPLACE], "recurrence")
        batch.read_namespaced_job.assert_not_called()
        batch.create_namespaced_job.assert_not_called()

    def test_returned_node_that_is_not_isolated_now_is_left_alone(self):
        ec2 = mock.Mock()
        back = node(by=None, at=None, reason=None, taints=(), **{K.ANN_FAULTY_RETURNED_AT: "2026-12-01T00:00:00Z"})
        core, _ = self.run_once([back], ec2=ec2)
        core.patch_node.assert_not_called()
        ec2.terminate_instances.assert_not_called()

    def test_returned_node_isolated_for_other_reasons_follows_that_reason(self):
        ec2 = mock.Mock()
        core, _ = self.run_once([node(reason="hardware", **{K.ANN_FAULTY_RETURNED_AT: "x"})], ec2=ec2)
        self.assertEqual(core.patch_node.call_args.args[1]["metadata"]["annotations"][K.ANN_FAULTY_REPLACE], "hardware")
        core, _ = self.run_once([node(reason="spot", **{K.ANN_FAULTY_RETURNED_AT: "x"})], ec2=ec2)
        core.patch_node.assert_not_called()

    def test_instance_id_from_provider_id(self):
        self.assertEqual(N.instance_id("aws:///us-east-2a/i-0abc"), "i-0abc")
        self.assertEqual(N.instance_id("aws:///us-east-2a/i-0abc/"), "i-0abc")
        self.assertIsNone(N.instance_id("gce://p/z/i-0abc"))


if __name__ == "__main__":
    unittest.main()
