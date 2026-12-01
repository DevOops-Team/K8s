"""python -m unittest -v test_tracing.py  (쿠버네티스·네트워크 없이 돈다)
복구 컨트롤러가 RR 주석 devoops/traceparent로 넘긴 W3C 문맥을 relocator span의 부모로 잇는지 (GPU-325).
문맥이 없거나 틀리면 추적만 생략하고 복구 처리는 그대로여야 한다."""
import unittest
from unittest import mock

import relocator
import relocator_tracing as T

TRACE = "0af7651916cd43dd8448eb211c80319c"
PARENT_SPAN = "b7ad6b7169203331"
GOOD = f"00-{TRACE}-{PARENT_SPAN}-01"


def rr(parent=GOOD, **status):
    ann = {} if parent is None else {T.ANNOTATION: parent}
    return {"metadata": {"name": "rr1", "namespace": "training", "annotations": ann},
            "spec": {"requestId": "fault-1", "jobRef": "training/job-abc-g0002", "action": "moveToSpare",
                     "sourceCluster": "eks-a", "jobSet": {"metadata": {"name": "job-abc-g0002"}}},
            "status": dict(status)}


def tracer(enabled=True):
    sent = []
    t = T.Tracer({"enabled": False, "endpoint": T.DEFAULT_ENDPOINT, "timeout": 2, "queue_size": 4},
                 send=sent.append)
    t.config["enabled"] = enabled   # 스레드 없이 큐만 본다
    return t, t.queue


def spans(q):
    out = []
    while not q.empty():
        out.append(q.get_nowait()["resourceSpans"][0]["scopeSpans"][0]["spans"][0])
    return out


class Parse(unittest.TestCase):
    def test_valid(self):
        self.assertEqual(T.traceparent(GOOD), GOOD)

    def test_invalid(self):
        for v in (None, "", 1, "01-" + GOOD[3:], GOOD.upper(), f"00-{'0' * 32}-{PARENT_SPAN}-01",
                  f"00-{TRACE}-{'0' * 16}-01", GOOD + "-x", GOOD[:-1]):
            self.assertIsNone(T.traceparent(v), v)

    def test_settings(self):
        self.assertEqual(T.settings({})["endpoint"], T.DEFAULT_ENDPOINT)
        self.assertTrue(T.settings({})["enabled"])
        self.assertFalse(T.settings({"TRACING_ENABLED": "off"})["enabled"])
        for env in ({"TRACING_ENDPOINT": "http://h:4318/other"}, {"TRACING_ENDPOINT": "ftp://h/v1/traces"},
                    {"TRACING_ENDPOINT": "http://u:p@h/v1/traces"}, {"TRACING_TIMEOUT_SECONDS": "9"},
                    {"TRACING_QUEUE_SIZE": "x"}, {"TRACING_ENDPOINT": "http://h:99999/v1/traces"}):
            with self.assertRaises(ValueError, msg=env):
                T.settings(env)


class Span(unittest.TestCase):
    def test_child_of_controller_context_on_progress(self):
        t, q = tracer()
        r = rr(acceptedAt="t")
        st = dict(r["status"])
        with t.span(r, st):
            st.update(phase="Executing", isolatedAt="t2")
        (span,) = spans(q)
        self.assertEqual((span["traceId"], span["parentSpanId"]), (TRACE, PARENT_SPAN))
        self.assertNotEqual(span["spanId"], PARENT_SPAN)
        self.assertEqual(span["name"], "relocator.isolate")
        attrs = {a["key"]: list(a["value"].values())[0] for a in span["attributes"]}
        self.assertEqual(attrs, {"event_id": "fault-1", "job_id": "abc", "generation": "2", "cluster": "eks-a",
                                 "relocator.action": "moveToSpare", "relocator.phase": "Executing"})
        self.assertEqual(span["status"], {"code": 0})

    def test_no_span_for_unchanged_poll(self):
        t, q = tracer()
        r = rr(acceptedAt="t", isolatedAt="t", phase="WaitingForStop")
        st = dict(r["status"])
        with t.span(r, st):
            st["message"] = "대기"   # 단계·phase 그대로
        self.assertEqual(spans(q), [])

    def test_error_is_recorded_and_reraised(self):
        t, q = tracer()
        r = rr()
        with self.assertRaises(RuntimeError):
            with t.span(r, {}):
                raise RuntimeError("boom")
        (span,) = spans(q)
        self.assertEqual((span["name"], span["status"]), ("relocator.accept", {"code": 2}))
        self.assertNotIn("boom", str(span))

    def test_missing_invalid_unsampled_or_disabled_skip(self):
        for parent, enabled in ((None, True), ("garbage", True), (GOOD[:-2] + "00", True), (GOOD, False)):
            t, q = tracer(enabled)
            st = {}
            with t.span(rr(parent), st):
                st["acceptedAt"] = "t"
            self.assertEqual(spans(q), [], parent)

    def test_full_queue_drops(self):
        t, q = tracer()
        for _ in range(6):
            st = {}
            with t.span(rr(), st):
                st["acceptedAt"] = "t"
        self.assertEqual(q.qsize(), 4)

    def test_stage_names(self):
        self.assertEqual(T.stage(rr()), "accept")
        self.assertEqual(T.stage(rr(acceptedAt="t", isolatedAt="t")), "stop")
        self.assertEqual(T.stage(rr(acceptedAt="t", isolatedAt="t", stoppedAt="t", resubmittedAt="t")), "admit")
        r = rr(acceptedAt="t")
        r["metadata"]["annotations"]["devoops/recovery-cancel"] = "superseded"
        self.assertEqual(T.stage(r), "cancel")


class Reconcile(unittest.TestCase):
    def run_reconcile(self, step, parent=GOOD):
        t, q = tracer()
        co = mock.Mock()
        co.list_cluster_custom_object.return_value = {"items": [rr(parent)]}
        with mock.patch.object(relocator.kube, "kueue", return_value=co), \
                mock.patch.object(relocator, "step", side_effect=step):
            relocator.reconcile(object(), None, t)
        return spans(q), co

    def test_span_around_step(self):
        out, _ = self.run_reconcile(lambda x, _rrs: x.st.update(acceptedAt="t"))
        self.assertEqual([s["name"] for s in out], ["relocator.accept"])

    def test_bad_context_does_not_block_recovery(self):
        called = []
        out, _ = self.run_reconcile(lambda x, _rrs: called.append(x.name), parent="not-a-traceparent")
        self.assertEqual((out, called), ([], ["rr1"]))

    def test_step_errors_keep_existing_handling(self):
        def fail(x, _rrs):
            raise PermissionError("bad request")
        out, co = self.run_reconcile(fail)
        self.assertEqual(out[0]["status"], {"code": 2})
        body = co.patch_namespaced_custom_object_status.call_args.args[-1]
        self.assertEqual(body["status"]["phase"], "Failed")

    def test_without_tracer(self):
        co = mock.Mock()
        co.list_cluster_custom_object.return_value = {"items": [rr()]}
        with mock.patch.object(relocator.kube, "kueue", return_value=co), \
                mock.patch.object(relocator, "step") as step:
            relocator.reconcile(object(), None)
        step.assert_called_once()



class ResubmitContext(unittest.TestCase):
    """GPU-324: 재제출 span ID를 미리 만들어 새 JobSet에 넘기고, admit span은 재제출 시각부터"""

    def test_resubmit_span_is_parent_of_jobset_context(self):
        t, q = tracer()
        r = rr(acceptedAt="t", isolatedAt="t", stoppedAt="t")
        st = dict(r["status"])
        ctx = mock.Mock(traceparent=None)
        with t.span(r, st, ctx):
            st["resubmittedAt"] = "t2"
        (span,) = spans(q)
        self.assertEqual(span["name"], "relocator.resubmit")
        self.assertEqual(ctx.traceparent, f"00-{TRACE}-{span['spanId']}-01")

    def test_other_stages_leave_context_unset(self):
        t, _ = tracer()
        ctx = mock.Mock(traceparent=None)
        st = {}
        with t.span(rr(), st, ctx):
            st["acceptedAt"] = "t"
        self.assertIsNone(ctx.traceparent)

    def test_no_context_without_parent_or_when_disabled(self):
        for parent, enabled in ((None, True), (GOOD[:-2] + "00", True), (GOOD, False)):
            t, _ = tracer(enabled)
            r = rr(parent, acceptedAt="t", isolatedAt="t", stoppedAt="t")
            ctx = mock.Mock(traceparent=None)
            with t.span(r, dict(r["status"]), ctx):
                pass
            self.assertIsNone(ctx.traceparent, parent)

    def test_admit_span_starts_at_resubmit(self):
        t, q = tracer()
        r = rr(acceptedAt="t", isolatedAt="t", stoppedAt="t", resubmittedAt="2026-12-01T06:59:59Z")
        st = dict(r["status"])
        with t.span(r, st):
            st.update(phase="Done", admittedAt="t3")
        (span,) = spans(q)
        self.assertEqual(span["name"], "relocator.admit")
        self.assertEqual(span["startTimeUnixNano"], str(1796108399 * 10**9))
        self.assertGreater(int(span["endTimeUnixNano"]), int(span["startTimeUnixNano"]))

    def test_admit_span_with_bad_resubmit_time_starts_now(self):
        t, q = tracer()
        r = rr(acceptedAt="t", isolatedAt="t", stoppedAt="t", resubmittedAt="t")
        st = dict(r["status"])
        with t.span(r, st):
            st["phase"] = "Done"
        (span,) = spans(q)
        self.assertGreater(int(span["startTimeUnixNano"]), 1796108399 * 10**9)

    def test_build_new_puts_context_on_jobset(self):
        x = mock.Mock(traceparent="00-%s-%s-01" % (TRACE, "1" * 16))
        x.spec = {"action": "moveToSpare", "requestId": "fault-1", "sourceCluster": "eks-a"}
        x.st = {}
        x.ns = "training"
        x.job_id.return_value = "abc"
        x.to_gen.return_value = 3
        x.original.return_value = {"metadata": {"name": "job-abc-g0002", "namespace": "training"},
                                   "spec": {"replicatedJobs": []}}
        with mock.patch.object(relocator, "pin_spec", return_value=(None, None)):
            new = relocator.build_new(x)
        self.assertEqual(new["metadata"]["annotations"][T.ANNOTATION], x.traceparent)


if __name__ == "__main__":
    unittest.main()
