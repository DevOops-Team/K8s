"""relocator 추적 (GPU-325, GPU-324). 복구 컨트롤러가 RR 주석 devoops/traceparent에 남긴 W3C 문맥을 부모로 span을 보낸다.

- 주석이 없거나 형식이 틀리거나 sampled 비트가 꺼져 있으면 span을 보내지 않는다. 복구 처리는 그대로 한다.
- span 하나 = 한 RR의 한 단계 처리(한 루프). 상태가 바뀌었거나 오류가 났을 때만 보낸다 (변화 없는 폴링은 안 보냄).
  admit span은 재제출 시각(status.resubmittedAt)부터 잡아 입장을 기다린 시간이 보이게 한다 (GPU-324).
- resubmit 단계는 span ID를 미리 만들어 재제출 JobSet 주석 devoops/traceparent에 그 span을 부모로 하는 문맥을 남긴다.
  디스패처·모니터링이 이 값을 읽어 같은 trace에 이어 붙인다 (GPU-324).
- 전송·설정은 common/otlp.py. 추적 때문에 루프가 기다리거나 결과·예외가 바뀌지 않는다. 추적은 감사·완료 증거가 아니다.
- 속성은 허용 목록만: event_id(requestId)·job_id·generation(옛 세대)·cluster(sourceCluster)·relocator.action·
  relocator.phase. 원본 JobSet·종료 증거·오류 본문은 넣지 않는다.
"""
from contextlib import contextmanager
import time

import otlp
from otlp import ANNOTATION, DEFAULT_ENDPOINT, http_send, settings, traceparent  # noqa: F401  (기존 이름 유지)

SERVICE = "relocator"
# 이 칸들이 바뀌면 "단계가 움직였다"로 보고 span을 보낸다
_PROGRESS = ("phase", "acceptedAt", "isolatedAt", "stoppedAt", "resubmittedAt", "admittedAt", "cancelledAt")


def stage(rr):
    """이번 루프에서 할 단계 이름 (relocator.step 순서와 같음)"""
    st = rr.get("status") or {}
    if ((rr.get("metadata") or {}).get("annotations") or {}).get("devoops/recovery-cancel"):
        return "cancel"
    for key, name in (("acceptedAt", "accept"), ("isolatedAt", "isolate"), ("stoppedAt", "stop"),
                      ("resubmittedAt", "resubmit")):
        if not st.get(key):
            return name
    return "admit"


def _job(job_ref):
    """"training/job-<id>-g<세대 4자리>" -> (id, 세대). 형식이 다르면 (None, None)"""
    name = str(job_ref or "").partition("/")[2]
    head, sep, gen = name.rpartition("-g")
    if not sep or not head.startswith("job-") or not gen.isdigit():
        return None, None
    return head[4:] or None, int(gen)


def _values(rr, st):
    spec = rr.get("spec") or {}
    job_id, generation = _job(spec.get("jobRef"))
    return {"event_id": spec.get("requestId"), "job_id": job_id, "generation": generation,
            "cluster": st.get("sourceCluster") or spec.get("sourceCluster"),
            "relocator.action": spec.get("action"), "relocator.phase": st.get("phase")}


def attributes(rr, st):
    return otlp.attributes(_values(rr, st))


def body(name, parent, begin, end, attrs, error=False, span_id=None):
    return otlp.body(SERVICE, name, parent, begin, end, attrs, error, span_id)


class Tracer(otlp.Exporter):
    def __init__(self, config=None, send=None, log=None):
        super().__init__(SERVICE, config, send, log)

    @contextmanager
    def span(self, rr, status, ctx=None):
        """rr: 이번 루프에서 읽은 RR, status: 처리 중 바뀌는 status dict (Ctx.st),
        ctx: resubmit 단계에서 재제출 JobSet에 넘길 문맥을 ctx.traceparent에 둔다"""
        parent = self.parent(((rr.get("metadata") or {}).get("annotations") or {}).get(ANNOTATION))
        if not parent:   # 없음·잘못됨·sampled 꺼짐·추적 끔 -> 추적만 생략
            yield
            return
        name = stage(rr)
        span_id = otlp.new_span_id()
        if name == "resubmit" and ctx is not None:
            ctx.traceparent = otlp.child(parent, span_id)
        before = {k: status.get(k) for k in _PROGRESS}
        begin = time.time_ns()
        if name == "admit":
            begin = otlp.rfc3339_ns((rr.get("status") or {}).get("resubmittedAt")) or begin
        error = False
        try:
            yield
        except BaseException:
            error = True
            raise
        finally:
            if error or any(status.get(k) != v for k, v in before.items()):
                try:
                    values = _values(rr, status)
                except Exception:  # noqa: BLE001  계측이 처리 결과·예외를 바꾸지 않게
                    values = {}
                self.emit("relocator." + name, parent, begin, time.time_ns(), values, error, span_id)
