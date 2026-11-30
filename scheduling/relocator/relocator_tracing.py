"""relocator 추적 (GPU-325). 복구 컨트롤러가 RR 주석 devoops/traceparent에 남긴 W3C 문맥을 부모로 span을 보낸다.

- 주석이 없거나 형식이 틀리거나 sampled 비트가 꺼져 있으면 span을 보내지 않는다. 복구 처리는 그대로 한다.
- span 하나 = 한 RR의 한 단계 처리(한 루프). 상태가 바뀌었거나 오류가 났을 때만 보낸다 (변화 없는 폴링은 안 보냄).
- 전송은 별도 스레드·크기 제한 큐로 한다. 큐가 차거나 전송이 실패하면 버린다. 추적 때문에 루프가 기다리거나
  결과·예외가 바뀌지 않는다. 추적은 감사·완료 증거가 아니다.
- 속성은 허용 목록만: event_id(requestId)·job_id·generation(옛 세대)·cluster(sourceCluster)·relocator.action·
  relocator.phase. 원본 JobSet·종료 증거·오류 본문은 넣지 않는다.
- env: TRACING_ENABLED(기본 on), TRACING_ENDPOINT(기본 복구 컨트롤러와 같은 OTLP/HTTP), TRACING_TIMEOUT_SECONDS(2),
  TRACING_QUEUE_SIZE(128).
형식: https://www.w3.org/TR/trace-context/ , https://opentelemetry.io/docs/specs/otlp/
"""
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPSConnection
import json
import os
import queue
import re
import secrets
import threading
import time
from urllib.parse import urlsplit

ANNOTATION = "devoops/traceparent"
DEFAULT_ENDPOINT = "http://172.30.0.35:4318/v1/traces"
SERVICE = "relocator"
_PARENT = re.compile(r"00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})\Z")
# 이 칸들이 바뀌면 "단계가 움직였다"로 보고 span을 보낸다
_PROGRESS = ("phase", "acceptedAt", "isolatedAt", "stoppedAt", "resubmittedAt", "admittedAt", "cancelledAt")


def traceparent(value):
    """유효한 W3C traceparent(v00, trace-id·span-id 0 아님)면 그대로, 아니면 None"""
    match = _PARENT.fullmatch(value) if isinstance(value, str) else None
    if not match or int(match[1], 16) == 0 or int(match[2], 16) == 0:
        return None
    return value


def settings(env=None):
    env = os.environ if env is None else env
    enabled = env.get("TRACING_ENABLED", "on").strip().lower() == "on"
    endpoint = env.get("TRACING_ENDPOINT", DEFAULT_ENDPOINT)
    url = urlsplit(endpoint)
    try:
        url.port
        timeout = int(env.get("TRACING_TIMEOUT_SECONDS", "2"))
        size = int(env.get("TRACING_QUEUE_SIZE", "128"))
    except ValueError as e:
        raise ValueError("TRACING_* 값이 숫자가 아니거나 포트가 잘못됨") from e
    if (url.scheme not in ("http", "https") or not url.hostname or url.username or url.password
            or url.path != "/v1/traces" or url.query or url.fragment
            or not 1 <= timeout <= 5 or not 1 <= size <= 1024):
        raise ValueError("TRACING_ENDPOINT는 HTTP(S) .../v1/traces, 시간 제한 1~5초, 큐 1~1024")
    return {"enabled": enabled, "endpoint": endpoint, "timeout": timeout, "queue_size": size}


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


def attributes(rr, st):
    spec = rr.get("spec") or {}
    job_id, generation = _job(spec.get("jobRef"))
    values = {"event_id": spec.get("requestId"), "job_id": job_id, "generation": generation,
              "cluster": st.get("sourceCluster") or spec.get("sourceCluster"),
              "relocator.action": spec.get("action"), "relocator.phase": st.get("phase")}
    out = []
    for key, value in values.items():
        if type(value) is int:
            field = {"intValue": str(value)}
        elif isinstance(value, str) and value:
            field = {"stringValue": value[:256]}
        else:
            continue
        out.append({"key": key, "value": field})
    return out


def body(name, parent, begin, end, attrs, error=False):
    _, trace_id, parent_id, flags = parent.split("-")
    span = {"traceId": trace_id, "parentSpanId": parent_id, "spanId": secrets.token_hex(8), "name": name,
            "kind": 1, "startTimeUnixNano": str(begin), "endTimeUnixNano": str(max(begin, end)),
            "attributes": attrs, "flags": int(flags, 16), "status": {"code": 2 if error else 0}}
    return {"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": SERVICE}}]},
        "scopeSpans": [{"scope": {"name": SERVICE}, "spans": [span]}]}]}


def http_send(endpoint, timeout):
    url = urlsplit(endpoint)
    connection = HTTPSConnection if url.scheme == "https" else HTTPConnection

    def send(payload):
        conn = connection(url.hostname, url.port, timeout=timeout)
        try:
            conn.request("POST", url.path, body=json.dumps(payload).encode(),
                         headers={"Content-Type": "application/json"})
            response = conn.getresponse()
            data = response.read(65537)
            if response.status != 200 or len(data) > 65536:
                raise OSError("OTLP export rejected")
        finally:
            conn.close()
    return send


class Tracer:
    def __init__(self, config=None, send=None, log=None):
        self.config = config or settings()
        self.queue = queue.Queue(self.config["queue_size"])
        self.send = send or http_send(self.config["endpoint"], self.config["timeout"])
        self.log = log
        self.thread = None
        if self.config["enabled"]:
            self.thread = threading.Thread(target=self._run, name="relocator-trace-export", daemon=True)
            self.thread.start()

    def _run(self):
        while True:
            payload = self.queue.get()
            try:
                self.send(payload)
            except Exception:  # noqa: BLE001  오류 문구에 주소가 섞일 수 있어 고정 문구만 남긴다
                if self.log:
                    self.log.warning("trace export failed")
            finally:
                self.queue.task_done()

    def submit(self, payload):
        try:
            self.queue.put_nowait(payload)
        except queue.Full:
            pass   # 추적은 버려도 된다. 루프를 기다리게 하지 않는다

    @contextmanager
    def span(self, rr, status):
        """rr: 이번 루프에서 읽은 RR, status: 처리 중 바뀌는 status dict (Ctx.st)"""
        parent = None
        if self.config["enabled"]:
            try:
                parent = traceparent(((rr.get("metadata") or {}).get("annotations") or {}).get(ANNOTATION))
            except Exception:  # noqa: BLE001
                parent = None
        if not parent or not int(parent[-2:], 16) & 1:   # 없음·잘못됨·sampled 꺼짐 -> 추적만 생략
            yield
            return
        name = "relocator." + stage(rr)
        before = {k: status.get(k) for k in _PROGRESS}
        begin = time.time_ns()
        error = False
        try:
            yield
        except BaseException:
            error = True
            raise
        finally:
            try:
                if error or any(status.get(k) != v for k, v in before.items()):
                    self.submit(body(name, parent, begin, time.time_ns(), attributes(rr, status), error))
            except Exception:  # noqa: BLE001  계측이 처리 결과·예외를 바꾸지 않게
                pass
