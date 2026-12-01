"""OTLP/HTTP JSON span 내보내기 공통 부분 (relocator·디스패처, GPU-324).

- 부모 문맥은 W3C traceparent 하나. 없거나 틀리거나 sampled 비트가 꺼져 있으면 span을 보내지 않는다.
- 전송은 별도 스레드·크기 제한 큐로 한다. 큐가 차거나 전송이 실패하면 버린다. 추적 때문에 루프가 기다리거나
  결과·예외가 바뀌지 않는다. 추적은 감사·완료 증거가 아니다.
- env: TRACING_ENABLED(기본 on), TRACING_ENDPOINT(기본 복구 컨트롤러와 같은 OTLP/HTTP), TRACING_TIMEOUT_SECONDS(2),
  TRACING_QUEUE_SIZE(128).
형식: https://www.w3.org/TR/trace-context/ , https://opentelemetry.io/docs/specs/otlp/
"""
from datetime import datetime, timezone
from http.client import HTTPConnection, HTTPSConnection
import json
import os
import queue
import re
import secrets
import threading
from urllib.parse import urlsplit

ANNOTATION = "devoops/traceparent"
DEFAULT_ENDPOINT = "http://172.30.0.35:4318/v1/traces"
_PARENT = re.compile(r"00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})\Z")


def traceparent(value):
    """유효한 W3C traceparent(v00, trace-id·span-id 0 아님)면 그대로, 아니면 None"""
    match = _PARENT.fullmatch(value) if isinstance(value, str) else None
    if not match or int(match[1], 16) == 0 or int(match[2], 16) == 0:
        return None
    return value


def sampled_parent(value):
    """span을 이어 붙일 부모: 유효하고 sampled면 그대로, 아니면 None"""
    parent = traceparent(value)
    return parent if parent and int(parent[-2:], 16) & 1 else None


def new_span_id():
    return secrets.token_hex(8)


def child(parent, span_id):
    """parent와 같은 trace에서 span_id를 부모로 삼는 traceparent (다음 처리자에게 넘길 값)"""
    _, trace_id, _, flags = parent.split("-")
    return f"00-{trace_id}-{span_id}-{flags}"


def rfc3339_ns(ts):
    """쿠버네티스 시각(RFC3339, 초 단위, Z) -> epoch 나노초. 형식이 다르면 None"""
    try:
        return int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()) * 10**9
    except (TypeError, ValueError):
        return None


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


def attributes(values: dict):
    """{키: 값} -> OTLP 속성. 정수는 intValue, 빈 값·None은 뺀다"""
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


def body(service, name, parent, begin, end, attrs, error=False, span_id=None):
    _, trace_id, parent_id, flags = parent.split("-")
    span = {"traceId": trace_id, "parentSpanId": parent_id, "spanId": span_id or new_span_id(), "name": name,
            "kind": 1, "startTimeUnixNano": str(min(begin, end)), "endTimeUnixNano": str(end),
            "attributes": attrs, "flags": int(flags, 16), "status": {"code": 2 if error else 0}}
    return {"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]},
        "scopeSpans": [{"scope": {"name": service}, "spans": [span]}]}]}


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


class Exporter:
    """크기 제한 큐 + 전송 스레드. enabled가 꺼져 있으면 스레드를 띄우지 않는다"""

    def __init__(self, service, config=None, send=None, log=None):
        self.service = service
        self.config = config or settings()
        self.queue = queue.Queue(self.config["queue_size"])
        self.send = send or http_send(self.config["endpoint"], self.config["timeout"])
        self.log = log
        self.thread = None
        if self.config["enabled"]:
            self.thread = threading.Thread(target=self._run, name=f"{service}-trace-export", daemon=True)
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

    def parent(self, value):
        """켜져 있고 value가 이어 붙일 수 있는 문맥이면 그 값, 아니면 None"""
        if not self.config["enabled"]:
            return None
        try:
            return sampled_parent(value)
        except Exception:  # noqa: BLE001
            return None

    def emit(self, name, parent, begin, end, values, error=False, span_id=None):
        """span 하나를 큐에 넣는다. 어떤 오류도 호출한 쪽으로 올리지 않는다"""
        try:
            self.submit(body(self.service, name, parent, begin, end, attributes(values), error, span_id))
        except Exception:  # noqa: BLE001
            pass
