"""격리한 노드의 검사·복귀 (GPU-341) — relocator 루프 안에서 돈다. 새 파드가 아니다.

보는 것:  워커 GPU 노드 가운데 relocator가 격리 기록(devoops/faulty-by)을 남긴 노드, 그 노드의 검사 Job 상태와
          실패한 검사 Job의 Pod 종료 코드
판단:     원인(devoops/faulty-reason)과 검사 Job 결과를 아래 표대로 옮길 뿐이다. 느린지 아닌지는 검사 Job이 정한다
바꾸는 것: 워커의 검사 Job 생성 / 노드 taint·cordon 해제 / 노드 주석 / 교체 대상 노드의 EC2 인스턴스 종료

  원인        하는 일
  straggler   검사 Job 생성 -> 통과: 격리 해제 / 느림: 교체 / 오류·시간 초과: 다시 검사, 정해진 횟수 모두 오류면 교체
              검사를 통과해 복귀한 적이 있는 노드(devoops/faulty-returned-at)면 검사 없이 교체
  hardware    검사 없이 교체 (격리한 뒤 첫 루프)
  그 밖       아무것도 하지 않는다 (spot은 AWS가 인스턴스를 회수한다)

검사 Job 결과는 Job 상태와 컨테이너 종료 코드로만 읽는다 (로그·속도 수치는 보지 않는다):
  Job Complete                          통과 (종료 코드 0)
  Job Failed, 그 Job의 Pod 종료 코드 10  느림
  Job Failed, 그 밖                      오류 (시간 초과, Pod가 이미 지워져 종료 코드를 못 읽는 경우 포함)

검사 Job의 틀은 모니터링 담당이 각 EKS의 ConfigMap에 둔다. relocator는 NODE_NAME만 바꿔 넣고 이름·격리 건 표시만 덮어쓴다.
틀이 없으면 검사를 건너뛴다 (격리는 그대로).

격리 건 = 노드 UID + devoops/faulty-by + devoops/faulty-at. Job 이름을 여기서 만들고 Job 주석에도 적어 두어,
같은 노드를 다시 격리했거나 인스턴스가 바뀌었으면 예전 검사 결과를 쓰지 않는다. 노드 patch에는 읽을 때의 resourceVersion을 붙인다.

상태는 노드 주석에만 둔다. 통과·느림·마지막 오류로 결과가 정해진 격리 건은 다시 검사하지 않는다.

재발 규칙 (모니터링 담당 제안, 2026-12-02): 검사는 GPU 계산 속도만 재므로 CPU·디스크 때문에 느렸거나 부하가 걸릴 때만
  느려지는 노드는 통과해서 돌아올 수 있다. 그래서 격리를 풀 때 devoops/faulty-returned-at을 남기고, 이 노드가 또 straggler로
  격리되면 검사 없이 교체한다. 이력은 인스턴스가 바뀌면 노드 객체와 같이 사라지므로 지우지 않는다.
오류 재시도: 검사가 오류·시간 초과로 끝나면 NODE_CHECK_MAX_ATTEMPTS(기본 3)번까지 새 Job으로 다시 검사하고, 모두 오류면 교체한다.
  검사 Job 틀·이미지·풀 시크릿이 깨져 있으면 straggler 격리 노드가 그대로 교체된다 (틀은 모니터링 담당).

교체 = 교체 대상 표시(devoops/faulty-replace) + 그 노드의 EC2 인스턴스 종료. 고정 노드그룹이라 종료하면 새 인스턴스가 뜬다.
  인스턴스 ID는 노드 spec.providerID에서 읽는다. EC2를 조회하지 않고 TerminateInstances만 부른다.
  다른 인스턴스를 내리지 못하게 막는 것은 IAM 조건(학습·예비 노드그룹 태그)이다.
  NODE_REPLACE_ENABLED=on일 때만 한다 (기본 on). 종료는 되돌릴 수 없다. 꺼져 있으면 표시까지만 한다.
  장애 주입 시험(가짜 Xid 등)으로 hardware 격리가 생겨도 켜져 있으면 실제로 종료한다.
  인스턴스를 종료한 것을 옛 실행 종료 증거로 쓰지 않는다. 증거는 복구 컨트롤러가 준다.

NODE_RETURN_ENABLED=on일 때만 돈다 (기본 on). 워커 권한·검사 Job 틀·AWS 권한이 아직 없으면 그 단계만 실패하고
격리는 그대로 남는다. 권한이 들어오면 다시 배포하지 않아도 그때부터 동작한다.
"""
import hashlib
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "common"))

import yaml
from kubernetes import client

import keys as K
import kube

ENABLED = os.getenv("NODE_RETURN_ENABLED", "on").strip().lower() == "on"
REPLACE_ENABLED = os.getenv("NODE_REPLACE_ENABLED", "on").strip().lower() == "on"
INTERVAL = int(os.getenv("NODE_RETURN_INTERVAL_SECONDS", "30"))
CHECK_NS = os.getenv("NODE_CHECK_NAMESPACE", "monitoring")
TEMPLATE = os.getenv("NODE_CHECK_TEMPLATE", "gpu-check-job-template")   # ConfigMap 이름
TEMPLATE_KEY = os.getenv("NODE_CHECK_TEMPLATE_KEY", "job.yaml")
PLACEHOLDER = "NODE_NAME"
JOB_POD_LABEL = "batch.kubernetes.io/job-name"   # Job 컨트롤러가 Pod에 붙이는 라벨
SLOW_EXIT_CODE = 10                              # 검사 Job 틀과 맞춘 값 (0 통과 / 10 느림 / 그 밖 오류)
MAX_ATTEMPTS = max(1, int(os.getenv("NODE_CHECK_MAX_ATTEMPTS", "3")))   # 오류로 끝난 검사를 몇 번까지 할지

CHECKED = "straggler"    # 검사 뒤 처리하는 원인
REPLACED = "hardware"    # 검사 없이 교체 대상
PASS, SLOW, ERROR = "pass", "slow", "error"
RECURRENCE = "recurrence"   # 검사를 통과해 복귀했다가 또 straggler로 격리됨

log = kube.logging.getLogger("relocator")


def incident(node):
    """격리 건: (노드 UID, 격리한 요청, 격리 시각). 우리 기록이 없으면 None"""
    ann = node.metadata.annotations or {}
    by, at = ann.get(K.ANN_FAULTY_BY), ann.get(K.ANN_FAULTY_AT)
    return (node.metadata.uid, by, at) if by and at else None


def job_name(inc, attempt):
    """격리 건·시도마다 다른 이름. 끝난 Job이 지워지기 전(10분)에 다음 시도를 만들어도 겹치지 않는다"""
    return "gpu-check-" + hashlib.sha256("|".join((*inc, str(attempt))).encode()).hexdigest()[:10]


def errored(node):
    """이 격리 건에서 오류로 끝난 검사 횟수. 없거나 형식이 틀리면 0"""
    try:
        return max(0, int((node.metadata.annotations or {}).get(K.ANN_FAULTY_CHECK_ATTEMPTS, 0)))
    except (TypeError, ValueError):
        return 0


def render(text, node, inc, attempt):
    """틀의 NODE_NAME을 노드 이름으로 바꾸고 이름·네임스페이스·격리 건 표시를 덮어쓴다. Job이 아니면 ValueError"""
    job = yaml.safe_load(text.replace(PLACEHOLDER, node.metadata.name))
    if not isinstance(job, dict) or job.get("kind") != "Job" or not isinstance(job.get("spec"), dict):
        raise ValueError("검사 Job 틀이 batch/v1 Job이 아님")
    meta = job.setdefault("metadata", {})
    meta["name"], meta["namespace"] = job_name(inc, attempt), CHECK_NS
    meta.pop("generateName", None)
    uid, by, at = inc
    meta["annotations"] = {**(meta.get("annotations") or {}), K.ANN_CHECK_NODE: node.metadata.name,
                           K.ANN_CHECK_NODE_UID: uid, K.ANN_FAULTY_BY: by, K.ANN_FAULTY_AT: at,
                           K.ANN_CHECK_ATTEMPT: str(attempt)}
    return job


def same_incident(job, node, inc, attempt):
    ann = job.metadata.annotations or {}
    return (ann.get(K.ANN_CHECK_NODE), ann.get(K.ANN_CHECK_NODE_UID), ann.get(K.ANN_FAULTY_BY),
            ann.get(K.ANN_FAULTY_AT), ann.get(K.ANN_CHECK_ATTEMPT)) == (node.metadata.name, *inc, str(attempt))


def exit_codes(core, name):
    """그 검사 Job의 Pod에서 끝난 컨테이너의 종료 코드들"""
    pods = core.list_namespaced_pod(CHECK_NS, label_selector=f"{JOB_POD_LABEL}={name}", _request_timeout=kube.TIMEOUT)
    return [cs.state.terminated.exit_code for p in pods.items for cs in (p.status.container_statuses or [])
            if cs.state and cs.state.terminated]


def result(core, job):
    """끝난 Job이면 pass·slow·error, 아직이면 None. 느림과 오류는 Job 상태에서 구별되지 않아 Pod 종료 코드를 본다"""
    done = {c.type for c in ((job.status.conditions or []) if job.status else []) if c.status == "True"}
    if "Complete" in done:
        return PASS
    if "Failed" in done:
        return SLOW if SLOW_EXIT_CODE in exit_codes(core, job.metadata.name) else ERROR
    return None


def patch(core, node, body):
    """읽을 때의 resourceVersion으로만 고친다. 그 사이 노드가 바뀌었거나 사라졌으면 다음 루프에서 다시 본다"""
    body.setdefault("metadata", {})["resourceVersion"] = node.metadata.resource_version
    try:
        core.patch_node(node.metadata.name, body, _request_timeout=kube.TIMEOUT)
        return True
    except client.ApiException as e:
        if e.status not in (404, 409):
            raise
        log.info("노드 %s가 그 사이 바뀜(%s) -> 다음 루프에서 다시", node.metadata.name, e.status)
        return False


def release(core, node):
    """격리를 푼다. 이 격리 건의 기록은 지우고 복귀 시각(재발 판단용)만 남긴다"""
    taints = [t.to_dict() for t in (node.spec.taints or []) if t.key != K.TAINT_FAULTY]
    ann = dict.fromkeys((K.ANN_FAULTY_REASON, K.ANN_FAULTY_AT, K.ANN_FAULTY_BY, K.ANN_FAULTY_CHECK,
                         K.ANN_FAULTY_CHECK_ATTEMPTS, K.ANN_FAULTY_REPLACE, K.ANN_FAULTY_REPLACED_AT))
    ann[K.ANN_FAULTY_RETURNED_AT] = kube.now_rfc3339()
    return patch(core, node, {"metadata": {"annotations": ann},
                              "spec": {"unschedulable": None, "taints": taints or None}})


def mark(core, node, **ann):
    return patch(core, node, {"metadata": {"annotations": ann}})


def instance_id(provider_id):
    """노드 spec.providerID 'aws:///us-east-2a/i-0abc' -> 'i-0abc'. 형식이 다르면 None"""
    if not provider_id or not provider_id.startswith("aws://"):
        return None
    last = provider_id.rstrip("/").rsplit("/", 1)[-1]
    return last if last.startswith("i-") else None


def ec2_from_env():
    """NODE_REPLACE_ENABLED=on일 때만 EC2 클라이언트. 꺼져 있으면 None (AWS에 가지 않는다)"""
    if not REPLACE_ENABLED:
        return None
    try:
        import boto3   # 꺼져 있을 때와 단위 테스트에서는 필요 없게 여기서 import
        return boto3.client("ec2", region_name=os.getenv("AWS_REGION", "us-east-2"))
    except Exception as e:  # noqa: BLE001  AWS 준비가 안 됐어도 복구와 검사·복귀는 돌린다
        log.warning("EC2 클라이언트를 못 만듦 (%s: %s) -> 교체는 표시까지만", type(e).__name__, e)
        return None


def condemn(cluster, core, ec2, node, why, **extra):
    """교체 대상으로 표시한다. 교체가 켜져 있으면 인스턴스를 먼저 종료하고 그 시각을 같이 적는다.
    종료가 실패하면 표시도 하지 않고 다음 루프에서 다시 한다 (같은 인스턴스를 다시 종료해도 결과는 같다)"""
    ann = node.metadata.annotations or {}
    marks = {K.ANN_FAULTY_REPLACE: why, **extra}
    if ec2 is not None and not ann.get(K.ANN_FAULTY_REPLACED_AT):
        iid = instance_id(node.spec.provider_id)
        if iid is None:
            log.warning("%s: %s providerID %r에서 인스턴스 ID를 못 읽음 -> 표시만", cluster, node.metadata.name,
                        node.spec.provider_id)
        else:
            ec2.terminate_instances(InstanceIds=[iid])
            marks[K.ANN_FAULTY_REPLACED_AT] = kube.now_rfc3339()
            log.warning("%s: %s 교체 (%s) -> 인스턴스 %s 종료", cluster, node.metadata.name, why, iid)
    marks = {k: v for k, v in marks.items() if ann.get(k) != v}
    if marks and mark(core, node, **marks):
        log.info("%s: %s 교체 대상 표시 %s", cluster, node.metadata.name, marks)


def check(cluster, core, batch, ec2, node, inc):
    """straggler 격리 건 하나: 이번 시도의 검사 Job이 없으면 만들고, 끝났으면 결과대로 한다"""
    attempt = errored(node) + 1
    name = job_name(inc, attempt)
    try:
        job = batch.read_namespaced_job(name, CHECK_NS, _request_timeout=kube.TIMEOUT)
    except client.ApiException as e:
        if e.status != 404:
            raise
        try:
            cm = core.read_namespaced_config_map(TEMPLATE, CHECK_NS, _request_timeout=kube.TIMEOUT)
        except client.ApiException as e2:
            if e2.status != 404:
                raise
            log.info("%s: 검사 Job 틀 %s/%s 없음 -> %s 검사 건너뜀", cluster, CHECK_NS, TEMPLATE, node.metadata.name)
            return
        text = (cm.data or {}).get(TEMPLATE_KEY)
        if not text:
            log.warning("%s: 검사 Job 틀 %s/%s에 %s 키가 없음", cluster, CHECK_NS, TEMPLATE, TEMPLATE_KEY)
            return
        try:
            batch.create_namespaced_job(CHECK_NS, render(text, node, inc, attempt), _request_timeout=kube.TIMEOUT)
        except client.ApiException as e2:
            if e2.status != 409:   # 409 = 같은 격리 건·시도의 Job이 방금 생김
                raise
        log.info("%s: %s 검사 Job %s 생성 (%d/%d번째)", cluster, node.metadata.name, name, attempt, MAX_ATTEMPTS)
        return
    if not same_incident(job, node, inc, attempt):
        log.warning("%s: 검사 Job %s가 %s의 지금 격리 건과 다름 -> 결과를 쓰지 않음", cluster, name, node.metadata.name)
        return
    res = result(core, job)
    if res == PASS:
        if release(core, node):
            log.info("%s: %s 검사 통과 -> 격리 해제", cluster, node.metadata.name)
    elif res == SLOW:
        log.info("%s: %s 검사 느림 -> 교체", cluster, node.metadata.name)
        condemn(cluster, core, ec2, node, SLOW, **{K.ANN_FAULTY_CHECK: SLOW})
    elif res == ERROR:
        if attempt >= MAX_ATTEMPTS:
            log.info("%s: %s 검사 %d번 모두 오류 -> 교체", cluster, node.metadata.name, attempt)
            condemn(cluster, core, ec2, node, ERROR,
                    **{K.ANN_FAULTY_CHECK: ERROR, K.ANN_FAULTY_CHECK_ATTEMPTS: str(attempt)})
        elif mark(core, node, **{K.ANN_FAULTY_CHECK_ATTEMPTS: str(attempt)}):
            log.info("%s: %s 검사 오류 (%d/%d) -> 다시 검사", cluster, node.metadata.name, attempt, MAX_ATTEMPTS)


def reconcile_cluster(cluster, api, ec2=None):
    core, batch = client.CoreV1Api(api), client.BatchV1Api(api)
    for node in core.list_node(label_selector=K.GPU_NODE_SELECTOR, _request_timeout=kube.TIMEOUT).items:
        inc = incident(node)
        if not inc or not any(t.key == K.TAINT_FAULTY for t in (node.spec.taints or [])):
            continue   # 우리가 격리한 노드가 아니거나, 사람이 이미 풀었다
        ann = node.metadata.annotations or {}
        reason = ann.get(K.ANN_FAULTY_REASON)
        try:
            if reason == REPLACED:
                condemn(cluster, core, ec2, node, REPLACED)
            elif reason == CHECKED:
                result_ = ann.get(K.ANN_FAULTY_CHECK)
                if result_ in (SLOW, ERROR):   # 결과가 정해졌다. 교체를 나중에 켰거나 종료가 실패했던 노드도 여기서 교체
                    condemn(cluster, core, ec2, node, result_)
                elif ann.get(K.ANN_FAULTY_RETURNED_AT):   # 통과해 복귀했다가 또 느려졌다 -> 검사가 못 잡는 문제
                    log.info("%s: %s 복귀(%s) 뒤 또 straggler -> 검사 없이 교체", cluster, node.metadata.name,
                             ann[K.ANN_FAULTY_RETURNED_AT])
                    condemn(cluster, core, ec2, node, RECURRENCE)
                elif not result_:
                    check(cluster, core, batch, ec2, node, inc)
        except Exception as e:  # noqa: BLE001  노드 하나가 막혀도 나머지는 본다
            # 권한이 아직 없을 때(403, AWS 자격 증명 없음) 30초마다 나므로 한 줄로만 남긴다
            why = f"{e.status} {e.reason}" if isinstance(e, client.ApiException) else f"{type(e).__name__}: {e}"
            log.warning("%s: %s 검사·복귀 실패 (%s), 다음 루프에서 다시", cluster, node.metadata.name, why)


def reconcile(workers, ec2=None):
    for cluster, api in sorted(workers.get().items()):
        try:
            reconcile_cluster(cluster, api, ec2)
        except Exception as e:  # noqa: BLE001  끊긴 워커가 다른 워커를 막지 않게
            log.warning("%s: 격리 노드 조회 실패: %s", cluster, e)
