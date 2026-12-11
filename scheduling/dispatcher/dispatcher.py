"""빈 패킹 디스패처 (GPU-67) — 관리 클러스터에서 돈다.

보는 것:  관리 클러스터에서 쿼터는 잡았는데(QuotaReserved) 아직 워커가 안 정해진 Workload
판단:     워커별 남은 GPU(쿼터 + 노드) 계산 -> 펜싱·끊김·exclude 클러스터 제외 -> 들어가는 곳 중 가장 꽉 찬 곳
          (복구 잡은 꽉 찬 정도가 같으면 예비 GPU가 빈 곳 먼저)
바꾸는 것: Workload.status.nominatedClusterNames (Kueue MultiKueue가 그 워커에만 복사본을 만든다)

추가 규칙:
  - 지명했는데 RENOMINATE_SECONDS 안에 워커에서 입장 못 하면 다른 곳으로 다시 지명
  - 워커가 전부 끊기면 아무것도 안 함 (pfSense 장애처럼 "우리 쪽 문제"일 수 있음)
  - 찜: 쿼터는 받았는데 들어갈 워커가 없는 잡에게 워커 하나를 잡아 두고(devoops/reserved-cluster),
    그 워커에는 뒤 순서 학습 잡을 안 보낸다. 복구 잡은 학습 잡의 찜을 무시하고 들어간다.
    관리 Kueue는 워커 합계로 쿼터를 주므로 쿼터를 받아도 한 워커에 자리가 있다는 보장이 없다.
    찜이 없으면 작은 잡이 빈 칸을 계속 메워 큰 잡이 쿼터만 쥐고 기다린다 (11/10 compare: 쿼터 뒤 142s, 상한 없음).
    11/09에 뺀 비워 두기(STARVE_SECONDS)와 달리 기다리는 시간이 없고, 찜한 워커를 Workload에 적어 고정한다.
  - 재배치 자리 지키기: 같은 클러스터로 다시 띄우는 재배치(restartInPlace·moveToSpare)가 진행 중이면
    그 클러스터의 빈 GPU에서 재제출 잡이 쓸 수만큼만 빼 둔다 (남는 GPU에는 다른 잡을 보냄, GPU-354).
    재배치 실행기는 옛 잡을 먼저 내리고 새 잡을 넣는데, 그 사이 풀린 자리를 쿼터를 쥐고 기다리던 학습 잡이
    가져가면 복구 잡이 들어갈 곳이 없어진다. 새 잡이 지명되거나 RELOCATION_HOLD_SECONDS가 지나면 푼다.
    옛 실행이 아직 돌면(스트래글러 이전) relocator 격리 전, 요청이 생긴 때부터 지킨다 (GPU-415).
  - 실패한 잡 자리 지키기: 돌던 잡이 실패로 끝나면 복구 요청이 접수될 때까지 그 클러스터에서 그 잡의 GPU 수만큼 빼 둔다.
    잡이 예고 없이 죽으면 복구 요청보다 먼저 자리가 풀려 대기 잡이 가져간다 (GPU-354). 원인은 가리지 않고,
    요청이 접수되면 재배치 자리 지키기가 이어받는다. 요청이 안 생기면 FAILED_HOLD_SECONDS 뒤 푼다.
    관리 쪽 실패는 MultiKueue가 몇 초 늦게 옮기므로, 워커에서 이미 실패로 끝났거나 Workload가 사라진 잡도
    그 루프부터 지킨다 (워커 쿼터·노드가 먼저 비어 보여 한 루프 늦게 지키던 것).
    복구 컨트롤러가 그 실행의 복구를 거절했다고 JobSet에 남겼으면(devoops/recovery-state=REJECTED) 기다리지 않고 바로 푼다 (GPU-380).
  - 잡 하나의 실패(조회·patch 오류)는 그 잡만 건너뛴다. 뒤 잡은 계속 본다.
  - 배치 기록: 실행 중인 잡의 Pod가 전부 Running이면 실제 EKS·노드를 Workload devoops/placement에 남긴다.
    지우지 않으므로 장애 직전 배치가 남고, Backend 복구 조회 API가 읽는다 (GPU-268, PLACEMENT.md).
  - fenced ACK: 루프를 끝까지 돌면 그 루프에서 fenced로 본 MultiKueueCluster에 devoops/fenced-ack=<루프 시작 시각>.
    라벨 붙인 시각보다 뒤면, 라벨을 모르던 루프는 다 끝났다는 뜻 (EKS OFF 절차, GPU-125).
  - 펜싱 자동 해제 (auto_unfence): 붙인 쪽 표시(devoops/fenced-by)에 적힌 쪽 모두의 조건이 맞을 때만 라벨을 지운다.
    eks-off = 워커가 다시 만들어지고(ClusterQueue UID가 바뀜) 예비가 있음 (GPU-277).
    relocator = 이번 회차에 펜싱한 요청 전부 옛 실행 종료 기록(devoops/recovery-stop-recorded)과 이 클러스터를 덮는
    종료 증거가 있고, 워커에 옛 JobSet Pod가 없고, 연결·ClusterQueue·GPU(학습이든 예비든 1장)가 AUTO_UNFENCE_STABLE_SECONDS
    연속 정상 (GPU-341). 표시가 없거나 모르는 쪽이면 사람이 푼다. relocator 쪽은 AUTO_UNFENCE_RELOCATOR=dry-run이면 판정만 남긴다.
  - 추적: 잡 JobSet에 devoops/traceparent(relocator가 재제출본에 남김)가 있으면 지명·찜을 그 trace의 span으로 보낸다.
    dispatcher.nominate = 관리 쿼터를 받은 시각(다시 지명이면 앞 지명 시각)부터 지명까지. 없으면 추적만 생략 (GPU-324).
"""
import json
import hashlib
import os
import re
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "common"))
import time

from kubernetes import client

import fence
import keys as K
import kube
import leader
import otlp
import recovery_render as R
import submission_ack
import quota_hold
from placement import Cluster, choose, reserve

INTERVAL = int(os.getenv("INTERVAL_SECONDS", "5"))
RENOMINATE_SECONDS = int(os.getenv("RENOMINATE_SECONDS", "60"))
# 진행 중인 재배치의 원래 클러스터를 재제출 잡 몫으로 지키는 최대 시간 (격리 시각, 옛 실행 종료 뒤엔 그 시각부터).
# 넘으면 푼다: 옛 실행이 안 멈추거나 복구 잡이 관리 쿼터를 못 받는 동안 클러스터 하나를 계속 막지 않게
RELOCATION_HOLD_SECONDS = int(os.getenv("RELOCATION_HOLD_SECONDS", "300"))
# 돌던 잡이 실패로 끝난 자리를 복구 요청이 접수될 때까지 지킨다 (GPU-354). 끄면 접수 뒤의 재배치 자리 지키기만 남는다.
# 요청이 안 생기면 FAILED_HOLD_SECONDS 뒤 푼다: 복구하지 않는 실패가 자리를 비워 두는 시간의 상한.
# 12/8 노드 소실 실측은 실패 뒤 63초에 요청이 생겼다. 요청이 생긴 뒤에는 접수될 때까지 RELOCATION_HOLD_SECONDS 안에서 계속 지킨다
# 복구 거절 표시(devoops/recovery-state=REJECTED)가 붙은 실행은 요청이 오지 않으므로 이 시간을 기다리지 않는다 (GPU-380)
FAILED_HOLD = os.getenv("FAILED_HOLD_ENABLED", "true").strip().lower() not in ("0", "false", "off", "no")
FAILED_HOLD_SECONDS = int(os.getenv("FAILED_HOLD_SECONDS", "80"))
# 지명도 찜도 못 하는 잡의 경고를 같은 이유로 다시 남기는 간격 (매 루프 반복 방지, GPU-237)
UNPLACED_LOG_SECONDS = int(os.getenv("UNPLACED_LOG_SECONDS", "300"))
MAX_JOB_GPUS = 4   # 요청에 GPU 수가 없을 때 지킬 수
IN_PLACE = {"restartInPlace", "moveToSpare"}   # 재제출 잡이 원래 클러스터로 돌아오는 action
# EKS OFF 펜싱 자동 해제 (GPU-277). 끄면 표시만 남고 사람이 on-check --unfence로 지운다
AUTO_UNFENCE = os.getenv("AUTO_UNFENCE_ENABLED", "true").strip().lower() not in ("0", "false", "off", "no")
# 워커 식별값과 준비 확인에 쓰는 워커 ClusterQueue (eks_gate on-check와 같은 이름)
UNFENCE_QUEUES = tuple(x.strip() for x in os.getenv("AUTO_UNFENCE_QUEUES", "train-cq,recovery-cq").split(",")
                       if x.strip())
# relocator 펜싱 자동 해제 (GPU-341): on = 해제 (기본), dry-run = 판정·로그만, off = 보지 않음
RELOCATOR_UNFENCE = os.getenv("AUTO_UNFENCE_RELOCATOR", "on").strip().lower()
if RELOCATOR_UNFENCE not in ("on", "dry-run", "off"):
    raise SystemExit(f"AUTO_UNFENCE_RELOCATOR={RELOCATOR_UNFENCE!r}: on·dry-run·off 중 하나")
# 조건이 이 시간 연속 맞아야 푼다. 디스패처가 다시 시작하거나 리더가 바뀌면 처음부터 다시 센다 (기록을 남기지 않음)
UNFENCE_STABLE_SECONDS = int(os.getenv("AUTO_UNFENCE_STABLE_SECONDS", "100"))
# 확인 사이가 이보다 벌어지면(루프 실패·멈춤) 연속으로 보지 않는다
UNFENCE_STABLE_GAP = max(30, 6 * INTERVAL)
RR_FINAL = {"Done", "Failed", "Duplicate"}
RR_ENDED = RR_FINAL | {"Cancelled"}

kube.setup_logging("dispatcher")
log = kube.logging.getLogger("dispatcher")
_unplaced = {}   # Workload 이름 -> (이유, 마지막으로 남긴 시각). 갈 곳 없는 잡 경고의 반복 방지
_unfence_wait = {}   # 클러스터 이름 -> (못 푸는 이유, 마지막으로 남긴 시각). 자동 해제 대기 경고의 반복 방지
_unfence_stable = {}   # 클러스터 이름 -> {since, last, key}. relocator 펜싱 해제 조건이 연속으로 맞은 구간 (메모리에만)
_reserved_warn = {}   # 클러스터 이름 -> (이유, 마지막으로 남긴 시각). 워커 Workload 조회 실패 경고의 반복 방지


def cluster_state(mgr, workers) -> list:
    out = []
    co = kube.kueue(mgr)
    for mkc in co.list_cluster_custom_object(K.KUEUE_GROUP, K.KUEUE_VERSION, "multikueueclusters")["items"]:
        name = mkc["metadata"]["name"]
        c = Cluster(name=name,
                    active=kube.is_true(mkc, "Active"),
                    fenced=(mkc["metadata"].get("labels") or {}).get(K.LABEL_FENCED) == "true",
                    meta=mkc["metadata"])
        api = workers.get().get(name)
        if c.active and api is not None:
            try:
                fill_capacity(c, api)
            except client.ApiException as e:
                if e.status in (401, 403):   # 끊김이 아니라 권한 문제. 로그로 분명히 구분
                    log.error("%s 권한 없음 (%s): 워커 kubeconfig 계정에 nodes·pods list, clusterqueues get 권한 필요",
                              name, e.status)
                else:
                    log.warning("%s 용량 조회 실패: %s %s", name, e.status, e.reason)
                c.active = False
            except Exception as e:  # noqa: BLE001  워커 조회 실패 = 이번 루프에선 못 쓰는 클러스터
                log.warning("%s 용량 조회 실패 (끊김?): %s", name, e)
                c.active = False
        out.append(c)
    return out


def worker_reserved(c: Cluster, api):
    """워커 Kueue가 이미 쿼터를 예약한 Workload: (namespace, 이름) -> (워커 ClusterQueue, GPU 수). 못 읽으면 None (GPU-372).
    MultiKueue는 워커에 관리 클러스터와 같은 namespace·이름으로 Workload를 만든다.
    권한 등으로 이 조회만 안 되면 워커는 그대로 쓴다: 지명한 잡의 몫을 전부 미리 빼므로 남은 자리를 적게 볼 뿐이다.
    연결 문제는 그대로 올려서 용량 조회 실패와 같게 다룬다 (끊긴 워커에서 timeout을 두 번 기다리지 않게)."""
    try:
        items = kube.kueue(api).list_cluster_custom_object(
            K.KUEUE_GROUP, K.KUEUE_VERSION, "workloads", _request_timeout=kube.TIMEOUT)["items"]
    except client.ApiException as e:
        reason = f"{e.status} {e.reason}"
        last = _reserved_warn.get(c.name)
        if not last or last[0] != reason or time.time() - last[1] >= UNPLACED_LOG_SECONDS:
            _reserved_warn[c.name] = (reason, time.time())
            log.warning("%s 워커 Workload 조회 실패 (%s) -> 지명한 잡의 몫을 전부 미리 뺀다", c.name, reason)
        return None
    _reserved_warn.pop(c.name, None)
    out = {}
    c.worker_seen, c.worker_finished = set(), {}
    for wl in items:
        meta = wl.get("metadata") or {}
        key = (meta.get("namespace"), meta.get("name"))
        c.worker_seen.add(key)
        done = kube.cond(wl, "Finished") or {}
        if done.get("status") == "True":   # 관리 쪽보다 먼저 끝남이 보인다 (실패한 잡 자리 지키기, GPU-354)
            c.worker_finished[key] = (done.get("reason"), done.get("lastTransitionTime"))
        cq =((wl.get("status") or {}).get("admission") or {}).get("clusterQueue")
        if not cq or not kube.is_true(wl, "QuotaReserved") or kube.is_true(wl, "Finished"):
            continue
        out[key] = (cq, sum(kube.workload_pods(wl)))
    return out


def fill_capacity(c: Cluster, api):
    c.quota_total, c.recovery_total, c.node_total = 0, 0, 0
    # 0) 워커가 이미 쿼터를 예약한 Workload. ClusterQueue보다 먼저 읽는다: 그 사이에 예약된 잡은 여기 없어서
    #    미리 빼는 몫에 남고(reconcile), 남은 자리를 적게 보는 쪽으로만 어긋난다
    c.reserved = worker_reserved(c, api)
    # 1) 쿼터: 워커 ClusterQueue마다 nominalQuota - 예약량
    #    lendingLimit 0인 CQ(복구 전용)는 복구 잡만 쓸 수 있는 몫으로 따로 셈.
    #    복구 CQ가 학습 몫을 빌려 쓰고 있으면(예약 > nominal) 그만큼 학습 몫에서 뺌
    c.queues = {}
    for cq in kube.kueue(api).list_cluster_custom_object(
            K.KUEUE_GROUP, K.KUEUE_VERSION, "clusterqueues", _request_timeout=kube.TIMEOUT)["items"]:
        meta = cq.get("metadata") or {}
        if meta.get("name"):
            c.queues[meta["name"]] = meta.get("uid")
            c.queues_active[meta["name"]] = kube.is_true(cq, "Active")
        nominal, private = 0, False
        for rg in cq["spec"].get("resourceGroups", []):
            for fl in rg["flavors"]:
                for r in fl["resources"]:
                    if r["name"] == K.GPU:
                        nominal += int(r["nominalQuota"])
                        private = private or str(r.get("lendingLimit", "")) == "0"
        reserved = 0
        for fl in (cq.get("status") or {}).get("flavorsReservation") or []:
            for r in fl["resources"]:
                if r["name"] == K.GPU:
                    reserved += int(r["total"])
        # ClusterQueue status는 Workload 예약보다 늦게 바뀔 수 있다. 위에서 읽은 Workload 합이 더 크면 그 값을 쓴다:
        # 예약된 잡을 미리 빼는 몫에서 뺐는데 여기에도 아직 없으면 그 자리를 두 번 내주게 된다
        if c.reserved and meta.get("name"):
            reserved = max(reserved, sum(g for q, g in c.reserved.values() if q == meta["name"]))
        if private:
            c.recovery_total += nominal
            c.recovery_free += max(nominal - reserved, 0)
            c.quota_free -= max(reserved - nominal, 0)   # 빌려 간 학습 몫
        else:
            c.quota_total += nominal
            c.quota_free += nominal - reserved
    fill_node_capacity(c, api, running=c.running)


def fill_node_capacity(c, api, excluded_node=None, released_job=None, running=None):
    # 2) 노드: cordon 안 된 Ready GPU 노드의 allocatable - 올라간 Pod 요청
    #    예비 노드(devoops/spare taint)는 자리 표시 Pod가 있든 없든 전부 복구 잡 몫 (학습 잡 Pod는 taint로 못 감)
    #    일반 노드의 자리 표시 Pod 자리도 복구 잡 몫 (예비 taint 도입 전 구성 호환)
    #    노드를 아직 못 잡은 GPU Pod(입장했지만 nodeName 없음)도 곧 노드 하나를 쓰므로 미리 뺀다 (GPU-260).
    #    blockAdmission을 끄면 워커가 앞 잡 Pod Ready 전에 다음 잡을 받으므로, 빼지 않으면 같은 자리를 두 번 내줄 수 있다.
    #    예비 taint를 견디는 Pod(복구 잡)는 예비 자리부터, 나머지는 일반 노드 자리에서 뺀다. 자리 표시 Pod는 세지 않는다.
    #    지워지는 중인 Pod의 자리는 곧 비므로 따로 센다 (빈 패킹 순위에만 씀, GPU-372).
    core = client.CoreV1Api(api)
    used, held, leaving = {}, {}, {}
    pending_normal, pending_spare = 0, 0
    pods = core.list_pod_for_all_namespaces(
        field_selector="status.phase!=Succeeded,status.phase!=Failed", _request_timeout=kube.TIMEOUT).items
    if running is not None:   # 배치 기록용: 이 Pod 목록을 읽은 시각과 JobSet별 Running 노드 (추가 조회 없음)
        running.clear()
        c.observed_at = int(time.time())
        collect_running(pods, running)
        # 펜싱 자동 해제용: 끝나지 않은 Pod(지워지는 중 포함)가 남은 JobSet (GPU-341)
        c.pod_jobsets = {(p.metadata.namespace, (p.metadata.labels or {}).get("jobset.sigs.k8s.io/jobset-name"))
                         for p in pods if getattr(p, "metadata", None)
                         and (p.metadata.labels or {}).get("jobset.sigs.k8s.io/jobset-name")}
        c.jobset_gpus = {}
    for p in pods:
        if released_job and getattr(p, 'metadata', None):
            namespace, jobset = released_job
            if (p.metadata.namespace == namespace
                    and (p.metadata.labels or {}).get('jobset.sigs.k8s.io/jobset-name') == jobset):
                continue
        g = sum(int(((ct.resources.requests or {}) if ct.resources else {}).get(K.GPU, 0)) for ct in p.spec.containers)
        meta = getattr(p, "metadata", None)
        if g and meta is not None and p.spec.priority_class_name != K.PLACEHOLDER_PRIORITY_CLASS:
            jobset = (getattr(meta, "labels", None) or {}).get("jobset.sigs.k8s.io/jobset-name")
            if running is not None and jobset:   # 미리 뺀 몫에서 이미 보이는 Pod를 빼는 데 쓴다 (GPU-372)
                key = (meta.namespace, jobset)
                c.jobset_gpus[key] = c.jobset_gpus.get(key, 0) + g
            if p.spec.node_name and getattr(meta, "deletion_timestamp", None):
                leaving[p.spec.node_name] = leaving.get(p.spec.node_name, 0) + g
        if not p.spec.node_name:
            if g and p.spec.priority_class_name != K.PLACEHOLDER_PRIORITY_CLASS:
                if any(getattr(t, "key", None) == K.TAINT_SPARE for t in getattr(p.spec, "tolerations", None) or []):
                    pending_spare += g
                else:
                    pending_normal += g
            continue
        if p.spec.priority_class_name == K.PLACEHOLDER_PRIORITY_CLASS:
            held[p.spec.node_name] = held.get(p.spec.node_name, 0) + g
        else:
            used[p.spec.node_name] = used.get(p.spec.node_name, 0) + g
    for n in core.list_node(label_selector=K.GPU_NODE_SELECTOR, _request_timeout=kube.TIMEOUT).items:
        ready = any(x.type == "Ready" and x.status == "True" for x in n.status.conditions or [])
        taints = n.spec.taints or []
        if (n.metadata.name == excluded_node or n.spec.unschedulable or not ready
                or any(t.key == K.TAINT_FAULTY for t in taints)):
            continue
        alloc = int((n.status.allocatable or {}).get(K.GPU, 0))
        gone = min(leaving.get(n.metadata.name, 0), alloc)
        if any(t.key == K.TAINT_SPARE for t in (n.spec.taints or [])):
            c.spare_free += max(alloc - used.get(n.metadata.name, 0), 0)
            c.spare_total += alloc
            c.spare_leaving += gone
            continue
        c.node_leaving += gone
        c.spare_total += held.get(n.metadata.name, 0)
        free = alloc - used.get(n.metadata.name, 0) - held.get(n.metadata.name, 0)
        c.node_total = (c.node_total or 0) + max(alloc - held.get(n.metadata.name, 0), 0)
        c.node_free += max(free, 0)
        c.spare_free += held.get(n.metadata.name, 0)
    spare = min(pending_spare, max(c.spare_free, 0))
    c.spare_free -= spare
    c.node_free = max(c.node_free - pending_normal - (pending_spare - spare), 0)


def collect_running(pods, running):
    """(namespace, JobSet 이름) -> Running GPU 학습 Pod가 올라간 노드 목록. 자리 표시·지워지는 Pod는 뺀다"""
    for p in pods:
        meta, status = getattr(p, "metadata", None), getattr(p, "status", None)
        if (meta is None or getattr(status, "phase", None) != "Running" or not p.spec.node_name
                or getattr(meta, "deletion_timestamp", None)
                or p.spec.priority_class_name == K.PLACEHOLDER_PRIORITY_CLASS):
            continue
        jobset = (meta.labels or {}).get("jobset.sigs.k8s.io/jobset-name")
        g = sum(int(((ct.resources.requests or {}) if ct.resources else {}).get(K.GPU, 0)) for ct in p.spec.containers)
        if jobset and g:
            running.setdefault((meta.namespace, jobset), []).append(p.spec.node_name)


def placement_of(wl, c):
    """Workload의 지금 배치 기록. 학습 Pod가 전부 서로 다른 노드에서 Running일 때만, 아니면 None.
    노드당 GPU 1장·Pod당 GPU 1장 구성이라 Running Pod 수 = 노드 수 = 요청 GPU 수여야 한다"""
    st, meta = wl.get("status") or {}, wl["metadata"]
    if st.get("clusterName") != c.name or meta.get("deletionTimestamp") or kube.is_true(wl, "Finished"):
        return None
    kind, jobset = kube.workload_owner(wl)
    if kind != "JobSet":
        return None
    _, generation = R.parse_name(jobset)
    gpus = sum(kube.workload_pods(wl))
    nodes = c.running.get((meta["namespace"], jobset), [])
    if generation is None or not gpus or len(nodes) != gpus or len(set(nodes)) != gpus:
        return None
    return {"version": 1, "jobset": jobset, "generation": generation, "cluster": c.name,
            "nodes": sorted(nodes), "observed_at": c.observed_at}


def old_placement(wl):
    try:
        old = json.loads((wl["metadata"].get("annotations") or {}).get(K.ANN_PLACEMENT) or "null")
    except ValueError:
        return None
    return old if isinstance(old, dict) else None


def record_placements(mgr, all_wls, clusters):
    """실행 중인 잡의 실제 배치(EKS·노드)를 관리 클러스터 Workload에 남긴다 (GPU-268).
    조건이 안 맞으면(Pod 일부 죽음·스케줄 전·워커 조회 실패) 쓰지 않고, 지우지도 않는다 -> 장애 직전 배치가 남는다.
    배치(jobset·generation·cluster·nodes)가 바뀔 때만 쓴다. 같은 내용이면 관측 시각도 다시 쓰지 않는다 (GPU-287:
    매번 patch하면 Kueue MultiKueue admitted Event가 다시 난다). 실패는 그 잡만 건너뛴다 (지명에 영향 없음)"""
    by_name = {c.name: c for c in clusters if c.active and c.observed_at}
    for wl in all_wls:
        c = by_name.get((wl.get("status") or {}).get("clusterName"))
        if c is None:
            continue
        rec = placement_of(wl, c)
        if rec is None:
            continue
        old = old_placement(wl)
        if old is not None:
            if all(old.get(k) == rec[k] for k in rec if k != "observed_at"):
                continue
            # 리더가 바뀐 직후 등 기존 기록보다 오래되거나 같은 관측으로는 덮지 않는다
            if rec["observed_at"] <= (old.get("observed_at") if type(old.get("observed_at")) is int else 0):
                continue
        try:
            set_placement(mgr, wl, rec)
        except Exception as e:  # noqa: BLE001
            log.warning("%s: 배치 기록 못 씀: %s", wl["metadata"]["name"], e)
            continue
        log.info("%s: 배치 기록 %s %s (세대 %d)", wl["metadata"]["name"], rec["cluster"], rec["nodes"],
                 rec["generation"])


def set_placement(mgr, wl, rec):
    kube.kueue(mgr).patch_namespaced_custom_object(
        K.KUEUE_GROUP, K.KUEUE_VERSION, wl["metadata"]["namespace"], "workloads", wl["metadata"]["name"],
        {"metadata": {"annotations": {K.ANN_PLACEMENT: json.dumps(rec, separators=(",", ":"))}}})


def waiting(wl) -> bool:
    st = wl.get("status") or {}
    return (kube.is_true(wl, "QuotaReserved") and not st.get("clusterName")
            and not wl["metadata"].get("deletionTimestamp")   # 지워지는 중 (재배치 실행기가 옛 잡을 내리는 중일 수 있음)
            and not kube.is_true(wl, "Finished") and wl["spec"].get("active", True))


_tracer = None   # main에서 만든다. None이면 추적 안 함 (GPU-324)


def trace(name, wl, ann, begin_ns, **values):
    """잡 JobSet 주석의 traceparent를 부모로 span 하나. 문맥이 없거나 추적이 꺼져 있으면 아무것도 안 함.
    속성은 허용 목록만: event_id(recovery-id)·job(JobSet 이름)·cluster 등 호출한 쪽이 넘긴 짧은 값"""
    if _tracer is None:
        return
    try:
        parent = _tracer.parent(ann.get(K.ANN_TRACEPARENT))
        if not parent:
            return
        end = time.time_ns()
        attrs = {"event_id": ann.get(K.ANN_RECOVERY_ID), "job": kube.workload_owner(wl)[1],
                 "gpus": sum(kube.workload_pods(wl)), **values}
        _tracer.emit(name, parent, begin_ns or end, end, attrs)
    except Exception:  # noqa: BLE001  추적이 지명을 막지 않게
        pass


def nominated_ns(meta_ann):
    """앞 지명 시각 (나노초). 모르면 None"""
    try:
        return int(meta_ann.get(K.ANN_NOMINATED_AT) or 0) * 10**9 or None
    except (TypeError, ValueError):
        return None


def quota_ns(wl):
    """관리 클러스터 쿼터를 받은 시각 (나노초). 모르면 None"""
    return otlp.rfc3339_ns((kube.cond(wl, "QuotaReserved") or {}).get("lastTransitionTime"))


def is_recovery(wl) -> bool:
    ref = wl["spec"].get("priorityClassRef") or {}
    return ref.get("name") == K.PRIORITY_RECOVERY or (wl["spec"].get("priority") or 0) >= K.RECOVERY_PRIORITY_VALUE


def csv(s):
    return {x.strip() for x in (s or "").split(",") if x.strip()}


def relocation_holds(mgr, all_wls, clusters=None) -> dict:
    """진행 중인 재배치가 지켜야 할 자리: {재제출 JobSet 이름: (원래 클러스터, GPU 수)}. 먼저 격리한(접수 전이면 만든) 순.
    옛 실행이 아직 돌고 있으면 relocator가 접수·격리하기 전, 요청이 생긴 때부터 지킨다 (GPU-415, 아래 _started_hold).
    뒤에 실패로 끝난 잡의 자리(failed_holds)를 붙인다: 복구 요청이 접수되기 전 구간.
    요청 status는 재배치 실행기만 쓴다 (admission-policy.yaml). 조회가 안 되면 지키기 없이 계속한다"""
    try:
        rrs = kube.kueue(mgr).list_namespaced_custom_object(K.RR_GROUP, K.RR_VERSION, K.NAMESPACE, K.RR_PLURAL)["items"]
    except Exception as e:  # noqa: BLE001  CRD 없음·권한 없음·끊김
        log.warning("재배치 요청 조회 실패 -> 이번 루프는 재배치 자리 지키기 없음: %s", e)
        return {}
    failed = failed_holds(all_wls, rrs, mgr, clusters)
    placed = {kube.workload_owner(w)[1] for w in all_wls
              if (w.get("status") or {}).get("clusterName") or (w.get("status") or {}).get("nominatedClusterNames")}
    running = {kube.workload_owner(w)[1] for w in all_wls
               if not kube.is_true(w, "Finished") and not w["metadata"].get("deletionTimestamp")}
    out, held = {}, {}   # held: 클러스터 -> 앞 재배치들이 지킨 GPU 합
    by_name = {c.name: c for c in clusters or []}
    new_sizes = {kube.workload_owner(w)[1]: sum(kube.workload_pods(w)) for w in all_wls}
    for rr in sorted(rrs, key=lambda r: (r.get("status") or {}).get("isolatedAt")
                     or (r.get("metadata") or {}).get("creationTimestamp") or ""):
        st, spec = rr.get("status") or {}, rr.get("spec") or {}
        if st.get("phase") in RR_ENDED or spec.get("action") not in IN_PLACE:   # 취소된 요청도 끝난 것: 새 잡이 오지 않는다
            continue
        old_size = None
        if st.get("stoppedAt") or st.get("isolatedAt"):
            src, job_id, gen = st.get("sourceCluster"), st.get("jobId"), st.get("toGeneration")
            since_at = st.get("stoppedAt") or st.get("isolatedAt")
        else:
            started = _started_hold(rr, failed, running)
            if not started:
                continue
            src, job_id, gen, since_at, old = started
            old_size = new_sizes.get(old)
        if not (src and job_id and gen and since_at) or kube.since(since_at) > RELOCATION_HOLD_SECONDS:
            continue
        new = R.jobset_name(job_id, int(gen))
        if new in placed:   # 새 잡이 지명·입장했으면 그 자리는 이미 계산에 들어가 있음
            continue
        gpus = new_sizes.get(new) or st.get("gpus") or old_size or MAX_JOB_GPUS
        # 제출본이 생긴 뒤에는 부족한 원래 워커를 막지 않는다. 옛 실행 종료 전의 자리 보호는 유지한다.
        if new in new_sizes and src in by_name and by_name[src].free_for(True) - held.get(src, 0) < gpus:
            continue
        out[new] = (src, gpus)
        held[src] = held.get(src, 0) + gpus
    out.update(failed)
    return out


def _started_hold(rr, failed, running):
    """relocator가 아직 격리하지 않은 요청을 지금부터 지킬지: (원래 클러스터, 잡 ID, 새 세대, 지키기 시작 시각, 옛 JobSet) 또는 None.
    옛 실행이 아직 돌 때만 지킨다 (스트래글러 이전처럼 멈추기 전에 요청이 오는 경우, GPU-415).
    복구 컨트롤러가 디스패처에 자리를 확인한 뒤 요청을 만들므로, 그때부터 지켜야 확인한 빈자리를 학습 잡이 먼저 가져가지 않는다.
    이미 실패로 끝난 잡은 failed_holds가 옛 이름으로 지키므로 여기서 또 지키지 않는다 (같은 자리를 두 번 빼지 않게).
    값은 복구 컨트롤러가 만들 때 정한 spec에서 읽는다 (status는 relocator가 접수할 때 쓴다)"""
    spec, meta = rr.get("spec") or {}, rr.get("metadata") or {}
    old = (spec.get("jobRef") or "").rpartition("/")[2]
    if not old or old in failed or old not in running:
        return None
    job_id = R.parse_name(old)[0]
    gen = spec.get("toGeneration")
    if not job_id or type(gen) is not int:
        return None
    return spec.get("sourceCluster"), job_id, gen, meta.get("creationTimestamp"), old


_failed_hold_logged = set()   # 지키기 시작을 한 번만 남기려고 (루프마다 반복 방지)
_rejected = set()   # 복구 거절 표시를 확인한 JobSet UID. 표시는 그 세대에서 지워지지 않으므로 다시 조회하지 않는다
_reject_warned = set()   # 거절 표시 조회 실패를 남긴 JobSet UID (루프마다 반복 방지)


def recovery_rejected(mgr, wl) -> bool:
    """복구 컨트롤러가 이 실행의 복구를 거절했다고 관리 JobSet에 남겼는가 (GPU-380 계약).
    Workload가 가리키는 바로 그 JobSet(UID)이고 표시의 세대가 이름의 세대와 같을 때만 믿는다.
    조회가 안 되거나 하나라도 안 맞으면 모르는 것으로 본다 -> 자리를 계속 지킨다 (지금까지와 같은 동작)"""
    ref = next((o for o in wl["metadata"].get("ownerReferences") or [] if o.get("kind") == "JobSet"), None)
    if not ref or not ref.get("uid"):
        return False
    if ref["uid"] in _rejected:
        return True
    name = ref["name"]
    gen = R.parse_name(name)[1]
    if not gen:
        return False
    try:
        meta = kube.kueue(mgr).get_namespaced_custom_object(
            K.JOBSET_GROUP, K.JOBSET_VERSION, wl["metadata"]["namespace"], "jobsets", name)["metadata"]
    except Exception as e:  # noqa: BLE001  권한 없음·끊김. JobSet이 이미 없으면(404) 남길 것도 없다
        if getattr(e, "status", None) != 404 and ref["uid"] not in _reject_warned:
            _reject_warned.add(ref["uid"])
            log.warning("%s: 복구 거절 표시 조회 실패 -> 거절 여부를 모른 채 자리를 지킴: %s", name, e)
        return False
    ann = meta.get("annotations") or {}
    if not (meta.get("uid") == ref["uid"] and ann.get(K.ANN_RECOVERY_STATE) == K.RECOVERY_REJECTED
            and ann.get(K.ANN_RECOVERY_GENERATION) == str(gen)):
        return False
    _rejected.add(ref["uid"])
    log.info("%s: 복구 거절됨 (사건 %s, 사유 %s) -> 실패한 자리를 지키지 않음", name,
             ann.get(K.ANN_RECOVERY_EVENT_ID) or "-", (ann.get(K.ANN_RECOVERY_REASON) or "-")[:120])
    return True


def failed_holds(all_wls, rrs, mgr=None, clusters=None) -> dict:
    """실패로 끝난 잡이 돌던 자리: {끝난 JobSet 이름: (돌던 클러스터, GPU 수)}. 먼저 끝난 순.
    그 잡의 복구 요청이 접수됐으면 재배치 자리 지키기가 이어받고, 끝났거나 다른 곳으로 보내는 요청이면 지킬 자리가 아니다.
    요청이 생겼지만 아직 접수 전이면 FAILED_HOLD_SECONDS가 지나도 계속 지킨다 (접수 직전에 풀려 자리를 내주지 않게).
    요청이 없는 동안 그 JobSet에 복구 거절 표시가 붙으면 바로 푼다: 복구가 오지 않으니 기다릴 이유가 없다 (GPU-380).
    요청이 이미 있으면 표시보다 요청을 따른다.
    같은 잡의 다른 세대가 이미 있으면 그 잡이 직접 자리를 찾는다 (지키면 자기 새 세대를 막는다).
    사용자 중단은 JobSet이 지워져 Workload가 없고, 정상 완료는 reason이 Succeeded다.
    관리 쪽에 실패가 찍히기 전이라도 워커에서 이미 끝났으면 그 루프부터 지킨다 (worker_ended_at)"""
    if not FAILED_HOLD:
        return {}
    by_name = {c.name: c for c in clusters or []}
    handled, requested = set(), set()   # requested: 요청은 생겼고 relocator가 아직 접수하지 않음 -> 복구가 올 것이 확실
    for rr in rrs:
        st, spec = rr.get("status") or {}, rr.get("spec") or {}
        ref = (spec.get("jobRef") or "").rpartition("/")[2]
        if (st.get("phase") in RR_ENDED or spec.get("action") not in IN_PLACE
                or st.get("stoppedAt") or st.get("isolatedAt")):
            handled.add(ref)
        else:
            requested.add(ref)
    alive = {}   # 잡 ID -> 관리 쪽에서 끝나지 않은 Workload (namespace, 이름)들
    for w in all_wls:
        if not kube.is_true(w, "Finished") and not w["metadata"].get("deletionTimestamp"):
            job = R.parse_name(kube.workload_owner(w)[1] or "")[0]
            alive.setdefault(job, set()).add((w["metadata"].get("namespace"), w["metadata"].get("name")))
    found, checked, gone = [], set(), set()   # checked: 이번 루프에 거절 표시를 본 JobSet UID, gone: 워커에서 사라진 Workload
    on_worker = set()   # 관리 쪽 반영 전에 워커에서 끝남을 본 JobSet
    for w in all_wls:
        c = kube.cond(w, "Finished") or {}
        kind, name = kube.workload_owner(w)
        cluster = (w.get("status") or {}).get("clusterName")
        if kind != "JobSet" or not cluster or w["metadata"].get("deletionTimestamp") or name in handled:
            continue
        if c.get("status") == "True":
            at = c.get("lastTransitionTime") if c.get("reason") == "Failed" else None
        else:
            at = worker_ended_at(w, by_name.get(cluster), gone)
            if at:
                on_worker.add(name)
        if not at:
            continue
        job_id = R.parse_name(name)[0]
        limit = RELOCATION_HOLD_SECONDS if name in requested else FAILED_HOLD_SECONDS
        me = (w["metadata"].get("namespace"), w["metadata"].get("name"))   # 워커에서 끝난 잡은 관리 쪽에선 아직 자기가 살아 있다
        if kube.since(at) > limit or (job_id and alive.get(job_id, set()) - {me}):
            continue
        if name not in requested:   # 요청을 기다리는 구간에서만 본다 (잡 하나에 조회 한 번, 거절을 확인하면 그만 본다)
            checked.update(o["uid"] for o in w["metadata"].get("ownerReferences") or [] if o.get("uid"))
            if recovery_rejected(mgr, w):
                continue
        found.append((at, name, cluster, sum(kube.workload_pods(w)) or MAX_JOB_GPUS))
    out = {name: (cluster, gpus) for _, name, cluster, gpus in sorted(found)}
    for name in sorted(set(out) - _failed_hold_logged):
        log.info("%s: %s실패로 끝남 -> %s의 GPU %d장을 복구 요청 접수까지 지킴 (최대 %ds)", name,
                 "워커에서 (관리 쪽 반영 전) " if name in on_worker else "", *out[name], FAILED_HOLD_SECONDS)
    _failed_hold_logged.intersection_update(out)
    _failed_hold_logged.update(out)
    _rejected.intersection_update(checked)   # 지킬 구간이 끝난 잡은 잊는다
    _reject_warned.intersection_update(checked)
    for k in set(_worker_gone) - gone:   # 다시 보이거나 관리 쪽에도 끝난 Workload는 잊는다
        del _worker_gone[k]
    return out


_worker_gone = {}   # (클러스터, namespace, Workload 이름, UID) -> 관리 쪽은 실행 중인데 워커에 없는 것을 처음 본 시각


def worker_ended_at(wl, c, gone) -> str | None:
    """관리 쪽에서는 아직 c에서 실행 중인 Workload가 워커에서는 이미 실패로 끝났으면 그 시각 (GPU-354).
    워커에서 먼저 끝나고 MultiKueue가 관리 쪽에 옮기기까지 몇 초가 걸린다. 그 사이 워커의 쿼터·노드는 이미 비어 보여서,
    관리 쪽 실패만 보고 지키면 한 루프 늦게 걸리고 그 루프에 대기 잡이 자리를 가져간다 (12/8 17:00 실측).
    워커 Workload가 아예 없으면 이유를 모르므로 지키고, 처음 본 시각부터 잰다 (gone에 넣어 다음 루프로 넘긴다).
    정상 완료, 워커에서 아직 실행 중, 워커 Workload를 못 읽은 루프는 지키지 않는다 (지금까지와 같다)"""
    if c is None or not c.active or c.worker_seen is None:
        return None
    meta = wl["metadata"]
    key = (meta.get("namespace"), meta.get("name"))
    if key in c.worker_finished:
        reason, at = c.worker_finished[key]
        if reason != "Failed":
            return None
        if at:
            return at
    elif key in c.worker_seen:
        return None
    k = (c.name, *key, meta.get("uid"))
    gone.add(k)
    return _worker_gone.setdefault(k, kube.now_rfc3339())


def patch_nomination(mgr, wl, cluster, tried):
    co = kube.kueue(mgr)
    ns, name = wl["metadata"]["namespace"], wl["metadata"]["name"]
    co.patch_namespaced_custom_object(K.KUEUE_GROUP, K.KUEUE_VERSION, ns, "workloads", name, {
        "metadata": {"annotations": {K.ANN_NOMINATED_AT: str(int(time.time())), K.ANN_TRIED: ",".join(sorted(tried)),
                                     K.ANN_RESERVED: None}}})
    co.patch_namespaced_custom_object_status(K.KUEUE_GROUP, K.KUEUE_VERSION, ns, "workloads", name, {
        "status": {"nominatedClusterNames": [cluster]}})


def touch_nomination(mgr, wl, tried):
    """지명은 그대로 두고 지명 시각만 지금으로 (재지명 확인을 RENOMINATE_SECONDS 뒤로 미룸)"""
    kube.kueue(mgr).patch_namespaced_custom_object(
        K.KUEUE_GROUP, K.KUEUE_VERSION, wl["metadata"]["namespace"], "workloads", wl["metadata"]["name"],
        {"metadata": {"annotations": {K.ANN_NOMINATED_AT: str(int(time.time())), K.ANN_TRIED: ",".join(sorted(tried))}}})


def ack_fenced(mgr, clusters, started):
    """이번 루프에서 fenced로 본 클러스터에 '이 루프 시작 시각'을 남긴다 (GPU-125).
    루프는 시작할 때 라벨을 한 번 읽으므로, 라벨을 붙인 뒤 시작해서 끝까지 돈 루프가 있어야
    그 전에 옛 정보로 돌던 루프도 끝났다고 말할 수 있다. 실패해도 다음 루프에서 다시 쓴다"""
    for c in clusters:
        if not c.fenced:
            continue
        try:
            kube.kueue(mgr).patch_cluster_custom_object(
                K.KUEUE_GROUP, K.KUEUE_VERSION, "multikueueclusters", c.name,
                {"metadata": {"annotations": {K.ANN_FENCED_ACK: started}}})
        except Exception as e:  # noqa: BLE001
            log.warning("%s fenced-ack 못 씀: %s", c.name, e)


def worker_identity(c):
    """지금 연결된 워커의 식별값: 정해 둔 워커 ClusterQueue들의 UID. EKS를 다시 만들면 바뀐다.
    워커에 못 닿았거나 ClusterQueue가 하나라도 없으면 None"""
    if not c.active:
        return None
    ids = [c.queues.get(q) for q in UNFENCE_QUEUES]
    return ",".join(ids) if ids and all(ids) else None


def unfence_blockers(c):
    """eks_gate on-check 항목 중 디스패처가 워커 접속 권한(nodes·pods list, clusterqueues list)으로 보는 것.
    Active 연결·ClusterQueue는 worker_identity가 이미 확인한다. Deployment·LocalQueue·ConfigMap·relocator SA는
    디스패처 권한 밖이라 보지 않는다 (사람이 확인하려면 on-check)"""
    return [] if c.spare_total > 0 else ["예비 GPU 없음 (Ready 예비 taint 노드 또는 자리 표시 Pod)"]


def patch_fence(mgr, c, metadata):
    """읽은 때의 resourceVersion을 붙인다: 그 사이 relocator가 펜싱했으면 409로 실패하고 다음 루프에서 다시 본다"""
    body = dict(metadata)
    if c.meta.get("resourceVersion"):
        body["resourceVersion"] = c.meta["resourceVersion"]
    kube.kueue(mgr).patch_cluster_custom_object(
        K.KUEUE_GROUP, K.KUEUE_VERSION, "multikueueclusters", c.name, {"metadata": body})


def _wait_log(c, reason):
    """같은 이유의 대기 경고는 UNPLACED_LOG_SECONDS마다 한 번만"""
    last = _unfence_wait.get(c.name)
    if not last or last[0] != reason or time.time() - last[1] >= UNPLACED_LOG_SECONDS:
        _unfence_wait[c.name] = (reason, time.time())
        log.warning("%s: 자동 해제 대기 [%s]", c.name, reason)


def eks_off_ready(mgr, c, ann):
    """EKS OFF 표시의 해제 조건 (GPU-277). (충족, 대기 이유). 이유가 None이면 조용히 기다린다.
    펜싱 직후 워커가 아직 살아 있을 때 워커 식별값을 남기고, 같은 워커가 그대로면(OFF 전, 잠깐 끊김) 풀지 않는다"""
    now_id = worker_identity(c)
    if now_id is None:   # 꺼져 있거나 아직 준비 중. 다시 만들어질 때까지 기다린다
        return False, None
    seen = ann.get(K.ANN_FENCED_WORKER)
    if not seen:
        patch_fence(mgr, c, {"annotations": {K.ANN_FENCED_WORKER: now_id}})
        log.info("%s: EKS OFF 펜싱 확인 -> 지금 워커 식별값 기록 (다시 만들어지면 자동 해제)", c.name)
        return False, None
    if seen == now_id:
        return False, None
    blockers = unfence_blockers(c)
    return (False, "EKS 다시 만들어짐, " + ", ".join(blockers)) if blockers else (True, None)


def list_rrs(mgr):
    """재배치 요청 목록. 못 읽으면 None (relocator 펜싱은 풀지 않는다)"""
    try:
        return kube.kueue(mgr).list_namespaced_custom_object(
            K.RR_GROUP, K.RR_VERSION, K.NAMESPACE, K.RR_PLURAL, _request_timeout=kube.TIMEOUT)["items"]
    except Exception as e:  # noqa: BLE001
        log.warning("재배치 요청 조회 실패 -> relocator 펜싱 자동 해제 보류: %s", e)
        return None


def rr_stop_blockers(rr, cluster):
    """회차에 묶인 요청 하나가 이 클러스터의 옛 실행 종료를 확인받았는지. 못 받았으면 이유 목록.
    recovery-stop-recorded = 복구 컨트롤러가 그 요청의 옛 실행 종료를 검증해 펜싱 표에 OLD_RUN_STOPPED를 기록함.
    클러스터 전체 종료나 복구 완료를 뜻하지 않으므로, 종료 증거가 이 클러스터를 덮는지도 본다"""
    name = rr["metadata"]["name"]
    st = rr.get("status") or {}
    phase = st.get("phase") or "접수 전"
    if (rr["metadata"].get("annotations") or {}).get(K.ANN_STOP_RECORDED) != "true":
        return [f"{name} 옛 실행 종료 기록 없음 ({phase})"]
    if phase in ("Held", "WaitingForStop"):
        return [f"{name} {phase}"]
    ev = (st.get("recoveryProgress") or {}).get("oldRunStopEvidence") or {}
    clusters, checks = ev.get("clusters"), ev.get("checks")
    if not isinstance(clusters, list) or cluster not in clusters:
        return [f"{name} 종료 증거 clusters에 {cluster} 없음"]
    if not isinstance(checks, list) or not any(isinstance(x, dict) and x.get("cluster") == cluster for x in checks):
        return [f"{name} 종료 증거 checks에 {cluster} 없음"]
    return []


def relocator_blockers(c, ann, rrs):
    """relocator 표시의 해제 조건 (GPU-341). 막는 이유 목록 (비면 충족).
    - 이번 회차 요청 목록(relocator가 펜싱할 때 남김)의 요청이 전부 있고(같은 UID) 옛 실행 종료가 확인됨.
      요청이 지워졌거나 목록·조회가 틀리면 남은 요청이 없다고 보지 않고 막는다.
    - 목록에 없어도 이 클러스터를 비우는 끝나지 않은 요청이 있으면 막는다 (회차와 무관).
    - 워커: 연결, ClusterQueue 준비, 학습·예비를 합쳐 GPU 1장 이상, 옛 JobSet Pod 없음.
      GPU 대수는 워커가 잡을 받을 수 있는지만 본다. 스팟 용량이 모자라 예비나 학습 노드 한쪽이 늦게 떠도 풀고,
      몇 장을 보낼지는 배치할 때 빈 GPU로 정한다 (GPU-354).
      Pod 확인은 막는 데만 쓴다 (종료 증거로 쓰지 않음). Pod 목록을 못 읽었으면 막는다"""
    reqs = fence.parse_requests(ann.get(K.ANN_FENCED_REQUESTS))
    if not reqs:
        return ["펜싱한 요청 목록 " + ("형식 오류" if reqs is None else "없음")]
    if rrs is None:
        return ["재배치 요청 조회 실패"]
    out = []
    by_ref = {(r["metadata"].get("namespace"), r["metadata"]["name"]): r for r in rrs}
    listed, old_jobs = set(), set()
    for ns, name, uid in reqs:
        listed.add(uid)
        rr = by_ref.get((ns, name))
        if rr is None:
            out.append(f"{name} 요청 없음")
            continue
        if rr["metadata"].get("uid") != uid:
            out.append(f"{name} UID 다름 (다시 만든 요청)")
            continue
        job_ns, _, job = (rr.get("spec") or {}).get("jobRef", "").partition("/")
        old_jobs.add((job_ns, job))
        out += rr_stop_blockers(rr, c.name)
    for rr in rrs:
        meta, spec, st = rr["metadata"], rr.get("spec") or {}, rr.get("status") or {}
        if (meta.get("uid") not in listed and spec.get("action") == "evacuateCluster"
                and c.name in (spec.get("excludeClusters") or []) and st.get("phase") not in RR_ENDED
                and (meta.get("annotations") or {}).get(K.ANN_STOP_RECORDED) != "true"):
            out.append(f"{meta['name']} 이 클러스터를 비우는 중 ({st.get('phase') or '접수 전'})")
    if not c.active:
        return out + ["워커 연결 안 됨"]
    not_ready = [q for q in UNFENCE_QUEUES if not c.queues.get(q) or not c.queues_active.get(q)]
    if not_ready:
        out.append(f"ClusterQueue 준비 안 됨 {','.join(not_ready)}")
    if (c.node_total or 0) + c.spare_total < 1:
        out.append("GPU 없음 (학습·예비 모두 0장)")
    if c.pod_jobsets is None:
        out.append("워커 Pod 조회 안 됨")
    else:
        left = sorted(job for key in old_jobs if key in c.pod_jobsets for job in [key[1]])
        if left:
            out.append(f"옛 JobSet Pod 남음 {','.join(left)}")
    return out


def relocator_stable(c, ann, owners):
    """조건이 UNFENCE_STABLE_SECONDS 연속 맞았는지. 처음 맞은 때부터 메모리에서만 센다.
    요청 목록·워커·붙인 쪽이 바뀌거나 확인 사이가 벌어지면 처음부터 다시 센다"""
    now = time.time()
    key = (ann.get(K.ANN_FENCED_REQUESTS), worker_identity(c), fence.owners_value(owners))
    st = _unfence_stable.get(c.name)
    if not st or st["key"] != key or now - st["last"] > UNFENCE_STABLE_GAP:
        _unfence_stable[c.name] = {"since": now, "last": now, "key": key}
        log.info("%s: relocator 펜싱 해제 조건 충족 -> %ds 연속 확인 시작 (요청 %s)",
                 c.name, UNFENCE_STABLE_SECONDS, ann.get(K.ANN_FENCED_REQUESTS))
        return False
    st["last"] = now
    return now - st["since"] >= UNFENCE_STABLE_SECONDS


def auto_unfence(mgr, clusters):
    """펜싱 자동 해제. 붙인 쪽 표시에 적힌 쪽 모두의 조건이 맞을 때만 라벨과 표시를 지운다.

    - eks-off (GPU-277): eks_off_ready. AUTO_UNFENCE_ENABLED가 꺼져 있으면 사람이 푼다.
    - relocator (GPU-341): relocator_blockers가 비고 그 상태가 UNFENCE_STABLE_SECONDS 연속.
      AUTO_UNFENCE_RELOCATOR=dry-run이면 조건이 다 맞아도 로그만 남긴다, off면 보지 않는다.
    - 표시가 없거나 모르는 쪽이 있으면 건드리지 않는다.
    - 푸는 patch는 이번 루프에 읽은 resourceVersion을 붙인다: 확인하는 사이 새 요청이 펜싱했으면 409로 다음 루프에 다시 본다.
    - 푼 기록(devoops/last-auto-unfence)을 남기고 경고 로그를 낸다.
    - 사람이 라벨만 지웠으면 남은 표시를 지운다 (나중에 다른 쪽이 붙인 라벨을 자동 해제 대상으로 오해하지 않게)."""
    rrs, rrs_read = None, False
    for c in clusters:
        ann = c.meta.get("annotations") or {}
        owners = fence.owners(ann.get(K.ANN_FENCED_BY))
        try:
            if not c.fenced:
                _unfence_wait.pop(c.name, None)
                _unfence_stable.pop(c.name, None)
                stale = {k: None for k in K.FENCE_MARKS if ann.get(k)}
                if stale:
                    patch_fence(mgr, c, {"annotations": stale})
                    log.info("%s: 펜싱 라벨 없음 -> 남은 펜싱 표시 지움", c.name)
                continue
            if not owners or owners - {K.FENCED_BY_EKS_OFF, K.FENCED_BY_RELOCATOR}:
                _unfence_stable.pop(c.name, None)
                continue
            if K.FENCED_BY_EKS_OFF in owners:
                ready, why = eks_off_ready(mgr, c, ann) if AUTO_UNFENCE else (False, None)
                if not ready:
                    _unfence_stable.pop(c.name, None)
                    if why:
                        _wait_log(c, why)
                    continue
            if K.FENCED_BY_RELOCATOR in owners:
                if RELOCATOR_UNFENCE == "off":
                    continue
                if not rrs_read:
                    rrs, rrs_read = list_rrs(mgr), True
                blockers = relocator_blockers(c, ann, rrs)
                if blockers:
                    _unfence_stable.pop(c.name, None)
                    _wait_log(c, "relocator 펜싱: " + ", ".join(blockers))
                    continue
                if not relocator_stable(c, ann, owners):
                    continue
                if RELOCATOR_UNFENCE == "dry-run":
                    _wait_log(c, f"dry-run: relocator 펜싱 해제 조건 {UNFENCE_STABLE_SECONDS}s 연속 충족, 풀지 않음 "
                                 f"(AUTO_UNFENCE_RELOCATOR=on이면 해제)")
                    continue
            since = (_unfence_stable.get(c.name) or {}).get("since")
            record = {"at": kube.now_rfc3339(), "by": "dispatcher", "owners": sorted(owners),
                      "fencedAt": ann.get(K.ANN_FENCED_AT), "requests": ann.get(K.ANN_FENCED_REQUESTS),
                      "stableSince": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(since)) if since else None}
            patch_fence(mgr, c, {"labels": {K.LABEL_FENCED: None},
                                 "annotations": {**{k: None for k in K.FENCE_MARKS},
                                                 K.ANN_AUTO_UNFENCED: json.dumps(record, ensure_ascii=False)}})
            _unfence_wait.pop(c.name, None)
            _unfence_stable.pop(c.name, None)
            log.warning("%s: 펜싱 자동 해제 (붙인 쪽 %s, 요청 %s, 펜싱 %s, 조건 충족 %s부터)", c.name,
                        ",".join(sorted(owners)), record["requests"] or "-", record["fencedAt"] or "-",
                        record["stableSince"] or "-")
        except client.ApiException as e:
            _unfence_stable.pop(c.name, None)
            if e.status in (404, 409):
                log.info("%s: 펜싱 자동 해제 중 바뀜 (%s), 다음 루프에서 다시 봄", c.name, e.status)
            else:
                log.warning("%s: 펜싱 자동 해제 patch 실패: %s %s", c.name, e.status, e.reason)


def reconcile(mgr, workers):
    """한 바퀴. 끝까지 돌면 이번 루프가 본 클러스터 목록을 돌려준다 (fenced-ack용)"""
    all_wls = kube.list_workloads(mgr)
    try:
        quota_hold.reconcile(mgr, all_wls)
    except Exception:  # 추가 큐 권한·일시적인 조회 실패가 기존 워커 지명까지 막지 않게
        log.exception("쿼터 예약 실패, 다음 루프에서 재시도")
    clusters = cluster_state(mgr, workers)
    if AUTO_UNFENCE or RELOCATOR_UNFENCE != "off":
        try:   # 이번 루프는 읽은 펜싱 그대로 지명한다. 푼 클러스터는 다음 루프부터 쓴다
            auto_unfence(mgr, clusters)
        except Exception:  # noqa: BLE001  자동 해제 문제로 지명을 멈추지 않는다
            log.exception("펜싱 자동 해제 실패, 지명은 계속")
    if clusters and not any(c.active for c in clusters):
        log.warning("워커 %d개 전부 끊김 -> 지명 중단 (네트워크 쪽 장애일 수 있음)", len(clusters))
        return clusters
    by_name = {c.name: c for c in clusters}
    try:
        record_placements(mgr, all_wls, clusters)
    except Exception:  # noqa: BLE001  배치 기록 문제로 지명을 멈추지 않는다
        log.exception("배치 기록 실패, 지명은 계속")
    wls = [w for w in all_wls if waiting(w)]
    for gone in set(_unplaced) - {w["metadata"]["name"] for w in wls}:   # 더 안 기다리는 잡은 잊는다
        del _unplaced[gone]

    # 이미 지명했지만 관리 클러스터에서 입장이 확정되지 않은 것 = 곧 들어갈 몫. 미리 빼 둔다
    for wl in wls:
        for n in (wl["status"].get("nominatedClusterNames") or []):
            if n in by_name:
                deduct_nominated(by_name[n], wl)

    # 우선순위 높은 순, 같으면 먼저 온 순
    wls.sort(key=lambda w: (-(w["spec"].get("priority") or 0), w["metadata"]["creationTimestamp"]))

    # 찜한 워커 -> (찜한 잡이 복구 잡인지, 그 잡의 JobSet 이름). 앞 순서 잡의 찜만 뒤 잡을 막는다
    reserved = {}
    # 진행 중인 재배치의 원래 클러스터에서 재제출 잡이 쓸 GPU를 미리 빼 둔다: JobSet 이름 -> (클러스터, 뺀 내역)
    seats = {new: (c, by_name[c].place(gpus, True))
             for new, (c, gpus) in relocation_holds(mgr, all_wls, clusters).items() if c in by_name}
    training_reservations = {(w['metadata'].get('annotations') or {}).get(K.ANN_RESERVED): kube.workload_owner(w)[1]
                             for w in wls if not is_recovery(w)
                             and (w['metadata'].get('annotations') or {}).get(K.ANN_RESERVED)}
    for wl in wls:
        name = wl["metadata"]["name"]
        owner = kube.workload_owner(wl)[1]
        seat = seats.get(owner)
        try:
            dispatch_one(mgr, wl, clusters, by_name, reserved, training_reservations, seats)
        except Exception as e:  # noqa: BLE001  이 잡만 건너뛰고 뒤 잡은 계속 (한 잡이 계속 실패해도 전체가 안 멈춤)
            if isinstance(e, client.ApiException) and e.status == 404:
                log.info("%s: 보는 사이 사라짐 (404), 건너뜀", name)
            else:
                log.exception("%s: 이번 루프에서 건너뜀", name)
            if seat and owner not in seats:   # 지명하다 실패 -> 풀었던 자리를 다시 뺀다
                by_name[seat[0]].place(sum(seat[1][k] for k in ("recovery_free", "quota_free")), True)
            # 실패한 잡이 찜해 둔 워커는 이번 루프에도 지킨다
            pinned = (wl["metadata"].get("annotations") or {}).get(K.ANN_RESERVED)
            if pinned in by_name:
                reserved.setdefault(pinned, (is_recovery(wl), owner))
    return clusters


def deduct_nominated(c: Cluster, wl):
    """지명했지만 관리 클러스터에서 입장이 확정되지 않은 잡의 몫을 c에서 뺀다.
    워커가 먼저 쿼터를 예약하고, 몇 초 뒤에 관리 쪽 확정이 찍힌다. 그 사이에는 이 잡이 워커 예약량에도 들어 있어서
    전부 빼면 두 번 뺀다 (GPU-372: 3장 잡을 받은 워커가 -2장으로 보여, 다음 1장 잡이 빈 워커로 갔다).
    워커가 이미 예약한 잡은 쿼터를 다시 빼지 않고, 워커에 아직 안 보이는 Pod 수만큼 노드에서만 뺀다."""
    gpus, rec = sum(kube.workload_pods(wl)), is_recovery(wl)
    meta = wl["metadata"]
    if c.reserved is None or (meta["namespace"], meta["name"]) not in c.reserved:
        c.place(gpus, rec)
        return
    seen = c.jobset_gpus.get((meta["namespace"], kube.workload_owner(wl)[1]), 0)
    c.place_nodes(max(gpus - seen, 0), rec)


def capacity_note(clusters, rec) -> str:
    """워커별 남은 쿼터/노드. 지명 로그에 남겨서 왜 그 워커를 골랐는지 나중에 숫자로 확인한다 (GPU-372)"""
    return ", ".join(
        f"{c.name} " + ("끊김" if not c.active else "펜싱" if c.fenced else f"{c.quota_for(rec)}/{c.nodes_for(rec)}")
        for c in sorted(clusters, key=lambda c: c.name))


def set_reserved(mgr, wl, cluster):
    """찜한 워커를 Workload에 적는다 (None이면 지움). 리더가 바뀌어도 같은 워커를 이어서 지킨다"""
    kube.kueue(mgr).patch_namespaced_custom_object(
        K.KUEUE_GROUP, K.KUEUE_VERSION, wl["metadata"]["namespace"], "workloads", wl["metadata"]["name"],
        {"metadata": {"annotations": {K.ANN_RESERVED: cluster}}})


def quota_wait(wl) -> int:
    """관리 클러스터 쿼터를 받은 뒤 지난 초"""
    c = kube.cond(wl, "QuotaReserved") or {}
    return int(kube.since(c["lastTransitionTime"])) if c.get("lastTransitionTime") else 0


def submission_ready(mgr, wl, ann):
    """Read the manager RR/JobSet and require the controller's identity-bound ACK.

    API errors propagate: no nomination on an unavailable or incomplete read.
    Already running/admitted Workloads are not stopped by this gate.
    """
    rid = ann.get(K.ANN_RECOVERY_ID)
    if not rid:
        return False
    kind, name = kube.workload_owner(wl)
    if kind != 'JobSet':
        return False
    ns = wl['metadata']['namespace']
    co = kube.kueue(mgr)
    js = co.get_namespaced_custom_object(K.JOBSET_GROUP, K.JOBSET_VERSION, ns, 'jobsets', name,
                                        _request_timeout=kube.TIMEOUT)
    if (js.get('metadata', {}).get('annotations') or {}).get(K.ANN_RECOVERY_ID) != rid:
        return False
    request_name = ann.get(K.ANN_RECOVERY_REQUEST) or ('recovery-' + hashlib.sha256(rid.encode()).hexdigest()[:40])
    rr = co.get_namespaced_custom_object(K.RR_GROUP, K.RR_VERSION, ns, K.RR_PLURAL, request_name,
                                        _request_timeout=kube.TIMEOUT)
    owners = [ref for ref in wl['metadata'].get('ownerReferences', [])
              if ref.get('kind') == 'JobSet' and ref.get('name') == name]
    if len(owners) != 1 or not owners[0].get('uid'):
        return False
    return submission_ack.ready(js, rr, owner_uid=owners[0]['uid'])


def dispatch_one(mgr, wl, clusters, by_name, reserved, training_reservations=None, seats=None):
    training_reservations = training_reservations or {}
    name = wl["metadata"]["name"]
    ann = kube.owner_annotations(mgr, wl)   # 조회 실패 = 예외 -> 이 잡은 이번 루프에서 건너뜀 (exclude 없이 보내지 않게)
    unrecorded = (is_recovery(wl) or ann.get(K.ANN_RECOVERY_ID)) and not submission_ready(mgr, wl, ann)
    if unrecorded:
        warn_unplaced(wl, sum(kube.workload_pods(wl)), 'NEW_RUN_SUBMITTED DB 기록 ACK 대기', "지명 안 함")
        # 자리를 지킬 필요가 없으면 여기서 끝: 이미 지명한 몫은 계산에 들어가 있고, 오래 안 오는 ACK가 GPU를 묶지 않게 한다
        if wl["status"].get("nominatedClusterNames") or quota_wait(wl) > RELOCATION_HOLD_SECONDS:
            return
    if ann.get(K.ANN_MANUAL) == "true":
        return
    meta_ann = wl["metadata"].get("annotations") or {}
    tried = csv(meta_ann.get(K.ANN_TRIED))
    current = wl["status"].get("nominatedClusterNames") or []
    if current:
        at = int(meta_ann.get(K.ANN_NOMINATED_AT, "0"))
        if time.time() - at < RENOMINATE_SECONDS:
            return
        if ann.get(K.ANN_TARGET):
            # 갈 수 있는 곳이 하나뿐 -> 다시 지명할 곳이 없음. 시각만 갱신해서 다음 확인을 미룸
            log.warning("%s: %s에서 %ds 동안 입장 못 함 (target 고정이라 그대로 대기)", name, current, RENOMINATE_SECONDS)
            touch_nomination(mgr, wl, tried)
            return
        tried |= set(current)
        log.info("%s: %s에서 %ds 동안 입장 못 함 -> 다시 지명", name, current, RENOMINATE_SECONDS)
    gpus = sum(kube.workload_pods(wl))
    rec = is_recovery(wl)
    # 앞 순서 잡이 찜한 워커는 뺀다. 복구 잡은 학습 잡의 찜은 무시하고, 다른 복구 잡의 찜만 지킨다.
    owner = kube.workload_owner(wl)[1]
    # 재배치가 지켜 둔 자리는 그 재제출 잡 자신에게는 빈 자리다. 다른 잡이 그 클러스터를 찜했어도 들어간다
    home, used = (seats or {}).pop(owner, (None, None))
    if home:
        by_name[home].unplace(used)
    blocked = {c for c, (by_recovery, holder) in reserved.items()
               if (by_recovery or not rec) and holder != owner and c != home}
    exclude = csv(ann.get(K.ANN_EXCLUDE)) | blocked
    opts = dict(recovery=rec, target=ann.get(K.ANN_TARGET))
    preferred = ann.get(K.ANN_PREFERRED) if rec and ann.get(K.ANN_RECOVERY_ID) and not opts['target'] else None

    def pick_from(avoided):
        if preferred:
            source = choose(gpus, clusters, recovery=True, target=preferred, exclude=avoided)
            if source:
                return source
            # 같은 복구의 원래 자리 보호를 제외하고 학습 찜이 없는 곳부터 본다.
            training_holds = set(training_reservations) | {c for c, (by_recovery, _) in reserved.items() if not by_recovery}
            free = choose(gpus, clusters, recovery=True, exclude=avoided | training_holds)
            if free:
                return free
        return choose(gpus, clusters, exclude=avoided, **opts)
    # 못 들어갔던 곳은 빼고 고른다. 그래도 없으면 지금 곳만 빼고 예전 곳을 다시 시도
    pick = pick_from(exclude | tried)
    if pick is None and tried:
        pick = pick_from(exclude | set(current))
    if unrecorded:
        # 지명·찜은 적지 않고 이번 루프 계산에서만 자리를 뺀다: ACK를 기다리는 동안 뒤 학습 잡이 가져가지 않게 (GPU-350)
        hold = None if pick else reserve(gpus, clusters, exclude=exclude, pinned=meta_ann.get(K.ANN_RESERVED), **opts)
        if pick:
            by_name[pick].place(gpus, rec)
        elif hold:
            reserved[hold] = (rec, owner)
        return
    if pick is None or current == [pick]:
        if current:   # 다시 지명할 곳이 없음 -> 지금 지명 유지, 시각만 갱신 (매 루프 반복 방지)
            log.info("%s: 다른 워커도 자리 없음 -> %s 지명 유지", name, current)
            touch_nomination(mgr, wl, tried)
            return
        # 들어갈 워커 없음 -> 워커 하나를 찜해서 뒤 순서 학습 잡이 그 빈 칸을 메우지 못하게
        # 복구 잡도 평소 찜 규칙을 쓴다 (GPU-330). 원래 클러스터를 바로 찜하면 고장 노드가 여럿이라
        # 다시는 못 들어가는 곳이나 펜싱된 곳에서 끝없이 기다리고, 다른 곳은 작은 학습 잡이 메운다.
        # 원래 클러스터 우선은 위 pick_from이 매 루프 먼저 보므로 그대로다.
        pinned = meta_ann.get(K.ANN_RESERVED)
        hold = reserve(gpus, clusters, exclude=exclude, pinned=pinned, **opts)
        if hold:
            reserved[hold] = (rec, owner)
        if hold != pinned:
            set_reserved(mgr, wl, hold)
            trace("dispatcher.reserve", wl, ann, quota_ns(wl), **{"cluster": hold, "dispatcher.previous": pinned})
            if hold:
                c = by_name[hold]
                log.info("%s (GPU %d%s): 들어갈 워커 없음 -> %s 찜 (지금 빈 GPU %d, 쿼터 뒤 %ds)%s", name, gpus,
                         ", 복구" if rec else "", hold, max(c.free_for(rec), 0), quota_wait(wl),
                         f" [전에 찜: {pinned}]" if pinned else "")
            else:
                log.warning("%s (GPU %d): 찜할 워커도 없음 (펜싱·끊김·exclude·다른 잡의 찜), 대기", name, gpus)
        if hold is None and pinned is None:   # 찜이 막 풀린 루프는 위 경고가 이미 남김
            warn_unplaced(wl, gpus, unplaced_reason(clusters, gpus, rec, exclude, opts["target"]))
        elif hold is not None:
            _unplaced.pop(name, None)
        return
    patch_nomination(mgr, wl, pick, tried)
    _unplaced.pop(name, None)
    renominate = bool(current)
    since = nominated_ns(meta_ann) if renominate else quota_ns(wl)
    trace("dispatcher.nominate", wl, ann, since, **{"cluster": pick, "dispatcher.renominate": str(renominate).lower(),
                                                     "dispatcher.preferred": preferred})
    for cluster, (_, holder) in list(reserved.items()):
        if holder == owner:
            del reserved[cluster]
    if preferred and pick != preferred:
        log.info("%s: 원래 클러스터 %s 부족 -> %s로 복구 배치 (ADR-38)", name, preferred, pick)
    displaced = training_reservations.get(pick)
    if rec and pick in reserved and not reserved[pick][0]:
        displaced = reserved.pop(pick)[1]
    if rec and displaced:
        log.warning("%s: 복구 잡 %s가 학습 잡 %s의 %s 찜 사용", name, owner, displaced, pick)
    c = by_name[pick]
    seen = capacity_note(clusters, rec)   # 이 잡을 넣기 전 값
    c.place(gpus, rec)
    log.info("%s (GPU %d%s) -> %s  [남은 쿼터 학습 %d / 복구 %d, 쿼터 뒤 %ds, 고를 때 쿼터/노드: %s]", name, gpus,
             ", 복구" if rec else "", pick, c.quota_free, c.recovery_free, quota_wait(wl), seen)


def unplaced_reason(clusters, gpus, rec, exclude, target):
    """잡이 갈 수 있는 워커가 하나도 없는 이유를 워커마다 적는다 (예: "eks-a 펜싱, eks-b 펜싱")"""
    parts = []
    for c in sorted(clusters, key=lambda c: c.name):
        if target and c.name != target:
            continue
        if not c.active:
            why = "끊김"
        elif c.fenced:
            why = "펜싱"
        elif c.name in exclude:
            why = "exclude·다른 잡의 찜"
        elif not c.can_ever_fit(gpus, rec):
            why = "GPU 부족"
        else:
            why = f"빈 GPU {max(c.free_for(rec), 0)}"
        parts.append(f"{c.name} {why}")
    if target and not parts:
        parts.append(f"target {target} 없음")
    return ", ".join(parts) or "워커 없음"


def warn_unplaced(wl, gpus, reason, what="보낼 워커도 찜할 워커도 없음"):
    """지명도 찜도 못 한 잡 경고. 이유가 바뀌었거나 UNPLACED_LOG_SECONDS가 지났을 때만 남긴다.
    예전에는 이 경우 로그가 없어서 펜싱이 남은 워커 때문에 잡이 68분 멈춘 걸 알 수 없었다 (2026-11-20)"""
    name = wl["metadata"]["name"]
    last = _unplaced.get(name)
    now = time.time()
    if last and last[0] == reason and now - last[1] < UNPLACED_LOG_SECONDS:
        return
    _unplaced[name] = (reason, now)
    log.warning("%s (GPU %d, 쿼터 뒤 %ds): " + what + " -> 대기 [%s]", name, gpus, quota_wait(wl), reason)


def recovery_capacity(mgr, workers, payload):
    job_id, generation = payload.get('job_id'), payload.get('generation')
    cluster, node = payload.get('cluster'), payload.get('node')
    count = payload.get('gpu_count')
    if (not isinstance(job_id, str) or len(job_id) > 230
            or not re.fullmatch(r'[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?', job_id)
            or type(generation) is not int or not 1 <= generation <= 999999999
            or not isinstance(cluster, str) or not isinstance(node, str) or not node
            or type(count) is not int or not 1 <= count <= 4):
        raise ValueError('invalid recovery capacity request')
    namespace = os.getenv('RECOVERY_JOB_NAMESPACE', 'training')
    jobset = f'job-{job_id}-g{generation:04d}'
    workload = kube.workload_for_jobset(mgr, namespace, jobset)
    if ((workload or {}).get('status') or {}).get('clusterName') != cluster:
        raise ValueError('current workload placement could not be verified')
    apis = workers.get()
    worker = apis.get(cluster)
    if worker is None:
        raise RuntimeError('worker unavailable')
    co = kube.kueue(mgr)
    mkc = co.get_cluster_custom_object(
        K.KUEUE_GROUP, K.KUEUE_VERSION, 'multikueueclusters', cluster, _request_timeout=kube.TIMEOUT)
    if not usable(mkc):
        raise RuntimeError('worker unavailable')
    source = Cluster(cluster)
    fill_node_capacity(source, worker, excluded_node=node, released_job=(namespace, jobset))
    result = {'spare_free': source.spare_free, 'normal_free_after_stop': source.node_free}
    # 1) 원래 클러스터: 일반 + 예비로 잡 전체 수용. 예비가 0이어도 된다 (GPU-415): moveToSpare로 예비를 복구 잡이 쓰는 동안
    #    검사를 통과해 돌아온 노드는 일반 노드로 비어 있다. 일반 빈자리는 학습 잡도 쓸 수 있으므로
    #    복구 요청이 생긴 때부터 재배치 자리 지키기가 지킨다 (relocation_holds)
    if source.nodes_for(True) >= count:
        return {'available': True, 'cluster': cluster, **result}
    # 2) 원래 클러스터에 자리가 없으면 다른 워커 (ADR-38과 같은 기준: Active·펜싱 아님·exclude 아님).
    #    exclude 조회 실패는 예외 그대로 → 503 → 복구 컨트롤러 HOLD
    exclude = csv(kube.owner_annotations(mgr, workload).get(K.ANN_EXCLUDE))
    others = co.list_cluster_custom_object(
        K.KUEUE_GROUP, K.KUEUE_VERSION, 'multikueueclusters', _request_timeout=kube.TIMEOUT)['items']
    for other in sorted(others, key=lambda m: m['metadata']['name']):
        name = other['metadata']['name']
        api = apis.get(name)
        if name == cluster or name in exclude or api is None or not usable(other):
            continue
        c = Cluster(name)
        try:
            fill_node_capacity(c, api)
        except Exception as e:  # noqa: BLE001  이 워커만 후보에서 뺌
            log.warning('recovery capacity: %s 조회 실패: %s', name, e)
            continue
        if c.nodes_for(True) >= count:
            return {'available': True, 'cluster': name, **result}
    return {'available': False, 'cluster': None, **result}


def usable(mkc):
    return kube.is_true(mkc, 'Active') and (mkc['metadata'].get('labels') or {}).get(K.LABEL_FENCED) != 'true'


def start_capacity_server(port):
    # Separate API clients from the scheduling loop, which can update nominations.
    mgr = kube.manager_client()
    workers = kube.Workers(mgr)

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != '/v1/recovery-capacity':
                self.send_error(404)
                return
            self.connection.settimeout(5)
            try:
                length = int(self.headers.get('Content-Length', '0'))
                if not 0 < length <= 4096:
                    raise ValueError('invalid request length')
                payload = json.loads(self.rfile.read(length))
                if not isinstance(payload, dict):
                    raise ValueError('invalid request body')
                body = json.dumps(recovery_capacity(mgr, workers, payload)).encode()
            except ValueError:
                self.send_error(400)
                return
            except Exception:
                log.exception('recovery capacity unavailable')
                self.send_error(503)
                return
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = HTTPServer(('0.0.0.0', port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


def main():
    port = int(os.getenv('DISPATCHER_CAPACITY_PORT', '0'))
    if port:
        start_capacity_server(port)
    mgr = kube.manager_client()
    elector = leader.Elector(kube.manager_client(), "dispatcher")
    workers = kube.Workers(mgr)
    global _tracer
    try:
        _tracer = otlp.Exporter("dispatcher", log=log)
    except ValueError as e:   # 추적 설정이 틀려도 지명은 돌린다
        log.warning("추적 끔: %s", e)
    log.info("시작: interval=%ss renominate=%ss tracing=%s", INTERVAL, RENOMINATE_SECONDS,
             "on" if _tracer and _tracer.config["enabled"] else "off")
    log.info("펜싱 자동 해제: eks-off=%s relocator=%s stable=%ss queues=%s", AUTO_UNFENCE, RELOCATOR_UNFENCE,
             UNFENCE_STABLE_SECONDS, ",".join(UNFENCE_QUEUES))
    log.info("쿼터 예약: enabled=%s bypass_light=%d bypass_recovery=%d", quota_hold.ENABLED,
             quota_hold.LIGHT_N, quota_hold.RECOVERY_N)
    while True:
        if not elector.is_leader():
            _unfence_stable.clear()   # 다시 리더가 되면 해제 조건 연속 확인을 처음부터 (확인 안 된 공백을 세지 않음)
            time.sleep(1)
            continue
        started = kube.now_rfc3339()   # 라벨을 읽기 전 시각 (초 단위 버림 -> ack > T 비교가 안전한 쪽)
        try:
            clusters = reconcile(mgr, workers)
        except Exception:  # noqa: BLE001  루프가 중간에 끊기면 ack 안 남김
            log.exception("루프 실패")
        else:
            ack_fenced(mgr, clusters, started)
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
