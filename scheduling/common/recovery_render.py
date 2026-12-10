"""재제출 JobSet 만들기 — 순수 함수만 (쿠버네티스·AWS 없이 test_relocator.py로 확인).

원본은 백엔드가 최초 제출 때 저장한 jobset.json (S3 code/{job_id}/jobset.json, ADR-12).
바꾸는 값은 JobSet 템플릿 합의안 6절 목록뿐이고, 나머지는 한 글자도 같게 둔다.

| 경로                                             | 1세대 -> 2세대 |
| metadata.name · spec.network.subdomain            | job-{id}-g0001 -> job-{id}-g0002 |
| label queue-name / priority-class                 | queue-heavy·light / training -> queue-recovery / recovery |
| label devoops/generation (JobSet · Pod 템플릿)    | 1 -> 2 |
| annotation devoops/recovery-id                    | (없음) -> recovery-... |
| trainer args --master-addr                        | job-{id}-g0001-workers-0-0.job-{id}-g0001 -> ...g0002 |
| command·args·env 값 안의 Pod 주소 (getent 대기 줄 등) | job-{id}-g0001-{rj}-{i}-{j}.job-{id}-g0001 -> ...g0002 |
| env GENERATION (모든 컨테이너)                    | 1 -> 2 |
| 배치 힌트 어노테이션                              | recovery-source-cluster(원래 우선) · exclude-clusters |
| Pod 템플릿 tolerations                            | + devoops/spare=true:NoSchedule (예비 노드에 갈 수 있게, 11/10 정본) |
| Pod 템플릿 affinity (restartInPlace, 옛 노드 있음) | + preferred nodeAffinity kubernetes.io/hostname In [옛 노드] (가중치 100) |
| Pod 템플릿 affinity (모든 재제출)                 | + preferred nodeAffinity devoops/spare In [true] (가중치 50, 예비 선호) |

예비 노드 toleration을 Kueue ResourceFlavor가 아니라 여기서 넣는 이유: 4장 복구 잡이 학습 노드 3대 + 예비 1대에
걸쳐 뜨려면 학습 몫을 빌려야 하고(같은 flavor), flavor에 toleration을 두면 그 flavor를 쓰는 학습 잡도 예비에 간다.
학습 잡이 이 toleration을 달고 오는 것은 관리 클러스터 정책(admission-policy.yaml)이 막는다.

restartInPlace는 노드가 멀쩡하고 Pod만 죽은 경우라, 옛 세대가 쓰던 노드를 먼저 다시 쓴다 (제자리 재시작).
옛 노드 목록은 relocator가 넘긴다(pin_nodes). 고정(required)이 아니라 우선(preferred)이다:
옛 노드를 다른 잡이 먼저 차지했으면 예비 노드, 그다음 학습 노드로 간다. 원래 클러스터에 자리가 없으면
디스패처가 다른 클러스터를 고른다(recovery-source-cluster는 우선 힌트). 그 클러스터엔 옛 노드가 없으니 옛 노드 점수는 0이다.
예전 버전이 넣은 required hostname 고정은 다시 만들 때 지운다.

모든 재제출은 예비 노드를 학습 노드보다 먼저 쓴다(preferred nodeAffinity). 예비 노드는 taint 때문에 복구 잡만 쓸 수 있어서,
복구 잡이 학습 노드를 차지하면 예비가 놀고 학습 잡이 쓸 자리가 줄어든다(학습 쿼터는 학습 노드 기준이라 쿼터와 실제 자리도 어긋난다).
예비에 자리가 없으면 학습 노드로 간다.
예비 GPU를 자리 표시 Pod가 차지하고 있으면 스케줄러는 학습 노드에 자리가 없을 때만 그 Pod를 밀어낸다.
"""
import copy
import re

import keys as K

PREFER_SOURCE = {"restartInPlace", "moveToSpare"}
# 권한·설정 오류 HOLD (GPU-410): 옛 실행을 내려 GPU를 돌려주고, 복구 컨트롤러가 수정 뒤 첫 ACK를 줄 때까지 재제출하지 않는다.
# 노드·클러스터 문제가 아니라 격리하지 않고, 원래 클러스터도 선호하지 않는다
STOP_AND_RELEASE = "stopAndRelease"
ACTIONS = PREFER_SOURCE | {"evacuateCluster", STOP_AND_RELEASE}
SPARE_TOLERATION = {"key": K.TAINT_SPARE, "operator": "Equal", "value": "true", "effect": "NoSchedule"}
HOSTNAME = "kubernetes.io/hostname"
# 노드 선호 가중치: 옛 노드(restartInPlace) > 예비 노드 > 학습 노드(0). 예비 노드그룹에만 devoops/spare=true 라벨이 있다.
# 옛 노드가 예비 노드였으면 두 점수가 더해진다. preferred는 점수라 다른 스케줄러 점수와 합쳐진다(1~100 범위)
PREFER_OLD_WEIGHT = 100
PREFER_SPARE = {"weight": 50, "preference": {"matchExpressions": [
    {"key": K.TAINT_SPARE, "operator": "In", "values": ["true"]}]}}
_GEN_NAME = re.compile(r"^job-(?P<id>.+)-g(?P<gen>\d{4})$")


def jobset_name(job_id: str, gen: int) -> str:
    """job-{작업ID}-g{세대 4자리}. 같은 세대는 같은 이름 -> 중복 제출은 AlreadyExists"""
    return f"job-{job_id}-g{gen:04d}"


def parse_name(name: str):
    """job-{id}-g0002 -> ("id", 2). 형식이 아니면 (None, None)"""
    m = _GEN_NAME.match(name or "")
    return (m["id"], int(m["gen"])) if m else (None, None)


def placement_hints(action, src, old_exclude_csv, extra_exclude):
    """재제출 잡의 (target-cluster, exclude-clusters 목록)
    restartInPlace·moveToSpare는 별도 원래 클러스터 선호 힌트로 배치한다 (ADR-38)."""
    exclude = {c for c in (old_exclude_csv or "").split(",") if c} | set(extra_exclude or [])
    if action == "evacuateCluster" and src:
        exclude.add(src)
    return None, sorted(exclude)


def _pod_specs(js):
    for rj in (js.get("spec") or {}).get("replicatedJobs") or []:
        tmpl = ((rj.get("template") or {}).get("spec") or {}).get("template") or {}
        yield tmpl


def _pod_addresses(job_id):
    """옛 세대 Pod 주소 job-{id}-g{n}-{replicatedJob}-{i}-{j}.job-{id}-g{n} (뒤의 .ns.svc… 는 그대로 둔다).
    대기 줄(getent hosts …)처럼 --master-addr 밖에 박힌 주소도 이 형태면 새 세대로 바꾼다.
    로그 경로처럼 주소 형태가 아닌 옛 이름은 건드리지 않는다."""
    jid = re.escape(job_id)
    return re.compile(rf"(?<![\w.-])job-{jid}-g(\d{{4}})-([a-z0-9-]+-\d+-\d+)\.job-{jid}-g\1(?![\w-])")


def _new_addresses(addresses, name, value):
    return addresses.sub(lambda m: f"{name}-{m[2]}.{name}", value)


def _master_addresses(values, old_names, addresses, name):
    """--master-addr 값과 Pod 주소 형태만 새 이름으로 바꾸고, argv·셸 서식은 그대로 둔다."""
    option = re.compile(r"(?<![\w-])(--master-addr(?:=|\s+))([^\s;]+)")
    out = []
    previous = None
    for value in values:
        if previous == "--master-addr":
            updated = old_names.sub(name, value)
        else:
            updated = option.sub(lambda m: m[1] + old_names.sub(name, m[2]), value)
        out.append(_new_addresses(addresses, name, updated))
        previous = value
    return out


def _is_pin(expr):
    return expr.get("key") == HOSTNAME and expr.get("operator") == "In"


def _is_ours(term):
    """이 모듈이 넣는 preferred 항목인지: 옛 노드 선호(hostname In 하나) 또는 예비 선호(devoops/spare In [true] 하나).
    가중치는 보지 않는다 (이전 버전이 넣은 가중치 100 예비 선호도 지운다)"""
    exprs = (term.get("preference") or {}).get("matchExpressions") or []
    if len(exprs) != 1 or set(term.get("preference") or {}) - {"matchExpressions"}:
        return False
    e = exprs[0]
    return _is_pin(e) or e == PREFER_SPARE["preference"]["matchExpressions"][0]


def _set_node_preference(spec, nodes):
    """노드 선호를 다시 쓴다. 옛 노드(nodes) 가중치 100 > 예비 노드 50 > 나머지 학습 노드 0.
    - required nodeAffinity의 hostname In은 모두 뺀다 (예전 버전의 옛 노드 고정 정리). 다른 required 조건은 그대로.
    - preferred는 이 모듈이 넣은 항목만 지우고 다시 넣는다. 원래 있던 다른 preferred 항목은 그대로 앞에 둔다."""
    affinity = spec.get("affinity") or {}
    node = affinity.get("nodeAffinity") or {}
    required = node.get("requiredDuringSchedulingIgnoredDuringExecution") or {}
    terms = []
    for t in required.get("nodeSelectorTerms") or []:
        t = dict(t)
        exprs = [e for e in t.get("matchExpressions") or [] if not _is_pin(e)]
        if exprs:
            t["matchExpressions"] = exprs
        else:
            t.pop("matchExpressions", None)
        if t:
            terms.append(t)
    if terms:
        node["requiredDuringSchedulingIgnoredDuringExecution"] = {**required, "nodeSelectorTerms": terms}
    else:
        node.pop("requiredDuringSchedulingIgnoredDuringExecution", None)

    preferred = [p for p in node.get("preferredDuringSchedulingIgnoredDuringExecution") or [] if not _is_ours(p)]
    if nodes:
        preferred.append(prefer_nodes(nodes))
    preferred.append(copy.deepcopy(PREFER_SPARE))
    node["preferredDuringSchedulingIgnoredDuringExecution"] = preferred
    affinity["nodeAffinity"] = node
    spec["affinity"] = affinity


def prefer_nodes(nodes):
    """옛 노드 선호 항목 (hostname In [nodes], 가중치 PREFER_OLD_WEIGHT)"""
    return {"weight": PREFER_OLD_WEIGHT, "preference": {"matchExpressions": [
        {"key": HOSTNAME, "operator": "In", "values": sorted(nodes)}]}}


def render(orig: dict, job_id: str, gen: int, recovery_id: str, target, exclude, *, preferred=None,
           pin_nodes=None, traceparent=None) -> dict:
    """원본 jobset.json -> gen 세대 재제출본. orig는 바꾸지 않는다.
    traceparent: relocator 재제출 span을 부모로 하는 W3C 문맥. JobSet과 Pod template 주석 devoops/traceparent에 넣는다
    (디스패처·모니터링이 같은 trace에 이어 붙임, GPU-324). 없으면 원본에 있던 값도 지운다 (다른 trace에 잘못 붙지 않게)"""
    new = copy.deepcopy(orig)
    new.pop("status", None)
    meta = new.setdefault("metadata", {})
    for k in ("uid", "resourceVersion", "creationTimestamp", "generation", "managedFields", "selfLink"):
        meta.pop(k, None)
    name = jobset_name(job_id, gen)
    meta["name"] = name

    labels = meta.setdefault("labels", {})
    labels[K.LABEL_QUEUE] = K.RECOVERY_QUEUE
    labels[K.LABEL_PRIORITY] = K.PRIORITY_RECOVERY
    labels[K.LABEL_GENERATION] = str(gen)

    ann = meta.setdefault("annotations", {})
    # Never carry an ACK/request reference from an older execution/template.
    ann.pop(K.ANN_SUBMISSION_RECORDED, None)
    ann.pop(K.ANN_RECOVERY_REQUEST, None)
    ann[K.ANN_RECOVERY_ID] = recovery_id
    ann.pop(K.ANN_TRACEPARENT, None)
    if traceparent:
        ann[K.ANN_TRACEPARENT] = traceparent
    ann.pop(K.ANN_TARGET, None)
    ann.pop(K.ANN_PREFERRED, None)
    ann.pop(K.ANN_EXCLUDE, None)
    if target:
        ann[K.ANN_TARGET] = target
    if preferred:
        ann[K.ANN_PREFERRED] = preferred
    if exclude:
        ann[K.ANN_EXCLUDE] = ",".join(exclude)

    network = (new.get("spec") or {}).get("network")
    if network and "subdomain" in network:
        network["subdomain"] = name

    old_names = re.compile(rf"job-{re.escape(job_id)}-g\d{{4}}")
    addresses = _pod_addresses(job_id)
    for tmpl in _pod_specs(new):
        tmeta = tmpl.setdefault("metadata", {})
        tmeta.setdefault("labels", {})[K.LABEL_GENERATION] = str(gen)
        tann = tmeta.get("annotations") or {}
        tann.pop(K.ANN_TRACEPARENT, None)
        if traceparent:
            tann[K.ANN_TRACEPARENT] = traceparent
        if tann:
            tmeta["annotations"] = tann
        else:
            tmeta.pop("annotations", None)
        spec = tmpl.setdefault("spec", {})
        tols = spec.setdefault("tolerations", [])
        if not any(t.get("key") == K.TAINT_SPARE for t in tols):
            tols.append(dict(SPARE_TOLERATION))
        _set_node_preference(spec, pin_nodes)
        for ct in (spec.get("initContainers") or []) + (spec.get("containers") or []):
            for e in ct.get("env") or []:
                if e.get("name") == "GENERATION" and "value" in e:
                    e["value"] = str(gen)
                elif isinstance(e.get("value"), str):
                    e["value"] = _new_addresses(addresses, name, e["value"])
            command = ct.get("command") or []
            args = ct.get("args") or []
            values = _master_addresses(command + args, old_names, addresses, name)
            if command:
                ct["command"] = values[:len(command)]
            if args:
                ct["args"] = values[len(command):]
    return new

