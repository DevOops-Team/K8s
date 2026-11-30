"""제자리 재시작(restartInPlace + spec.nodes)은 옛 노드를 고정이 아니라 우선으로 쓴다 (GPU-312).

순서는 옛 노드 > 예비 노드 > 같은 클러스터 학습 노드 > 다른 클러스터.
옛 JobSet이 내려간 뒤 재제출 전 틈에 다른 잡이 옛 노드를 차지하는 상황을 만든다:
흉내 복구 컨트롤러의 OLD_RUN_STOPPED 확인을 잡아 두고(HOLD_ACK), 그 사이 nodeName으로 GPU Pod를 올린 뒤 확인을 붙인다.
"""
import pytest

from harness import cluster as C
from harness import recovery as R
from harness.env import K, WORKERS
from harness.jobs import submit
from harness.verdict import precondition

pytestmark = [pytest.mark.recovery, pytest.mark.doc("R7 restartInPlace 옛 노드 우선 · GPU-312")]
SRC = WORKERS[0]
WAIT = 180


def _start(kube, job_id):
    spare = R.spare_nodes(kube, SRC)
    precondition(len(spare) == 1, f"{SRC} 예비 노드가 1대가 아님 ({spare})")
    precondition(R.placeholder_phase(kube, SRC) is None, f"{SRC}에 자리 표시 Pod가 있음")
    submit(kube, job_id, 2, "queue-light", "30m", {K.ANN_TARGET: SRC})
    old = R.jsname(job_id)
    precondition(R.wait_placed(kube, old, 120) == SRC, f"{job_id}가 {SRC}에 안 들어감")
    precondition(R.wait_running(kube, SRC, old, 2) is not None, f"{job_id} Pod 2개가 Running 안 됨")
    old_nodes = R.running_nodes(kube, SRC, old)
    precondition(not set(old_nodes) & set(spare), f"옛 잡이 예비 노드에 있음 ({old_nodes})")
    return spare[0], old_nodes


def _restart(kube, check, info, job_id, rr_name, old_nodes, occupy, dst):
    """옛 실행 종료 확인 -> occupy 노드 점유 -> 재제출 확인. 반환: (RR status, 새 세대 이름)"""
    R.HOLD_ACK.add(rr_name)
    try:
        with R.DoubleRunWatch(kube, job_id) as dbl:
            new = R.relocate(kube, rr_name, f"evt-{rr_name}", "restartInPlace", job_id, reason="software",
                             source=SRC, old_nodes=old_nodes)
            precondition(R.wait_until_status(kube, rr_name, "stoppedAt", 120), "옛 실행 종료 확인까지 안 감")
            precondition(C.wait_until(lambda: not R.pods(kube, SRC, R.jsname(job_id)), 60) is not None, "옛 세대 Pod가 안 사라짐")
            for n in occupy:
                R.occupy(kube, SRC, n)
            R.HOLD_ACK.discard(rr_name)
            R.ack_stop(kube, rr_name)
            st = R.wait_rr(kube, rr_name, R.FINAL, WAIT)
            R.wait_running(kube, dst, new, 2, 90)
    finally:
        R.HOLD_ACK.discard(rr_name)
    info["RR"] = R.stage_summary(st)
    check.eq(f"RR {WAIT}s 안에 Done", st.get("phase"), "Done")
    check.eq("status.pinnedNodes = spec.nodes", st.get("pinnedNodes"), sorted(old_nodes))
    check.true("두 세대가 동시에 Running인 적 없음 (I1)", not dbl.overlaps, "; ".join(dbl.overlaps[:3]))
    js = R.jobset(kube, new)
    check.eq("재제출본 target-cluster 없음 (고정 아님)", (js["metadata"].get("annotations") or {}).get(K.ANN_TARGET), None)
    R.check_resubmission(check, kube, job_id, new, rr_name, f"evt-{rr_name}", preferred=SRC)
    return st, new


@pytest.fixture
def occupiers(kube):
    yield
    R.release_occupiers(kube)


def test_old_nodes_free(kube, check, info, occupiers):
    """옛 노드가 비어 있으면 학습·예비 노드가 남아도 옛 노드로 간다"""
    spare, old_nodes = _start(kube, "pin-free")
    _, new = _restart(kube, check, info, "pin-free", "rr-pin-free", old_nodes, [], SRC)
    nodes = R.running_nodes(kube, SRC, new)
    info["옛 노드 → 새 노드"] = f"{','.join(old_nodes)} → {','.join(nodes)}"
    check.eq("새 세대가 원래 클러스터", R.placed_on(kube, new), SRC)
    check.eq("새 Pod가 옛 노드 그대로", nodes, sorted(old_nodes))


def test_old_node_taken_goes_to_spare(kube, check, info, occupiers):
    """옛 노드 하나를 다른 Pod가 차지 -> 그 몫은 예비 노드로, 나머지는 남은 옛 노드로"""
    spare, old_nodes = _start(kube, "pin-spare")
    taken, kept = old_nodes[0], old_nodes[1]
    _, new = _restart(kube, check, info, "pin-spare", "rr-pin-spare", old_nodes, [taken], SRC)
    nodes = R.running_nodes(kube, SRC, new)
    info["새 노드"] = ",".join(nodes)
    check.eq("새 세대가 원래 클러스터", R.placed_on(kube, new), SRC)
    check.eq("새 Pod: 남은 옛 노드 + 예비 노드", nodes, sorted([kept, spare]))


def test_old_node_and_spare_taken_goes_to_training(kube, check, info, occupiers):
    """옛 노드 하나와 예비 노드를 다른 Pod가 차지 -> 그 몫은 같은 클러스터 학습 노드로"""
    spare, old_nodes = _start(kube, "pin-train")
    taken, kept = old_nodes[0], old_nodes[1]
    _, new = _restart(kube, check, info, "pin-train", "rr-pin-train", old_nodes, [taken, spare], SRC)
    nodes = R.running_nodes(kube, SRC, new)
    info["새 노드"] = ",".join(nodes)
    check.eq("새 세대가 원래 클러스터", R.placed_on(kube, new), SRC)
    check.eq("새 Pod 2개 Running", len(nodes), 2)
    check.true(f"남은 옛 노드 {kept}에 새 Pod", kept in nodes, ",".join(nodes))
    others = [n for n in nodes if n != kept]
    check.true("나머지 하나는 학습 노드 (점유된 옛 노드·예비 아님)",
               len(others) == 1 and others[0] in R.gpu_nodes(kube, SRC) and others[0] != taken, ",".join(nodes))


def test_source_full_goes_to_other_cluster(kube, check, info, occupiers):
    """원래 클러스터에 빈 GPU가 1장뿐 -> 디스패처가 다른 클러스터를 고른다"""
    precondition(len(WORKERS) >= 2, "워커 2개 이상 필요")
    dst = WORKERS[1]
    spare, old_nodes = _start(kube, "pin-cross")
    kept = old_nodes[1]
    fill = [n for n in R.gpu_nodes(kube, SRC) if n != kept] + [spare]
    st, new = _restart(kube, check, info, "pin-cross", "rr-pin-cross", old_nodes, fill, dst)
    info["이동"] = f"{SRC} → {R.placed_on(kube, new)}"
    check.eq("새 세대가 다른 클러스터", R.placed_on(kube, new), dst)
    check.eq("실제 배치 클러스터 기록", st.get("targetCluster"), dst)
    check.eq(f"{dst}에서 새 세대 Pod 2개 Running", len(R.running_nodes(kube, dst, new)), 2)
    check.eq(f"{SRC}에 새 세대 Pod 없음", len(R.pods(kube, SRC, new)), 0)
    check.true(f"{SRC} 펜싱 없음", not R.fenced(kube, SRC))
