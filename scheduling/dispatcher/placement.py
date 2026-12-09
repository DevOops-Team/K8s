"""디스패처의 판단 로직. 쿠버네티스 API를 부르지 않는 순수 함수만 둔다 (단위 테스트 대상).

노드당 GPU 1장, Pod당 GPU 1장 구성(학습 노드 4 + 예비 1, 잡 최대 4장)이라 노드 단위 배치는 따로 계산하지 않는다.
"들어가는 노드가 있나" = "스케줄 가능한 노드의 남은 GPU 수가 잡 GPU 수 이상인가".

찜(reserve): 쿼터는 받았는데 들어갈 워커가 없는 잡에게 워커 하나를 잡아 준다. 그 워커에는 뒤 순서 학습 잡을 안 보낸다.
관리 Kueue는 워커 3개 합계로 쿼터를 주므로, 4장 잡이 쿼터를 받아도 4장이 한 워커에 비어 있다는 보장이 없다.
찜이 없으면 작은 잡이 빈 칸을 계속 메워서 큰 잡이 쿼터만 쥔 채 끝없이 기다린다 (11/10 compare: 쿼터 뒤 142s).
"""
from dataclasses import dataclass, field


@dataclass
class Cluster:
    name: str
    active: bool = True          # MultiKueueCluster Active=True
    fenced: bool = False         # 펜싱 라벨
    quota_free: int = 0          # 워커 학습 CQ(빌려주는 쿼터): nominalQuota - 예약량
    recovery_free: int = 0       # 워커 복구 CQ(lendingLimit 0): 복구 잡만 쓸 수 있는 남은 쿼터
    node_free: int = 0           # 스케줄 가능한(cordon 아님, Ready) 일반 GPU 노드의 남은 GPU
    spare_free: int = 0          # 자리 표시 Pod가 잡고 있는 예비 GPU (복구 잡만 쓸 수 있음)
    quota_total: int | None = None      # 워커 학습 CQ nominalQuota 합 (None = 모름 -> 들어갈 수 있다고 봄)
    recovery_total: int | None = None   # 워커 복구 CQ nominalQuota 합
    node_total: int | None = None       # 스케줄 가능한 일반 GPU 노드의 GPU 합 (다 비었을 때 학습 잡이 쓸 수 있는 양)
    # 배치 기록용 (GPU-268): (namespace, JobSet 이름) -> Running GPU Pod가 올라간 노드 목록, 그 Pod 목록을 읽은 시각
    running: dict = field(default_factory=dict, repr=False)
    observed_at: int | None = None
    # EKS OFF 펜싱 자동 해제용 (GPU-277): MultiKueueCluster metadata, 워커 ClusterQueue 이름 -> UID, 예비 GPU 총량
    meta: dict = field(default_factory=dict, repr=False)
    queues: dict = field(default_factory=dict, repr=False)
    spare_total: int = 0
    # relocator 펜싱 자동 해제용 (GPU-341): 워커 ClusterQueue 이름 -> Active, 워커 Pod가 있는 (namespace, JobSet 이름).
    # pod_jobsets None = 이번 루프에 워커 Pod 목록을 못 읽음
    queues_active: dict = field(default_factory=dict, repr=False)
    pod_jobsets: set | None = field(default=None, repr=False)
    # 빈 패킹 계산용 (GPU-372)
    # reserved: 워커 Kueue가 이미 쿼터를 예약한 Workload (namespace, 이름) -> (워커 ClusterQueue, GPU 수). None = 못 읽음
    # jobset_gpus: (namespace, JobSet 이름) -> 워커에 보이는 GPU Pod 수 (노드를 아직 못 잡은 Pod 포함)
    # node_leaving·spare_leaving: 지워지는 중인 Pod가 잡고 있는 일반·예비 노드의 GPU. 곧 빈다
    reserved: dict | None = field(default=None, repr=False)
    jobset_gpus: dict = field(default_factory=dict, repr=False)
    node_leaving: int = 0
    spare_leaving: int = 0
    # 실패한 잡 자리 지키기용 (GPU-354): 워커에 있는 Workload (namespace, 이름) 전부,
    # 그중 끝난 것 -> (Finished reason, 끝난 시각). None = 이번 루프에 워커 Workload를 못 읽음
    worker_seen: set | None = field(default=None, repr=False)
    worker_finished: dict = field(default_factory=dict, repr=False)

    def nodes_for(self, recovery: bool) -> int:
        return self.node_free + (self.spare_free if recovery else 0)

    def quota_for(self, recovery: bool) -> int:
        # 학습 몫은 복구 잡에 빌려주지만, 복구 몫은 학습 잡에 안 빌려줌
        return self.quota_free + (self.recovery_free if recovery else 0)

    def free_for(self, recovery: bool) -> int:
        return min(self.quota_for(recovery), self.nodes_for(recovery))

    def packing_free(self, recovery: bool) -> int:
        """빈 패킹 순위에 쓰는 남은 자리: 쿼터와 노드 중 작은 쪽 (GPU-372).
        쿼터만 보면 격리·회수로 노드가 빠진 워커가 실제보다 비어 보인다.
        지워지는 중인 Pod의 자리는 빈 것으로 센다: 방금 중단된 잡의 쿼터는 바로 풀리는데 Pod는 몇 초 남아서,
        그대로 세면 그동안만 그 워커가 실제보다 차 보인다. 들어갈 수 있는지는 지금 빈 노드(nodes_for)로 따로 본다."""
        nodes = self.nodes_for(recovery) + self.node_leaving + (self.spare_leaving if recovery else 0)
        return min(self.quota_for(recovery), nodes)

    def can_ever_fit(self, gpus: int, recovery: bool) -> bool:
        """다른 잡이 다 빠지면 들어갈 수 있나. cordon으로 노드가 줄어 영영 못 들어가는 워커를 찜하지 않게"""
        if self.quota_total is not None:
            if self.quota_total + ((self.recovery_total or 0) if recovery else 0) < gpus:
                return False
        if self.node_total is not None:
            if self.node_total + (self.spare_free if recovery else 0) < gpus:
                return False
        return True

    def place(self, gpus: int, recovery: bool):
        """잡 하나가 이 클러스터에 들어갔다고 기록 (쿼터 + 노드). 같은 루프 안 이중 배정 방지.
        복구 잡은 복구 몫·예비 노드부터 쓰고 모자라면 학습 몫·일반 노드에서. 학습 잡은 예비를 건드리지 않는다.
        어디서 몇 장 뺐는지 돌려준다 (unplace로 되돌릴 때 씀)."""
        if recovery:
            own = min(gpus, max(self.recovery_free, 0))
            spare = min(gpus, max(self.spare_free, 0))
        else:
            own = spare = 0
        used = {"recovery_free": own, "quota_free": gpus - own, "spare_free": spare, "node_free": gpus - spare}
        for k, n in used.items():
            setattr(self, k, getattr(self, k) - n)
        return used

    def place_nodes(self, gpus: int, recovery: bool):
        """노드 자리만 뺀다. 쿼터가 이미 워커 예약량에 잡힌 잡의, 아직 Pod가 안 보이는 몫 (GPU-372)"""
        spare = min(gpus, max(self.spare_free, 0)) if recovery else 0
        self.spare_free -= spare
        self.node_free -= gpus - spare

    def unplace(self, used: dict):
        """place가 뺀 만큼 되돌린다"""
        for k, n in used.items():
            setattr(self, k, getattr(self, k) + n)


def eligible(c: Cluster, target=None, exclude=frozenset()) -> bool:
    if not c.active or c.fenced or c.name in exclude:
        return False
    return target is None or c.name == target


def choose(gpus: int, clusters: list, *, recovery=False, target=None, exclude=frozenset()):
    """빈 패킹: 들어가는 클러스터 중 넣고 나서 남는 GPU가 가장 적은 곳. 없으면 None.
    남는 GPU는 쿼터와 노드 중 작은 쪽으로 센다 (packing_free).
    남는 GPU가 같으면 복구 잡은 예비 GPU가 빈 곳을 먼저 고른다 (학습 노드를 덜 쓴다). 그래도 같으면 이름순.
    예비를 1순위로 두지 않는 이유: 빈 패킹을 깨면 빈자리가 클러스터마다 쪼개져 4장 학습 잡이 못 들어갈 수 있다."""
    best = None
    for c in clusters:
        if not eligible(c, target, exclude):
            continue
        if c.quota_for(recovery) < gpus or c.nodes_for(recovery) < gpus:
            continue
        no_spare = recovery and c.spare_free <= 0
        key = (c.packing_free(recovery) - gpus, no_spare, c.name)
        if best is None or key < best[0]:
            best = (key, c)
    return best[1].name if best else None


def reserve(gpus: int, clusters: list, *, recovery=False, target=None, exclude=frozenset(), pinned=None):
    """들어갈 워커가 없는 잡에게 찜해 줄 워커. 없으면 None.
    pinned(지난 루프에 찜한 곳)가 아직 쓸 수 있으면 그대로 둔다: 루프마다 옮기면 옛 워커의 빈 칸에 작은 잡이 다시 들어간다.
    새로 고를 땐 지금 빈 GPU가 가장 많은 곳 (같으면 이름순). 잡이 언제 끝날지는 모르므로 가장 빨리 비는 곳이라는 보장은 없다.
    exclude에는 앞 순서 잡이 이미 찜한 워커도 넣어서 부른다 (워커 하나에 찜 하나)."""
    ok = [c for c in clusters if eligible(c, target, exclude) and c.can_ever_fit(gpus, recovery)]
    if pinned and any(c.name == pinned for c in ok):
        return pinned
    if not ok:
        return None
    return min(ok, key=lambda c: (-c.free_for(recovery), c.name)).name
