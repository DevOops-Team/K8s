"""클러스터 펜싱 표시(MultiKueueCluster 주석) 읽고 쓰기 (GPU-277, GPU-341).

붙인 쪽(devoops/fenced-by)은 쉼표로 나열한 집합이다: "eks-off", "relocator", "eks-off,relocator".
겹쳐 펜싱하면 서로의 표시를 지우지 않고 더한다. 디스패처는 적힌 쪽 모두의 해제 조건이 맞을 때만 라벨을 지운다.
비어 있으면(표시 없는 라벨) 누가 붙였는지 모르므로 사람이 푼다.

relocator 펜싱 회차의 요청 목록(devoops/fenced-requests)은 "<네임스페이스>/<이름>:<UID>"를 쉼표로 잇는다.
라벨을 지울 때 같이 지우므로, 남아 있는 목록은 지금 회차에 이 클러스터를 펜싱한 요청만 담는다.
"""


def owners(value) -> set:
    """devoops/fenced-by 값 -> 붙인 쪽 집합"""
    return {x.strip() for x in (value or "").split(",") if x.strip()}


def owners_value(names) -> str | None:
    return ",".join(sorted(names)) or None


def parse_requests(value):
    """devoops/fenced-requests 값 -> [(네임스페이스, 이름, UID)]. 비었으면 [], 형식이 틀리면 None"""
    if not value:
        return []
    out = []
    for item in str(value).split(","):
        ref, sep, uid = item.strip().rpartition(":")
        ns, slash, name = ref.partition("/")
        if not (sep and slash and ns and name and uid and "/" not in name):
            return None
        out.append((ns, name, uid))
    return out


def requests_value(items) -> str:
    return ",".join(f"{ns}/{name}:{uid}" for ns, name, uid in items)
