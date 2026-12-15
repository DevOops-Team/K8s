# EKS OFF/ON 확인

Python 3.12와 `kubernetes==31.0.0`을 쓴다. 저장소 루트에서 실행한다.
접속할 kubeconfig context와 조회·patch 권한을 먼저 준비한다.

## OFF

1. Gitops 담당자가 예비 Pod Deployment replicas를 0으로 변경하고 Argo sync한다.
2. `eks_spare.py`로 rollout 반영과 실제 Pod 0개를 확인한다. 종료 중 Pod도 없어야 한다.
3. `eks_gate.py fence`로 펜싱하고 ACK와 남은 잡을 확인한다.
4. 두 명령이 모두 0이면 EKS를 내린다. 1이면 출력된 잡·RR을 정리하고 다시 확인한다.

```sh
python scheduling/ops/eks_spare.py eks-a off --worker-context <워커-context>
python scheduling/ops/eks_gate.py fence eks-a --manager-context <관리-context>
python scheduling/ops/eks_gate.py off-check eks-a --manager-context <관리-context>
```

`fence`는 UTC 기준 시각을 기록하고 라벨을 붙인 뒤, 그 시각보다 큰 ACK를 기다린다.
기본 대기는 60초이며 `--ack-timeout 120`으로 바꾼다. 실패해도 라벨은 유지한다.
OFF를 취소할 때는 `kubectl --context <관리-context> label multikueuecluster eks-a devoops/fenced-`로 지운다.
남은 펜싱 표시는 디스패처가 지운다.

`fence`는 라벨과 함께 `devoops/fenced-by`에 `eks-off`를 붙인다. 이미 relocator가 펜싱했으면 표시를 지우지 않고
`eks-off,relocator`로 더한다 (둘 다 조건이 맞아야 자동 해제). 표시 없는 라벨이 있으면 표시를 붙이지 않고 그대로 둔다.
이런 펜싱은 ON 때 자동으로 풀리지 않는다.
ACK를 받으면 디스패처가 지금 워커의 식별값(`devoops/fenced-worker-id`)을 남겼는지 출력한다.

## ON

IaC 담당자가 EKS를 다시 만든다. Gitops·Argo 담당자가 아래 인터페이스에 맞는 구성요소를 복원한다.
새 API 주소·CA·토큰에 맞게 Argo 클러스터 등록, 관리 클러스터의 MultiKueue 및 relocator 접속 Secret도 갱신한다.
Git에서 예비 Pod replicas를 1로 복원하고 Argo sync한 뒤 실행한다.

### 자동 해제 (GPU-277)

`fence`가 붙인 EKS OFF 펜싱은 디스패처가 스스로 푼다. 사람이 아래 `--unfence`를 빠뜨려도 잡이 막히지 않는다.

| 상황 | 디스패처 동작 |
|---|---|
| 펜싱 직후, 워커가 아직 켜져 있음 | 워커 ClusterQueue `train-cq`·`recovery-cq`의 UID를 `devoops/fenced-worker-id`에 기록 |
| 같은 워커 (OFF 전, 잠깐 끊겼다 돌아옴) | 펜싱 유지 |
| 워커가 꺼짐 (Active 아님·접속 실패·ClusterQueue 없음) | 기다림 |
| 다시 만든 워커 (UID가 바뀜), 예비 GPU 있음 | 라벨과 표시를 지움. 다음 루프부터 새 잡 지명·복구 용량 조회에 포함 |
| 다시 만든 워커인데 예비 GPU 없음 | 기다리면서 경고 로그 (5분마다) |
| `devoops/fenced-by`에 `relocator`도 있음 | relocator 쪽 조건(아래)까지 맞아야 지움 |
| 표시 없는 라벨, 모르는 값 | 건드리지 않음 (사람이 판단) |

EKS OFF 중에 relocator가 같은 클러스터를 펜싱하면 표시가 `eks-off,relocator`가 되어 두 조건이 다 맞아야 풀린다.
patch에는 읽을 때의 `resourceVersion`을 붙이므로, 디스패처가 읽은 뒤 relocator가 펜싱하면 해제가 실패하고 다음 루프에서 다시 본다.

relocator 펜싱(장애복구 `evacuateCluster`)의 조건은 [디스패처 README](../dispatcher/README.md#펜싱-확인과-자동-해제)에 있다.
요약: 이번 회차에 펜싱한 요청 전부 옛 실행 종료가 기록되고 이 클러스터를 덮는 종료 증거가 있음, 워커에 옛 JobSet Pod 없음,
연결·ClusterQueue 정상과 GPU 1장 이상(학습이든 예비든)이 100초 연속. `AUTO_UNFENCE_RELOCATOR=dry-run`이면 판정·로그만 남긴다.

디스패처가 보는 준비 항목은 MultiKueueCluster Active, 워커 접속, ClusterQueue 두 개, 예비 GPU다.
Deployment·LocalQueue·클러스터 이름 ConfigMap·relocator ServiceAccount는 디스패처 워커 권한 밖이라 보지 않는다.
이 항목까지 확인하려면 아래 `on-check`를 실행한다. `--unfence` 수동 경로는 그대로 쓸 수 있다.

디스패처 환경변수: `AUTO_UNFENCE_ENABLED`(기본 `true`, EKS OFF 표시. 끄면 표시만 남고 사람이 지운다),
`AUTO_UNFENCE_RELOCATOR`(기본 `on`, relocator 표시. `on`·`dry-run`·`off`),
`AUTO_UNFENCE_STABLE_SECONDS`(기본 `100`, relocator 조건 연속 시간), `AUTO_UNFENCE_QUEUES`(기본 `train-cq,recovery-cq`).

```sh
python scheduling/ops/eks_spare.py eks-a on --worker-context <워커-context>
python scheduling/ops/eks_gate.py on-check eks-a --manager-context <관리-context> --worker-context <워커-context> --unfence
```

컨트롤러·큐·클러스터 이름·예비·relocator ServiceAccount·Active 연결을 모두 확인한 뒤 라벨을 지운다.
ACK 어노테이션은 남긴다. 예비 확인을 생략하려면 `--no-spare`를 쓴다.

**라벨을 지우기 전까지 디스패처는 그 클러스터로 새 잡을 보내지 않는다.** 예전에는 EKS를 다시 만들고 허브에 등록해도
OFF 때 붙인 `devoops/fenced=true`가 남아서, 이 단계를 빠뜨리면 잡이 쿼터만 받고 지명되지 않았다 (2026-11-20 68분 대기, 11/25 재발).
지금은 위 자동 해제가 맡는다. 표시 없이 붙은 라벨(이 변경 전 `fence`, 손으로 붙인 라벨)은 여전히 이 단계가 필요하다.

### EKS (GPU-236)

EKS에는 예비 Pod가 없다. 예비는 `devoops/spare` taint가 붙은 관리형 예비 노드그룹이다 (ADR-2 · ADR-25).
그래서 `eks_spare.py on`은 건너뛰고, `on-check`는 다음 중 하나가 있으면 예비가 준비됐다고 본다.

- Running 예비 Pod (kind)
- cordon 안 된 Ready GPU 노드 중 `devoops/spare` taint가 있고 `devoops/faulty` taint가 없는 노드 (EKS)

이름이 kind와 다른 구성요소는 후보 중 하나만 있으면 된다.

| 확인 | kind | EKS |
|---|---|---|
| JobSet Deployment | `jobset-system/jobset-controller-manager` | `jobset-system/jobset-controller` (Helm) |
| relocator ServiceAccount | `platform/relocator` | `kueue-system/relocator` (IaC eks-hub-registration) |

EKS API는 온프레 VPN 안에서만 닿는다. 온프레에서 실행하거나 HTTP CONNECT 프록시를 거친다
(Python kubernetes 클라이언트는 kubeconfig `proxy-url`의 SOCKS를 쓰지 않는다).

```sh
python scheduling/ops/eks_gate.py --manager-context <관리-context> on-check eks-a --worker-context <eks-a-context> --unfence
```
context 기본값은 관리 `kind-manager`, 워커 `kind-<cluster>`다.
큐와 구성요소 이름이 EKS에서 달라지면 `eks_gate.py` 맨 위 상수를 바꾼다.

`eks_spare.py`는 조회만 한다. 기본 300초 동안 2초 간격으로 기다린다 (`--timeout`으로 변경).
ON은 replicas 1, 관측된 최신 generation, availableReplicas 1 이상, 종료 중이 아닌 Running·Ready Pod를 확인한다.
OFF는 replicas 0, 관측된 최신 generation, 실제 예비 Pod 0개를 확인한다.
Deployment를 삭제하는 방식은 통과시키지 않는다. Git에서 replicas를 바꾸는 방식을 쓴다.
두 상태 모두 클러스터 이름 ConfigMap으로 잘못된 context를 걸러낸다.

| 종료 코드 | 뜻 |
|---|---|
| 0 | 확인 통과 |
| 1 | 잡·RR이 남았거나 ON 준비 항목이 부족함 |
| 2 | 사용법 오류·접속/API 실패·ACK 또는 예비 Pod 대기 타임아웃 |

## Gitops·Argo 담당자에게 전달할 인터페이스

운영 매니페스트·Argo Application·CI workflow는 해당 담당자가 작성한다. 이 디렉터리의 도구는 설치나 sync를 하지 않는다.
Git revision 반영 여부와 Argo Synced·Healthy는 Argo 담당자가 확인한다. 도구는 Kubernetes의 실제 결과를 확인한다.

| 워커 리소스 | 확인 기준 |
|---|---|
| Kueue v0.20.8 | `kueue-system/kueue-controller-manager` Deployment availableReplicas ≥ 1 |
| JobSet v0.13.0 | `jobset-system/jobset-controller-manager`(kind) 또는 `jobset-controller`(EKS) Deployment availableReplicas ≥ 1 |
| ClusterQueue | `train-cq`, `recovery-cq` |
| LocalQueue | `training/queue-heavy`, `queue-light`, `queue-recovery` |
| 클러스터 이름 | `training/devoops-cluster-info` ConfigMap의 `CLUSTER_NAME=eks-a/b/c` |
| 예비 Pod (kind) | `training/spare-placeholder` Deployment, priorityClassName `spare-placeholder`, 라벨 `app=spare-placeholder`. EKS는 예비 노드그룹으로 대신 |
| 예비 용량 | 학습 노드와 분리한 예비 GPU 노드, `devoops/spare=true:NoSchedule` taint와 해당 toleration |
| relocator | `platform/relocator`(kind) · `kueue-system/relocator`(EKS) ServiceAccount, nodes get/list/patch만 (노드 cordon·taint). 옛 실행 종료 조회 권한은 복구 컨트롤러 쪽 `recovery-worker-stop` (GPU-303) |

MultiKueue가 JobSet을 복사할 수 있는 워커 접속 권한과 학습/복구 GPU 용량에 맞는 큐 quota도 구성한다.
예비 Pod는 GPU를 요청하고 낮은 우선순위로 복구 잡에 선점돼야 한다. 실제 EKS에는 KWOK 설정을 넣지 않는다.
ServiceAccount 존재 확인만으로 RBAC 전체와 토큰 유효성을 검증하지는 않는다. 권한과 접속 Secret은 배포 담당자가 검증한다.

관리 디스패처는 MultiKueueCluster get/list/patch 권한이 필요하다 (자동 해제도 같은 권한, 추가 없음).
relocator는 펜싱할 때 같은 patch에 `devoops/fenced-by`·`devoops/fenced-at`·`devoops/fenced-requests` 어노테이션을
함께 쓰고(get으로 읽은 뒤 resourceVersion을 붙여 patch), 디스패처는 풀 때 `devoops/last-auto-unfence`를 쓴다.
MultiKueueCluster patch를 라벨로만 제한하는 입장 정책이 있다면 이 어노테이션들을 허용해야 한다.
`devoops/fenced=true`를 본 루프가 끝나면 `devoops/fenced-ack`에 그 루프 시작 UTC 시각을 쓴다.
`fence`는 `ack > T`일 때만 통과시키고, ACK 이후 남은 Workload·RR을 다시 검사한다.
기존 ACK 구현을 사용하며, 루프 실패·patch 실패·펜싱된 클러스터 선택은 단위 테스트로 검증한다.

리더가 바뀌는 순간 옛 리더의 루프는 새 리더의 ACK로 덮이지 않는다.
그래서 `fence`는 ACK 뒤에도 `off-check`를 한 번 더 실행한다.
이 검사는 조회 시점의 상태다. OFF 절차 중에는 새 RR 생성 등 별도 운영 작업을 조율한다.

단위 테스트는 `scheduling/ops`에서 `../../.venv/Scripts/python -m unittest -v test_eks_gate.py test_eks_spare.py`로 실행한다.
실제 클러스터 ACK·배정 확인은 `scheduling/e2e/tests/recovery/test_14_fenced_ack.py`를 실행한다.
