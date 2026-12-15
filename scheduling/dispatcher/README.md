# 디스패처

관리 클러스터에서 쿼터를 받았지만(QuotaReserved) 아직 워커가 정해지지 않은 Workload를 어느 워커 EKS에 넣을지 정한다.
쿼터는 Kueue가 주고, 워커는 디스패처가 고른다. 워커는 MultiKueue Secret으로 접속해 읽기만 한다.
선점은 쓰지 않는다. 공통 동작과 공통 환경 변수는 [scheduling README](../README.md)에 있다.

## 지명 (빈 패킹)

- 워커별 남은 GPU는 쿼터와 빈 노드 중 작은 쪽이다. 펜싱됐거나 연결이 끊긴 워커, `devoops/exclude-clusters`에 든 워커는 뺀다. cordon·NotReady 노드도 뺀다.
  예비 노드(`devoops/spare`)는 복구 잡만 쓴다. 입장했지만 아직 노드를 못 잡은 GPU Pod도 사용 중으로 센다.
- 들어갈 수 있는 워커 중 넣고 나서 남는 GPU가 가장 적은 곳을 고른다. 복구 잡은 남는 GPU가 같으면 예비가 빈 곳을 먼저 고른다.
- `devoops/target-cluster`는 강제 지정이다. 복구 잡의 `devoops/recovery-source-cluster`는 원래 클러스터를 우선하라는 힌트다(ADR-38).
- 결과는 `status.nominatedClusterNames`에 쓴다. `RENOMINATE_SECONDS` 안에 입장하지 못하면 다른 곳으로 다시 지명한다.
- 복구 재제출본은 복구 컨트롤러의 두 번째 ACK(`devoops/recovery-submission-recorded`)를 확인한 뒤에만 지명한다.
- 워커가 전부 끊기면 아무것도 하지 않는다. 지명도 찜도 못 하면 이유를 `UNPLACED_LOG_SECONDS`마다 경고로 남긴다.
- `target-cluster`·`exclude-clusters`·`manual-dispatch` 주석은 relocator와 관리자만 바꿀 수 있다. Gitops의 `scheduling-dispatch-annotations` 정책이 막는다.

## 찜

쿼터는 받았지만 들어갈 워커가 없는 잡은 워커 하나를 찜한다(Workload 주석 `devoops/reserved-cluster`).

- 찜한 워커에는 뒤 순서 학습 잡을 보내지 않는다. 복구 잡은 학습 잡의 찜을 무시한다. 복구 잡의 찜은 학습 잡과 뒤 순서 복구 잡이 지킨다.
- 처음 고를 때는 지금 빈 GPU가 가장 많은 워커를 고른다. 한 번 찜하면 그 워커를 계속 쓴다. 펜싱·연결 끊김·exclude가 되거나 영영 못 들어가게 되면 다시 고른다.
- 워커 하나에는 찜 하나만 둔다(먼저 온 순서). 다른 워커에 먼저 자리가 나면 거기로 가고 찜을 지운다.

## 자리 지키기

선점이 없어서, 옛 잡을 내리고 새 잡을 넣는 사이에 풀린 자리를 대기 중인 학습 잡이 가져갈 수 있다. 그래서 재제출 잡이 쓸 GPU 수만큼만 빼 둔다.

- **재배치 중**: 같은 클러스터로 다시 띄우는 `restartInPlace`·`moveToSpare` 요청은 격리 단계를 지나면 자리를 지킨다.
  옛 실행이 아직 돌고 있는 경우(스트래글러 이전)는 요청이 생긴 때부터 지킨다. 새 잡이 지명되거나 `RELOCATION_HOLD_SECONDS`가 지나면 푼다.
  `evacuateCluster`·`stopAndRelease`는 대상이 아니다.
- **실패 직후**: 돌던 잡이 실패로 끝나면 복구 요청이 접수될 때까지 지킨다. 워커 Workload가 먼저 실패했거나 사라졌으면 그 루프부터 지킨다.
  요청이 오지 않으면 `FAILED_HOLD_SECONDS` 뒤에 푼다. JobSet에 `devoops/recovery-state=REJECTED`가 붙으면 바로 푼다.
  사용자 중단과 정상 완료는 지키지 않는다.

## 쿼터 예약 (ADR-41, [quota_hold.py](quota_hold.py))

지명보다 먼저 쿼터 단계의 굶주림을 막는다. 대상 대기 Workload에 `spec.active=false`와 `devoops/held-for`·`held-at` 주석을 남겨 차례를 미룬다.

- Light: 기다리는 잡보다 늦게 온 Light 잡이 `QUOTA_HOLD_BYPASS_LIGHT`번 먼저 쿼터를 받으면, 뒤 Light 대기 잡을 보류한다.
- 복구: 복구 몫이 모자라고 지금 빌릴 학습 몫도 없으면 바로 Heavy·Light 대기 잡을 보류한다.
- 한 번에 한 잡만 보호하고, 복구 잡이 우선이다. 쿼터를 받았거나 지명된 잡, 복구 잡, 수동 디스패치 잡, 원래 비활성이던 잡은 건드리지 않는다.
- patch에는 읽은 `resourceVersion`을 붙인다. 충돌(409)이 나면 다음 루프에 다시 판단한다. 보호 대상이 쿼터를 받거나 사라지거나 기능이 꺼지면 보류를 푼다.

## 복구 자리 조회 API

`DISPATCHER_CAPACITY_PORT`를 주면 `POST /v1/recovery-capacity`를 연다. 요청 값은 `job_id`, `generation`, `cluster`, `node`, `gpu_count`다.

- 원래 클러스터의 일반 노드와 예비 노드(의심 노드 제외)를 합쳐 잡 전체가 들어가면 통과한다. 예비가 0이어도 된다.
- 원래 클러스터가 모자라면 다른 워커를 이름순으로 본다.
- 이 조회는 예약이 아니다. 잘못된 요청은 400, 조회할 수 없으면 503을 돌려준다.

## 펜싱 확인과 자동 해제

- **fenced ACK**: 루프를 끝까지 돌면, 그 루프에서 펜싱된 것으로 본 MultiKueueCluster에 `devoops/fenced-ack=<루프 시작 시각>`을 남긴다.
  사용법은 [ops README](../ops/README.md)에 있다.
- **자동 해제**: 펜싱을 붙인 쪽 표시 `devoops/fenced-by`에 적힌 쪽의 조건이 모두 맞을 때만 라벨을 지운다. 표시가 없거나 모르는 값이면 사람이 푼다.
  - `eks-off`: 워커 ClusterQueue UID가 바뀌었고(EKS를 다시 만듦) 예비 GPU가 보일 때.
  - `relocator`: 이번 회차 요청이 전부 `devoops/recovery-stop-recorded=true`이고, 종료 증거가 이 클러스터를 덮고, 워커 연결·큐 Active·GPU 1장 이상·옛 Pod 없음이
    `AUTO_UNFENCE_STABLE_SECONDS` 동안 이어질 때.
  - 해제 patch에는 `resourceVersion`을 붙이고, 해제 기록은 `devoops/last-auto-unfence`에 남긴다.

## 배치 기록

실행 중인 잡의 Pod가 전부 Running이면 실제 EKS와 노드를 Workload 주석 `devoops/placement`에 남긴다. 배치가 바뀔 때만 쓴다.
형식은 [PLACEMENT.md](PLACEMENT.md)에 있다.

## 환경 변수

| 변수 | 기본 | 뜻 |
|---|---|---|
| `RENOMINATE_SECONDS` | 60 | 지명한 뒤 이 시간 안에 입장하지 못하면 다시 지명한다 |
| `UNPLACED_LOG_SECONDS` | 300 | 같은 이유의 대기 경고 간격 |
| `RELOCATION_HOLD_SECONDS` | 300 | 재배치 자리를 지키는 최대 시간 |
| `FAILED_HOLD_ENABLED` / `FAILED_HOLD_SECONDS` | true / 80 | 실패 직후 자리 지키기 사용 여부 / 최대 시간 |
| `QUOTA_HOLD_ENABLED` | true | 쿼터 예약. 끄면 디스패처가 남긴 보류부터 푼다 |
| `QUOTA_HOLD_BYPASS_LIGHT` / `QUOTA_HOLD_BYPASS_RECOVERY` | 3 / 0 | 먼저 쿼터를 받게 봐주는 서로 다른 Workload 수 |
| `AUTO_UNFENCE_ENABLED` | true | 펜싱 자동 해제 사용 여부 |
| `AUTO_UNFENCE_RELOCATOR` | on | relocator 펜싱 해제 방식: `on`, `dry-run`(판정만), `off` |
| `AUTO_UNFENCE_STABLE_SECONDS` | 100 | relocator 펜싱 해제 조건이 이어져야 하는 시간 |
| `AUTO_UNFENCE_QUEUES` | train-cq,recovery-cq | 자동 해제 때 Active인지 확인할 워커 ClusterQueue |
| `DISPATCHER_CAPACITY_PORT` | 0 | 복구 자리 조회 API 포트. 0이면 끈다(운영 값은 8081) |
| `RECOVERY_JOB_NAMESPACE` | training | 복구 자리 조회에서 JobSet을 찾을 네임스페이스 |
