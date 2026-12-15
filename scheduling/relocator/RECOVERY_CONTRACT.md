# relocator ↔ 복구 컨트롤러 계약 (ADR-50, GPU-272)

relocator는 EC2·S3·DynamoDB에 가지 않는다. 복구 정보는 복구 컨트롤러의 RelocationRequest(RR)를 통해 받고, 결과는 RR status뿐이다.
펜싱 표 기록과 원본 읽기·해시 대조는 복구 컨트롤러가 한다.

2026-11-26 사용자 확정: RR spec과 annotation을 함께 입력으로 쓴다. 생성 시 고정할 원본·세대·대상은 불변 spec,
생성 후 제어 신호·종료 증거는 복구 컨트롤러가 작성한 annotation으로 전달할 수 있다. spec-only로 제한하지 않는다.
전달 주체·현재 복구 신원·전체 종료 근거를 검증하고, relocator가 외부에서 판단 정보를 직접 수집하지 않는 경계를 지킨다.

## 1. 흐름

| 순서 | 주체 | 하는 일 |
| --- | --- | --- |
| 1 | 복구 컨트롤러 | 펜싱 표 세대 +1 → S3 원본 읽기·해시 대조 → RR 생성 (spec에 원본·새 세대·종료 마감) |
| 2 | relocator | 접수 → 격리(cordon·taint 또는 클러스터 펜싱) → 옛 잡 삭제 · 종료 확인 |
| 3 | relocator | `status.recoveryProgress` = `OLD_RUN_STOPPED` + 종료 증거 |
| 4 | 복구 컨트롤러 | 펜싱 표에 `OLD_RUN_STOPPED` 조건부 기록 → RR에 `devoops/recovery-stop-recorded: "true"` |
| 5 | relocator | 원본에서 6절 값만 바꿔 `job-{id}-g{새 세대 4자리}` 제출 → `status.recoveryProgress` = `NEW_RUN_SUBMITTED` + 새 JobSet 이름·UID |
| 6 | 복구 컨트롤러 | 펜싱 표에 `NEW_RUN_SUBMITTED`·`new_jobset_name`·`new_jobset_uid` 조건부 기록 |
| 7 | relocator | 새 잡 입장 확인 → `Done` |
| 언제든 | 복구 컨트롤러 | 권한 잃음·이미 끝난 복구 → RR에 `devoops/recovery-cancel: "<이유>"` → relocator가 만든 JobSet 철회 → `Cancelled`. 학습 중단·운영자 취소면 옛·새 JobSet 모두 정리(3절) |

relocator는 4번의 확인 주석이 붙기 전에는 새 세대를 내지 않는다(종료 기록 → 재제출 순서).

## 2. RR spec (복구 컨트롤러가 채움, 만든 뒤 변경 불가)

| 필드 | 형식 | 설명 |
| --- | --- | --- |
| `requestId` | string | 펜싱 표 `recovery_id` (기존) |
| `jobRef` | string | `training/job-{id}-g{옛 세대 4자리}` (기존) |
| `action` | enum | `restartInPlace` · `moveToSpare` · `evacuateCluster` (기존) · `stopAndRelease` (권한·설정 오류 HOLD, 아래 절) |
| `excludeNodes` | array string | moveToSpare: `sourceCluster`에서 cordon·taint할 노드 (기존). 격리할 때 노드 주석 `devoops/faulty-reason`(= `reason`)·`devoops/faulty-at`·`devoops/faulty-by`(= 이 요청)를 같이 남긴다. 먼저 격리한 요청의 기록은 덮어쓰지 않는다(GPU-341) |
| `excludeClusters` | array string | evacuateCluster: 펜싱할 클러스터, 재제출본도 피한다. evacuateCluster인데 비었으면 접수 단계 `Failed`. 없는 MultiKueueCluster면 격리 단계 `Failed`. 펜싱할 때 MultiKueueCluster에 이번 회차 기록(`devoops/fenced-at`, 이 요청을 더한 `devoops/fenced-requests`)을 남기고, 붙인 쪽 표시에 `relocator`를 더한다(GPU-341). 디스패처는 이 회차 요청 전부에 `devoops/recovery-stop-recorded`와 이 클러스터를 덮는 종료 증거가 있고 워커가 정상이면 펜싱을 푼다([디스패처 README](../dispatcher/README.md#펜싱-확인과-자동-해제)) |
| `reason` | string | 기존 그대로 |
| **`toGeneration`** | integer | 새 세대. 반드시 `jobRef` 옛 세대 + 1. 아니면 relocator가 `Failed` |
| **`stopDeadline`** | RFC3339(시간대 필수) 또는 epoch 초 | 옛 실행 종료 마감 = 펜싱 표 `stop_wait_deadline`. 지나면 `Held`. 없으면 RR 생성 + 15분 |
| **`jobSet`** | object | 해시를 대조한 원본 JobSet 전체 (`kind: JobSet`). 없으면 `Failed` |
| **`sourceCluster`** | string | 옛 세대가 돌던 클러스터 (모든 action). moveToSpare cordon 클러스터, restartInPlace·moveToSpare 원래 클러스터 우선 힌트. moveToSpare인데 `excludeNodes`가 있고 이 값이 없으면 접수 단계 `Failed`. status `sourceCluster`에 그대로 기록한다(디스패처 자리 지키기·EKS 끄기 검사가 읽음) |
| **`nodes`** | array `[{name, instanceId?}]` | 옛 세대가 쓰던 노드 (모든 action). restartInPlace면 재제출본이 이 노드·`sourceCluster`를 우선(preferred, 고정 아님 GPU-312): 옛 노드 > 예비 노드 > 학습 노드, 원래 클러스터에 자리가 없으면 다른 클러스터. 없으면 옛 노드 선호 없음(원래 클러스터 우선, 예비 노드 선호). 있는데 `sourceCluster` 없음·name 없음/중복이면 접수 단계 `Failed`. Pod 수보다 적어도 된다. `instanceId`는 relocator가 쓰지 않는다 |

relocator는 대상 클러스터·노드를 스스로 조회해서 정하지 않는다 (GPU-295). 관리 클러스터 Workload `status.clusterName`·
`nominatedClusterNames`는 옛 실행 종료 확인을 할 워커(`status.seenClusters`)를 모으는 데만 쓰고, 워커 Pod로 옛 노드를 찾아
`status.oldNodes`에 적던 일은 하지 않는다.

relocator는 원본의 `metadata.namespace`가 요청 네임스페이스와 다르거나 `devoops/job-id` 라벨이 요청 잡과 다르면 거부한다.

## 3. 복구 컨트롤러 → relocator 주석 (RR metadata)

| 주석 | 값 | 의미 |
| --- | --- | --- |
| `devoops/recovery-stop-recorded` | `"true"` | 펜싱 표에 `OLD_RUN_STOPPED`를 기록함. 재제출해도 됨 |
| `devoops/recovery-cancel` | 이유 문자열 | 취소. relocator는 새 세대 이름 JobSet 중 `devoops/recovery-id`가 이 요청인 것만 uid 조건으로 지우고 `Cancelled`. 철회 실패 시 다음 루프에서 다시 |
| `devoops/traceparent` | W3C traceparent (`00-<trace-id 32>-<span-id 16>-<flags 2>`) | 선택. 복구 컨트롤러가 RR을 만들 때 한 번 쓰고 재시도 때 바꾸지 않는다(GPU-325). relocator는 유효하고 sampled면 이 문맥의 자식 span을 보낸다. 없거나 틀리면 추적만 생략하고 처리는 그대로 |

- 취소 이유가 아래 값이면 옛 세대와 새 세대 JobSet을 모두 uid 조건으로 지우고, 관리 클러스터에서 JobSet·Workload가 사라진 뒤 `Cancelled`가 된다(GPU-305). 관리 클러스터의 Pod는 보지 않는다(학습 Pod는 워커에만 뜬다). 그 전까지는 phase를 그대로 두고 `message`에 기다리는 이유를 적는다. 이 요청의 것인지 확인되지 않거나, status에 기록한 UID(`oldJobUid`·`newJobUid`)와 달라 같은 이름으로 다시 만든 것으로 보이는 JobSet은 지우지 않고 기다린다.
  - `user_stop`: 사용자가 학습을 중단함
  - `operator_cancel`: 운영자가 이 복구를 명시적으로 취소함
- 취소는 `Done`·`Failed` 요청에도 받는다(재제출·입장 뒤 권한을 잃은 경우). `Done` 요청에 위 값을 붙이면 새 세대로 돌고 있는 학습도 멈춘다.
- RR 수정은 기존 입장 정책 `scheduling-relocation-request-writers`로 복구 컨트롤러 SA(와 관리자)만 할 수 있다.
- 사람 확인 주석 `devoops/old-execution-stopped`는 그대로 받는다(아래 5. 주의).

### 추적 `devoops/traceparent` (GPU-325, GPU-324)

- span 하나 = 한 RR의 한 단계 처리(`relocator.accept`·`isolate`·`stop`·`resubmit`·`admit`·`cancel`). 단계·phase가 바뀌었거나 오류가 난 루프만 보낸다. 변화 없는 대기 폴링은 보내지 않는다.
- 서비스 이름 `relocator`. 속성은 `event_id`(spec.requestId)·`job_id`·`generation`(옛 세대)·`cluster`(sourceCluster)·`relocator.action`·`relocator.phase`만. 원본 JobSet·종료 증거·오류 본문은 넣지 않는다.
- OTLP/HTTP JSON을 별도 스레드·크기 제한 큐로 보낸다. 큐가 차거나 전송이 실패하면 버린다. 추적은 판단·완료 증거로 쓰지 않는다.
- env(배포에서 바꿀 때만): `TRACING_ENABLED`(기본 `on`), `TRACING_ENDPOINT`(기본 `http://172.30.0.35:4318/v1/traces`, 복구 컨트롤러와 같음), `TRACING_TIMEOUT_SECONDS`(2, 1~5), `TRACING_QUEUE_SIZE`(128, 1~1024). 값이 틀리면 추적만 끄고 시작한다.
- `relocator.admit` span은 재제출 시각(`status.resubmittedAt`)부터 입장 확인까지다. 입장을 기다린 시간이 trace에 보인다.
- 재제출 JobSet과 그 Pod template 주석 `devoops/traceparent`에 `relocator.resubmit` span을 부모로 하는 문맥을 넣는다. RR 문맥이 없거나 틀렸거나 sampled가 꺼졌거나 relocator 추적이 꺼져 있으면 넣지 않고, 복구 원본에 남아 있던 값도 지운다. 컨테이너 env는 바꾸지 않는다.
- 디스패처는 이 JobSet 주석을 부모로 `dispatcher.nominate`·`dispatcher.reserve` span을 보낸다. 모니터링 쪽은 Pod 주석으로 새 세대 Pod를 같은 trace에 이을 수 있다.

### 자기 펜싱 확인 `devoops/self-fence-verified` (ADR-49, GPU-255, relocator `SELF_FENCE_EVIDENCE=on`일 때만)

relocator는 워커에 닿는지 스스로 확인하지 않는다(GPU-303). 볼 곳(`sourceCluster`+`seenClusters`)마다 이 확인이 맞으면 그 워커의 종료 증거로 쓴다. 자기 펜싱 기록이 완전하면 워커 API 도달 여부와 상관없이 종료 증거로 쓴다(이중 실행 방지에 필요한 것은 학습 프로세스 종료이고, jobspec이 같은 번호 Pod 재생성을 막는다). 기록 자체의 정확성은 컨트롤러 `self_fence_input.producer_contract_confirmed`가 생산자 시험 통과 뒤에만 켜서 보장한다.

사이드카 기록은 RR을 만든 뒤에 생기고 spec은 만든 뒤 바꿀 수 없어서, 다른 제어 신호처럼 주석으로 받는다.
복구 컨트롤러가 펜싱 표 `self_fence_*`를 읽어 확인한 뒤 값(JSON)을 붙인다.

```json
{"requestId": "evt-1", "generation": 1, "cluster": "eks-a", "worldSize": 2,
 "ranks": [0, 1], "pods": ["0:<pod uid>", "1:<pod uid>"], "recordedAt": "2026-11-25T01:00:07Z"}
```

| 칸 | 펜싱 표 | relocator 확인 |
| --- | --- | --- |
| `requestId` | `recovery_id` | = spec.requestId |
| `generation` | `self_fence_gen` | = jobRef 옛 세대 (정수) |
| `cluster` | `self_fence_cluster` | = 닿지 않는 그 워커 |
| `worldSize` | `self_fence_world_size` | = 복구 원본 Pod 수 N (spec.jobSet parallelism) |
| `ranks` | `self_fence_ranks` | 정확히 0~N-1 (정수, 중복 없음) |
| `pods` | `self_fence_pods` (ADR-49 남은 구멍 4) | 번호 0~N-1마다 Pod UID 정확히 하나 |
| `recordedAt` | `self_fence_at` | 비어 있지 않음 |

- 워커 API에 닿을 때는 쓰지 않는다. 닿는데 JobSet·Workload·Pod가 남아 있으면 이 주석이 있어도 멈춤이 아니다.
- 복구 원본(spec.jobSet)이 Pod를 다시 만들지 않는 모양일 때만 쓴다: `maxRestarts` 0, replicatedJob 하나(replicas 1), `completionMode: Indexed`, `backoffLimit` 0, `podReplacementPolicy: Failed`, `restartPolicy: Never`.
- 하나라도 어긋나면 이 증거를 쓰지 않고 `WaitingForStop`/`Held`로 넘어간다. 별도 EC2 조회는 하지 않는다.
- 쓰면 `oldRunStopEvidence.kind`와 그 워커의 `checks[].kind`가 `self_fence`다 (새 증거가 섞이면 self_fence > automatic). 과거에 이미 기록된 `ec2` 증거는 재제출 시 그대로 보존한다.
- 컨트롤러가 붙이기 전 확인할 것(ADR-49 쓰기 조건): `generation > self_fence_gen`, 그리고 `recovery_from_gen`·`recovery_to_gen`·`recovery_id`·`GENERATION_ADVANCED`가 이 복구와 맞을 것.

### 검증된 종료 증거 `devoops/old-run-stop-verified` (GPU-304 생산, GPU-297 수신)

워커 API는 닿는데 옛 JobSet·Workload·Pod가 남는 장애(노드그룹 0대, NotReady 노드, 시스템 노드까지 종료)를 위한 경로다.
복구 컨트롤러 `integrations/stop_evidence.py`가 서명 승인(KMS)과 EC2 상태로 옛 세대 전체 실행 종료·재생성 차단을 검증하고,
펜싱 표에 고정한 증거를 정규화 JSON으로 붙인다. 컨트롤러는 `verified_stop_input` 설정이 켜져야 붙인다(기본 off).

relocator 확인 (하나라도 어긋나면 쓰지 않고 지금처럼 `WaitingForStop`/`Held`, 이유는 status `message`에 남김):

| 칸 | relocator 확인 |
| --- | --- |
| `requestId`·`requestUid` | = spec.requestId·RR metadata.uid |
| `jobId`·`namespace`·`jobset_name` | = jobRef의 작업·네임스페이스·옛 JobSet 이름 |
| `generation`·`toGeneration` | = 옛 세대·spec.toGeneration (정수) |
| `kind` | `ec2` 또는 `manual` (서명 승인 경로) |
| `verificationId` | 비어 있지 않음 (서명 문서 digest) |
| `recreationBlocked` | `true` |
| `confirmed_at` | 비어 있지 않음 |
| `clusters` | 중복 없는 문자열 목록, relocator가 아는 옛 복사본 워커(`sourceCluster`+`seenClusters`) 전부 포함 |
| `checks` | `clusters` 전부를 같은 `kind`로 덮음, `detail` 있음 |

- relocator는 서명·EC2·참여 rank를 다시 검증하지 않는다(판단은 컨트롤러, ADR-50).
- 관리 클러스터 Workload가 사라진 뒤에만 쓴다. 워커 객체 잔존·마감(`Held`)과 무관하게 진행한다.
- 받은 값을 **고치지 않고 그대로** `oldRunStopEvidence`로 쓴다. 컨트롤러 `validate_status`가 주석·펜싱 표 고정값과 완전 일치를 대조한다. `NEW_RUN_SUBMITTED`에서도 그대로다.
- 사람 확인 주석 `devoops/old-execution-stopped`와 함께 있으면 이 증거를 우선한다.
- 이후 `recovery-stop-recorded` → 재제출 순서는 그대로다.
- `test_verified_stop.py`가 컨트롤러 실제 코드로 만든 주석 → relocator status → 컨트롤러 status 검사까지 확인한다.

### 워커 종료 증거 `devoops/worker-stop-verified` (평소 경로, GPU-318)

옛 실행 종료 확인(워커 API 조회)을 복구 컨트롤러로 옮기는 경로다. 생산 쪽 계약은 `recovery-controller/docs/worker-stop-evidence.md`,
코드는 `integrations/worker_stop.py`다. 컨트롤러는 `worker_stop_input` 설정이 켜져야 붙인다(기본 off).

1. relocator는 관리 클러스터 옛 Workload가 사라지면(다시 지명될 일이 없으면) 바로 `status.phase=WaitingForStop`을 쓴다.
   관리 Workload가 남아 있으면 `WaitingForStop`으로 두지 않고 기다리는 이유만 바로 `message`에 남긴다.
2. 컨트롤러가 `status.sourceCluster`·`status.seenClusters` 합집합의 워커 전부에서 옛 JobSet 404, Workload·Pod 없음을 확인하고 주석을 붙인다.
3. relocator 확인 (하나라도 어긋나면 쓰지 않고 기다림, 이유는 status `message`):

| 칸 | relocator 확인 |
| --- | --- |
| `schemaVersion` | `1` (정수) |
| `source` | `recovery-controller-worker-api` |
| `kind` | `automatic` |
| `requestId`·`requestUid` | = spec.requestId·RR metadata.uid |
| `jobId`·`namespace`·`jobset_name` | = jobRef의 작업·네임스페이스·옛 JobSet 이름 |
| `generation`·`toGeneration` | = 옛 세대·spec.toGeneration (정수) |
| `confirmed_at` | 비어 있지 않음 |
| `clusters` | 정렬된 `sourceCluster`+`seenClusters`와 **정확히 같음**. 워커가 추가되면 새 증거를 기다린다 |
| `checks` | 워커마다 `kind: automatic` 검사 하나, `detail` 있음 |

- 이 루프 시작 때 이미 `WaitingForStop`이고, 관리 Workload가 없고, 종료 마감 전일 때만 쓴다. `Held`를 이 주석으로 풀지 않는다(`Held` 재개는 `devoops/old-run-stop-verified`).
- 받은 값을 **고치지 않고 그대로** `oldRunStopEvidence`로 쓴다. 컨트롤러 `validate_status`가 주석과 완전 일치·현재 워커 범위를 대조한다.
- relocator는 워커 API로 옛 JobSet·Workload·Pod를 조회하지 않는다(GPU-303). 이 주석, `devoops/old-run-stop-verified`, `devoops/self-fence-verified`(볼 곳마다), 사람 확인 주석이 없으면 `WaitingForStop`으로 기다리다 마감 뒤 `Held`가 된다.
- 이후 `recovery-stop-recorded` → 재제출 순서는 그대로다.
- `test_worker_stop_evidence.py`가 컨트롤러 실제 코드(`WorkerStopInput`)로 만든 주석 → relocator status → 컨트롤러 status 검사까지 확인한다.

## 4. RR status.recoveryProgress (relocator가 씀)

복구 컨트롤러 `integrations/relocation_status.py` 계약 v1과 같다. 단위 테스트 `test_progress_contract.py`가 그 검사 코드에 실제로 넣어 확인한다.

```json
{
  "schemaVersion": 1,
  "requestId": "evt-1",
  "jobId": "abc",
  "fromGeneration": 1,
  "toGeneration": 2,
  "phase": "NEW_RUN_SUBMITTED",
  "oldRunStopEvidence": {
    "generation": 1, "namespace": "training", "jobset_name": "job-abc-g0001",
    "clusters": ["eks-a"], "kind": "automatic",
    "checks": [{"cluster": "eks-a", "kind": "automatic", "detail": "eks-a에서도 사라짐"}],
    "confirmed_at": "2026-11-25T01:00:00Z",
    "confirmed_by": "relocator", "recorded_by": "relocator-pod", "detail": "옛 Workload 삭제 확인 (...)"
  },
  "newJobSet": {"name": "job-abc-g0002", "uid": "<관리 클러스터 JobSet UID>"}
}
```

- `OLD_RUN_STOPPED`일 때는 `newJobSet`이 없다. `NEW_RUN_SUBMITTED`에서도 `oldRunStopEvidence`는 처음 값 그대로다.
- `newJobSet.uid`는 관리 클러스터 JobSet UID다(MultiKueue 워커 사본 UID 아님).
- 기록용 status 필드(`newJobUid`, `cancelledAt` 등)는 판단에 쓰지 않는다. 예외: 명시적 취소 때 `oldJobUid`·`newJobUid`를 삭제를 막는 데만 쓴다.
- status `phase`에 `Cancelled`가 추가됐다.

## 5. 알려진 차이 (복구 컨트롤러 담당과 확인할 것)

- **사람 확인 경로**: relocator는 `devoops/old-execution-stopped=true`를 받으면 `kind: manual`, `checks: []` 증거를 쓴다. 지금 컨트롤러 계약은 서명 없는 manual을 받지 않아 펜싱 표에 기록되지 않고 HOLD로 남는다. 인증된 수동 승인은 컨트롤러가 서명 승인을 검증해 `devoops/old-run-stop-verified`(`kind: manual`)로 내려주는 경로를 쓴다. 기존 사람 확인 주석의 제거 여부는 컨트롤러 담당과 정한다.
- **워커에 보내지기 전 잡**: 옛 잡이 어느 워커에도 안 보내졌으면 `clusters`가 빈 목록이다. 컨트롤러 계약은 빈 목록과 사건 클러스터가 빠진 목록을 거부한다.
- **확인 주석 대기 시간**: relocator는 확인 주석을 기한 없이 기다린다. 기한 판단과 HOLD는 컨트롤러 몫이다.
- **자기 펜싱 연결**: 컨트롤러 `self_fence_input`이 펜싱 기록을 검증해 `devoops/self-fence-verified`를 붙이고, `relocation_status.py`가 해당 주석과 일치하는 `self_fence` 결과만 받는다. 기본 off이며 `relocation_status_input`·execute와 생산자 계약 확인이 필요하다. relocator `SELF_FENCE_EVIDENCE`는 기본 on이라 주석이 붙으면 바로 받는다(GPU-279). 실제 사용 여부는 컨트롤러 `self_fence_input` 활성화가 정한다. jobspec(`podReplacementPolicy: Failed`)은 잡 투입기 kind·e2e 하네스에 반영했고 Backend jobspec은 Backend 담당 몫이다. 상세: `recovery-controller/docs/self-fence-input.md`.

## 6. 배포 담당(Gitops·인프라)에 전달할 변경

운영 매니페스트는 이 저장소에서 고치지 않는다. 두 컨트롤러가 같은 계약으로 함께 배포되어야 한다. 한쪽만 바뀌면 relocator가 `Failed`(spec 필드 없음)하거나 컨트롤러가 진행하지 못한다.

GPU-295: 복구 컨트롤러는 옛 세대 등록 배치(`cluster`·`active_nodes`)로 모든 action에 `sourceCluster`·`nodes`를 채운다(`relocation_inputs.py`). 두 필드가 없는 옛 요청(GPU-295 전에 만든 진행 중 RR)은 moveToSpare(`excludeNodes` 있음)면 접수 단계 `Failed`, 나머지는 원래 클러스터 우선 힌트 없이 재제출된다. CRD에는 두 필드가 이미 있다(Gitops #115).

**CRD `crd-relocationrequest.yaml` spec.properties에 추가** (spec은 unknown 필드를 버리므로 필수):

```yaml
toGeneration:
  type: integer
  minimum: 2
  description: 새 세대 = jobRef 옛 세대 + 1
stopDeadline:
  x-kubernetes-int-or-string: true
  description: 옛 실행 종료 마감 (RFC3339 시간대 포함 또는 epoch 초) = 펜싱 stop_wait_deadline
jobSet:
  type: object
  x-kubernetes-preserve-unknown-fields: true
  description: 복구 컨트롤러가 S3에서 읽고 해시를 대조한 원본 JobSet
```

- `required`에 `toGeneration`·`jobSet` 추가를 권장한다.
- `status`는 이미 `x-kubernetes-preserve-unknown-fields: true`라 `recoveryProgress`는 그대로 남는다. phase 설명에 `Cancelled`를 추가한다.

**relocator Deployment env 제거**: `RECOVERY_STORE`, `FENCING_TABLE`, `CKPT_BUCKET`, `FENCING_WAIT_SECONDS`(있다면). GPU-297에서 `EC2_EVIDENCE`, `EC2_CLUSTERS`, `EC2_NODEGROUPS`도 제거됐다. relocator는 AWS SDK를 사용하지 않으므로 relocator 전용 AWS 환경 변수·자격 증명의 제거 여부를 인프라 담당과 확인한다.

**IAM**
- relocator: S3 `GetObject`, DynamoDB `GetItem`·`UpdateItem`, EC2 `DescribeInstances`·`TerminateInstances`가 필요 없다. 해당 권한 제거는 인프라 담당에게 인계한다.
- 복구 컨트롤러: S3 `code/*/jobset.json` `GetObject` (컨트롤러 담당 문서와 같음).

**RBAC**
- 복구 컨트롤러 Role `recovery-controller-relocation`: 지금 `create, get` → 주석을 붙이려면 `patch` 추가, status를 지켜보려면 `list`·`watch` 추가.
- relocator 관리 클러스터: 변경 없음(RR `status` patch, JobSet get·create·delete 기존 그대로).

**relocator 권한 정리 (GPU-303)**

relocator는 복구 입력·종료 확인에 AWS를 쓰지 않고, 워커에는 노드 cordon·taint와 격리 노드 검사 Job(8절) 용도로만 접속한다. AWS 호출은 격리 노드 교체의 인스턴스 종료 하나뿐이다(8절, GPU-341). 옛 실행 종료 확인은 복구 컨트롤러가 워커 API로 하고 주석으로 넘긴다(GPU-318).

| 대상 | 변경 | 담당 |
| --- | --- | --- |
| relocator Deployment | `aws-auth` 사이드카, `aws-cert` 볼륨, Secret `relocator-aws`, 9911 대기, env `AWS_REGION`·`AWS_EC2_METADATA_SERVICE_ENDPOINT`·`EC2_EVIDENCE` 제거. 이미지 CMD 그대로 실행 | Gitops |
| IAM | relocator 역할(`ec2:DescribeInstances`·`eks:DescribeCluster`), Access Entry `devoops:relocator`, relocator 인증서 제거 | 인프라 |
| 워커 RBAC | `relocator-nodes`(nodes get/list/patch) 유지. `relocator-stop-check`(training jobsets get·workloads list·pods list) 제거 | 인프라 |
| 워커 접속 Secret | `kueue-system/<워커>-relocator-kubeconfig`(SA 토큰) 유지. AWS 인증(exec)을 쓰지 않아야 한다 | 인프라 |

GPU-303에서 이미지의 `boto3`를 뺐고, GPU-341에서 인스턴스 종료용으로 relocator 이미지에만 다시 넣었다(`relocator/requirements.txt`, `NODE_REPLACE_ENABLED=on`일 때만 불러온다).

**입장 정책**: 변경 없음. RR 생성·수정은 복구 컨트롤러만, status는 relocator만이라는 기존 두 정책이 제어 주석과 status를 그대로 지킨다.

## 7. GPU-297: 복구 컨트롤러에 요청할 연계

일반 종료 증거의 키·형식은 복구 컨트롤러 GPU-304 코드(`devoops/old-run-stop-verified`)를 따른다(위 3절). 아래는 그 밖에 남은 연계 요구사항이다. relocator가 새 spec 필드·주석·증거 kind를 임의로 추가하지 않는다. 실제 EKS 재현을 수정의 선행조건으로 두지 않고, 구현 가능한 수신·실행 경계와 로컬 검증부터 진행한다.

| 요청 | 필요한 내용과 현재 부족한 점 |
| --- | --- |
| 여러 장애 노드 전달 | `sourceCluster`는 옛 실행 클러스터, `nodes`는 옛 세대 참여 노드 전체, `excludeNodes`는 격리할 장애 노드 전체다. 복구 컨트롤러는 K8s #72(develop)에서 `moveToSpare`의 `excludeNodes`를 공유 스냅샷의 장애 노드 전체로 채우도록 바뀌었다. relocator는 받은 목록을 그대로 격리하며, 이미 생성한 RR 뒤 추가 노드 장애가 생기는 경우의 처리는 컨트롤러 담당과 맞춰야 한다. relocator가 장애 노드를 추론하거나 멋대로 action을 바꾸지는 않는다. |
| 옛 세대 전체 종료·재생성 차단 근거 | 복구 컨트롤러가 namespace/작업·requestId·옛/새 세대·원래 클러스터, 참여 Pod UID/번호·노드/인스턴스의 범위, 증거 종류·확인 시각, 실제 실행 종료와 재생성 차단을 검증한 근거를 전달해야 한다. 일부 노드의 종료, NotReady, desired=0, 강제 삭제로 객체만 사라진 것은 전체 종료 증거가 아니다. 남은 정상 노드의 옛 rank와 다른 워커의 복사본도 빠뜨리지 않는다. |
| 전원 종료에 쓸 독립 근거 | 전원이 끊긴 노드는 사이드카 종료 보고를 남기지 못할 수 있다. 따라서 자기 펜싱 보고만으로 EC2 stop/terminate·노드그룹 0대 전체를 해결할 수 없다. 필요한 인스턴스 식별·실제 종료 확인과 재실행 차단은 복구 담당이 소유한 경로로 검증해야 하며, relocator는 AWS/저장소를 조회하지 않는다. 증거 수집·검증 담당과 권한도 함께 정한다. |
| 생성 후 도착하는 증거의 전달 | relocator 수신 완료(3절 `devoops/old-run-stop-verified`). 컨트롤러 쪽 증거 생산 경로(참여 rank·인스턴스 기록, 서명 승인 저장소, EC2 조회 권한)와 `verified_stop_input` 활성화는 컨트롤러·인프라 담당 몫이다. 기존 `devoops/self-fence-verified`는 API 단절에 한정한 ADR-49 계약으로 그대로 둔다. |
| HOLD 이후 재개·종료 기록 확인 | relocator는 검증 증거가 오면 `Held`에서도 진행한다. 컨트롤러는 같은 recovery_id 권한(`GENERATION_ADVANCED`)을 확인해 증거를 붙이고, status 검사 뒤 HOLD 재개는 컨트롤러가 맡는다. 불변 `stopDeadline`을 relocator가 연장하거나 `recovery-stop-recorded`를 스스로 붙이지 않는다. 종료 증거 수락 → 펜싱 표 OLD_RUN_STOPPED 조건부 기록 → 기존 ACK → 재제출 순서는 유지한다. |
| 죽은 클러스터의 옛 객체 정리 | 재제출 뒤에도 장애 클러스터에 옛 JobSet·Workload·Pod가 남는다. 클러스터가 다시 살아날 때 옛 세대가 다시 뜨지 않도록 정리·차단할 주체를 정해야 한다(컨트롤러 증거의 `recreationBlocked`가 무엇을 보장하는지 포함). |

현재 변경: EC2 직접 조회 제거, 여러 격리 대상의 Node 삭제 경쟁 처리, 검증된 종료 증거 수신과 Held 이후 진행. 근거 없이 Terminating Pod를 강제 삭제하거나 종료로 간주하지 않는다. 실제 EKS 통합 검증은 컨트롤러 증거 생산 경로가 켜진 뒤 진행한다.

노드그룹 0대는 학습·예비만 내리는 경우와 시스템 노드까지 내리는 경우를 구분한다. 시스템 컨트롤러가 없어져 JobSet·Workload가 남는 조건도 가짜 API로 먼저 검증하고, 이후 EKS에서 실제 삭제·복원·첫 step을 확인한다. 복구 컨트롤러 코드·운영 매니페스트·IAM은 이 스케줄링 변경에서 수정하지 않는다.

## 8. 격리 노드 검사·복귀 (GPU-341)

relocator가 `moveToSpare`로 격리한 노드를 원인에 따라 검사하고, 통과하면 격리를 푼다. 복구 컨트롤러는 따로 지시하지 않는다(2026-12-02 복구 담당 합의). 검사 Job의 틀과 통과 기준은 모니터링 담당(GPU-335)이 갖는다.

이 절은 relocator가 자기가 건 노드 격리를 푸는 경우에만 해당한다. 복구 입력과 옛 실행 종료 판단은 위 절 그대로 복구 컨트롤러가 준 것만 쓴다.

**대상**: 워커 GPU 노드 가운데 `devoops/faulty` taint와 relocator의 격리 기록(`devoops/faulty-by`·`devoops/faulty-at`)이 둘 다 있는 노드. 사람이 건 cordon·taint, 사람이 이미 푼 노드는 건드리지 않는다.

**원인별 처리** (`devoops/faulty-reason` = RR `spec.reason`)

| 원인 | relocator가 하는 일 |
| --- | --- |
| `straggler` | 검사 Job 생성 → 통과: 격리 해제 / 느림: 교체 / 오류·시간 초과: 다시 검사, `NODE_CHECK_MAX_ATTEMPTS`(기본 3)번 모두 오류면 교체 |
| `straggler`, 복귀 이력(`devoops/faulty-returned-at`) 있음 | 검사 없이 교체 (재발) |
| `hardware` | 검사 없이 교체 (격리한 뒤 첫 루프) |
| `spot`·`software`·`az`·`unknown` | 아무것도 하지 않는다 |

**검사 Job**

- 틀: 각 EKS의 ConfigMap `monitoring/gpu-check-job-template`, 키 `job.yaml`. relocator는 `NODE_NAME`을 노드 이름으로 바꾸고 아래만 덮어쓴다. 틀이 없으면 검사를 건너뛰고 격리는 그대로 둔다.
  - 이름 `gpu-check-<해시 10자>`. 해시 = 격리 건(노드 UID + `devoops/faulty-by` + `devoops/faulty-at`) + 시도 번호. 같은 노드를 다시 격리하거나 다시 검사하면 이름이 달라진다.
  - 주석 `devoops/check-node`·`devoops/check-node-uid`·`devoops/faulty-by`·`devoops/faulty-at`·`devoops/check-attempt`(1부터).
- 결과는 Job 상태와 그 Job Pod의 컨테이너 종료 코드로만 읽는다. 로그·속도 수치는 보지 않고, relocator에는 임계값이 없다.

| 읽는 값 | 뜻 |
| --- | --- |
| Job `Complete` | 통과 (종료 코드 0) |
| Job `Failed`, 그 Job의 Pod(라벨 `batch.kubernetes.io/job-name`) 종료 코드 10 | 느림 |
| Job `Failed`, 그 밖 | 오류 (종료 코드 그 밖, 시간 초과, Pod가 이미 지워져 종료 코드를 못 읽는 경우) |

- 종료 코드의 뜻(0 통과 / 10 느림 / 그 밖 오류)은 검사 Job 틀과 맞춘 값이다. 바꾸려면 양쪽을 같이 바꾼다.
- Pod 조회가 실패하면(권한 없음·API 오류) 결과를 적지 않고 다음 루프에서 다시 읽는다.

**적용**

- 적용 전에 검사 Job 주석의 노드 이름·UID·격리한 요청·격리 시각·시도 번호가 지금 노드와 같은지 확인한다. 다르면 결과를 쓰지 않는다.
- 노드 patch에는 읽을 때의 `resourceVersion`을 붙인다. 충돌(409)·노드 없음(404)이면 다음 루프에서 다시 본다.
- 격리 해제: `devoops/faulty` taint 제거, uncordon, 주석 `devoops/faulty-reason`·`-at`·`-by`·`-check`·`-check-attempts`·`-replace`·`-replaced-at` 제거, `devoops/faulty-returned-at`(복귀 시각) 기록. 다른 taint는 남긴다.
- 느림: 주석 `devoops/faulty-check=slow`, `devoops/faulty-replace=slow` → 교체.
- 오류: `devoops/faulty-check-attempts`에 오류로 끝난 횟수를 적고 다음 루프에서 새 Job으로 다시 검사한다. 횟수가 `NODE_CHECK_MAX_ATTEMPTS`에 닿으면 `devoops/faulty-check=error`, `devoops/faulty-replace=error` → 교체.
- 재발: `straggler`로 격리된 노드에 `devoops/faulty-returned-at`이 있으면 검사 없이 `devoops/faulty-replace=recurrence` → 교체. 검사는 GPU 계산 속도만 재므로, 통과하고도 다시 느려졌다면 검사가 못 잡는 문제로 본다(모니터링 담당 제안, 2026-12-02). 이력은 인스턴스가 바뀌면 노드 객체와 같이 사라지므로 relocator가 지우지 않는다.
- `hardware`: 주석 `devoops/faulty-replace=hardware` → 교체.
- 결과가 정해진 격리 건(`devoops/faulty-check` 있음)은 다시 검사하지 않는다.
- 검사 Job 틀·이미지·풀 시크릿이 깨져 있으면 검사가 계속 오류로 끝나 `straggler` 격리 노드가 교체된다. 틀은 모니터링 담당이 관리한다.

**교체** (2026-12-02 결정: 실행은 relocator, 시점은 격리 직후)

- 교체 대상 = `hardware`로 격리한 노드, `straggler` 검사 결과가 느림이거나 정해진 횟수 모두 오류인 노드, 복귀했다가 또 `straggler`로 격리된 노드. 주석 `devoops/faulty-replace=<hardware|slow|error|recurrence>`를 남긴다.
- `NODE_REPLACE_ENABLED=on`이면 그 노드의 EC2 인스턴스를 종료하고 `devoops/faulty-replaced-at`(종료를 요청한 시각)을 적는다. 고정 노드그룹이 새 인스턴스를 채운다. 꺼져 있으면 표시까지만 한다.
- 시점: `hardware`·재발은 격리한 뒤 첫 루프(`NODE_RETURN_INTERVAL_SECONDS` 안), 느림·마지막 오류는 검사 결과를 읽은 루프. 재배치 요청이 끝나기를 기다리지 않는다.
- 인스턴스 ID는 노드 `spec.providerID`에서 읽는다. relocator는 EC2를 조회하지 않고 `TerminateInstances`만 부른다. ID를 못 읽으면(kind 등) 표시만 한다.
- 대상을 좁히는 것은 두 겹이다. relocator는 GPU 노드 라벨·`devoops/faulty` taint·자기 격리 기록이 모두 있는 노드만 본다. 그 밖의 인스턴스를 내리지 못하게 하는 것은 IAM 조건(학습·예비 노드그룹 태그)이다.
- 종료가 실패하면 표시를 남기지 않고 다음 루프에서 다시 한다. 이미 `devoops/faulty-replaced-at`이 있으면 다시 종료하지 않는다.
- 인스턴스 종료는 옛 실행 종료 증거가 아니다. 종료 증거는 3절대로 복구 컨트롤러가 준다. relocator가 옛 실행 종료 확인을 위해 EC2를 조회·종료하지 않는다는 원칙은 그대로다.
- 종료는 되돌릴 수 없다. 장애 주입 시험(가짜 Xid 등)으로 생긴 `hardware` 격리에도 그대로 적용되므로, 시험 중에는 꺼 두거나 실제 종료를 감안한다. 새 인스턴스가 뜨지 않으면(스팟 용량 부족) 그 자리는 비어 있게 된다.

**배포 담당에 전달할 변경**

| 대상 | 변경 | 담당 |
| --- | --- | --- |
| relocator Deployment | 변경 없이도 동작한다(`NODE_RETURN_ENABLED`·`NODE_REPLACE_ENABLED` 둘 다 기본 on). 끄려면 env를 `off`로 넣는다. 필요하면 `NODE_RETURN_INTERVAL_SECONDS`·`NODE_CHECK_MAX_ATTEMPTS`·`NODE_CHECK_NAMESPACE`·`NODE_CHECK_TEMPLATE`·`NODE_CHECK_TEMPLATE_KEY` | Gitops |
| relocator Deployment (AWS) | 교체를 켜려면 `aws-auth` 사이드카·`aws-cert` 볼륨·Secret `relocator-aws`·9911 대기·env `AWS_REGION`·`AWS_EC2_METADATA_SERVICE_ENDPOINT`를 유지한다(GPU-303 정리 대상에서 제외). `EC2_EVIDENCE`는 쓰지 않으므로 지워도 된다 | Gitops |
| IAM | relocator 역할·Roles Anywhere profile·인증서를 다시 만든다. 권한은 `ec2:TerminateInstances` 하나, 조건 `aws:ResourceTag/eks:nodegroup-name`이 학습·예비 노드그룹일 때만. `ec2:DescribeInstances`·`eks:DescribeCluster`는 필요 없다 | 인프라 |
| 워커 RBAC | relocator SA에 `monitoring` 네임스페이스 `batch/jobs` create·get, `pods` list, `configmaps` get(`gpu-check-job-template`) 추가. `relocator-nodes`(nodes get/list/patch)는 그대로 | 인프라 |
| 검사 Job 틀 | ConfigMap `monitoring/gpu-check-job-template` 배포 | 모니터링 |

## 권한·설정 오류 HOLD 정리 `stopAndRelease` (GPU-410)

복구 컨트롤러가 비일시적 init 실패(S3 403 등)·설정 불일치로 HOLD한 잡의 실행을 내려 GPU를 돌려주는 요청이다.
수정을 사람이 해야 해서 재제출을 바로 하지 않는다. 판단·재개 승인은 복구 컨트롤러 몫이다(복구 컨트롤러 쪽은 GPU-349, #175).

- 접수·옛 잡 삭제·종료 증거·`OLD_RUN_STOPPED`는 다른 action과 같다. spec에 `excludeNodes`·`excludeClusters`가 있어도 격리하지 않는다.
- 복구 컨트롤러는 펜싱 표에 `OLD_RUN_STOPPED`를 기록해도 수정·재검토 승인 전에는 첫 ACK(`devoops/recovery-stop-recorded`)를 붙이지 않는다. relocator는 그동안 재제출하지 않고 phase `Executing`, message "수정 대기"로 둔다(기한 없음).
- 승인 뒤 첫 ACK가 오면 같은 요청으로 재제출한다. 세대는 이 요청의 `toGeneration` 그대로다. 원래 클러스터·옛 노드를 선호하지 않는다(`spec.nodes`가 있어도 무시). 이후 두 번째 ACK·입장 확인은 다른 action과 같다.
- 디스패처는 이 action을 자리 지키기(`RELOCATION_HOLD_SECONDS`·`FAILED_HOLD_SECONDS`) 대상으로 보지 않는다. 옛 잡 GPU는 바로 다른 잡이 쓸 수 있다.
- 취소 주석은 다른 action과 같이 처리한다. 사용자 중단·운영자 취소로 끝내면 같은 요청으로 재개할 수 없다.

배포: Gitops RR CRD(`crd-relocationrequest.yaml`) `spec.action` enum에 `stopAndRelease` 추가 → relocator → 복구 컨트롤러가 이 action으로 요청 생성. relocator가 먼저 바뀌지 않으면 요청이 `Failed`(지원하지 않는 action)가 된다.

## NEW_RUN_SUBMITTED 두 번째 ACK (GPU-351)

첫 ACK `devoops/recovery-stop-recorded=true`는 그대로 옛 실행 종료 기록 이후 새 관리 JobSet 생성을 허용한다. 생성된 JobSet에는 `devoops/recovery-request=<RR 이름>`을 남긴다. relocator는 실제 생성 응답의 UID를 `status.recoveryProgress.newJobSet`에 기록한다.

복구 컨트롤러는 RR 신원·종료 증거를 검증하고 펜싱 표의 `NEW_RUN_SUBMITTED`, `new_jobset_name`, `new_jobset_uid` 기록이 성공한 뒤 RR에 두 번째 ACK `devoops/recovery-submission-recorded`를 JSON으로 쓴다:

```json
{"version":1,"recovery_id":"r1","generation":2,"jobset_name":"job-abc-g0002","jobset_uid":"실제 관리 JobSet UID","rr_uid":"실제 RR UID"}
```

DB 쓰기가 실패하면 ACK를 쓰지 않는다. DB 성공 후 PATCH가 실패하면 같은 기록을 검증해 다시 PATCH한다. ACK PATCH는 RR resourceVersion 조건으로 수행한다. 첫 ACK PATCH 후에는 RR을 다시 읽고 취소 여부·최신 진행/DB 권한을 다시 검증한다. 별도 AWS/DB 자격 증명을 relocator나 dispatcher에 추가하지 않는다.

디스패처는 복구 우선순위 Workload 또는 recovery-id가 있는 JobSet을 배정하기 전에 현재 관리 JobSet과 RR을 조회한다. 다음이 모두 맞아야 지명/재지명/자리 예약을 허용한다:

- Workload owner UID = 현재 JobSet UID = ACK JobSet UID.
- 복구 ID, 새 세대, JobSet 이름, RR UID, RR spec의 이전 JobSet과 status의 새 JobSet이 일치.
- 첫 ACK가 있고 RR progress가 NEW_RUN_SUBMITTED이며 취소/실패/중복 RR이 아님.

ACK를 기다리는 동안 들어갈 자리는 쿼터를 받은 뒤 `RELOCATION_HOLD_SECONDS`(300초)까지 지명 없이 계산에서만 빼 둔다. 뒤 학습 잡이 가져가지 않게 한다(GPU-350).

ACK 누락·형식 오류·다른 UID는 대기 이유를 즉시 남긴다. API 조회 실패도 배정하지 않고 다음 루프에 재확인한다. 일반 학습 제출은 이 ACK를 요구하지 않는다. recovery-id가 누락된 복구 우선순위 작업은 우회하지 않고 대기한다. 옛 템플릿에서 ACK/request 주석은 재제출본으로 상속하지 않는다. 예전 relocator가 만든 JobSet에 request 이름 주석이 없으면 기존 결정적 RR 이름(`recovery-` + requestId SHA256 앞 40자리)으로 조회한다.

### 적용과 제한

- 변경 이미지: recovery-controller·dispatcher·relocator(common 렌더 코드 포함). 운영 매니페스트/CI workflow는 변경하지 않는다. dispatcher의 기존 JobSet get·RR get/list 권한과 recovery-controller의 RR patch 권한을 사용한다.
- 복구 컨트롤러를 먼저 갱신해 ACK 생산을 확인한 뒤 dispatcher를 갱신한다. 새 relocator의 RR 이름 주석은 명시적 연결용이며 기존 결정적 이름 fallback도 지원한다. 혼합 버전 중 옛 dispatcher 리더가 남아 있으면 게이트 보장을 주장하지 않는다.
- 새 배정을 막는 게이트이며 이미 지명되거나 워커에서 실행 중인 기존 작업을 소급 중단하지 않는다. 기존 리더의 오래된 조회와 취소의 경합은 기존 fencing·Cancel 계약으로 처리한다. ACK는 지속적인 실행 권한 lease가 아니다.
- 컨트롤러/DB 장애 시 새 복구 JobSet은 큐에서 기다린다. 별도 고정 120/200초 대기는 추가하지 않는다. 기존 5초 재조회와 종료·입장 마감, HOLD 정책은 유지한다.
- 재생성 UID·DB 장애·ACK PATCH 장애·취소 경합·리더 교체와 배포 순서의 실환경 E2E는 별도 수행한다. 이 변경이 STALE/IGNORED 처리나 종료 증거 검사를 대체하지 않는다.
