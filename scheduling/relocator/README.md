# 재배치 실행기 (relocator)

복구 컨트롤러가 만든 RelocationRequest(RR)대로 실행만 한다. 판단은 복구 컨트롤러가 하고(ADR-50),
relocator는 S3·DynamoDB에 가지 않으며 워커 상태를 직접 조회해 판단하지 않는다.
입력은 RR spec과 컨트롤러가 붙인 주석이고, 출력은 RR status뿐이다. 필드는 [연계 계약](RECOVERY_CONTRACT.md)을 본다.
공통 동작과 공통 환경 변수는 [scheduling README](../README.md)에 있다.

## 흐름

`Accepted` → 격리 → 옛 잡 정리 → 종료 증거를 status에 기록 → 복구 컨트롤러 ACK(`devoops/recovery-stop-recorded=true`) →
재제출(`job-{id}-g{4자리}`) → 입장 → `Done`

- 단계마다 status에 시각을 남기고, 다음 루프에서 비어 있는 단계부터 이어 간다. 같은 이름으로 다시 제출해도 결과가 같다.
- 재제출본은 RR `spec.jobSet` 원본에서 정해진 값만 바꾼다([recovery_render.py](../common/recovery_render.py)). 자리는 [디스패처](../dispatcher/README.md)가 다시 정한다.
- 옛 실행 종료 증거는 복구 컨트롤러가 주석으로 넘긴다. 평소에는 `worker-stop-verified`, 워커 API가 끊겼을 때는 `self-fence-verified`,
  객체가 남는 장애에는 `old-run-stop-verified`가 온다. 증거는 원래 워커와 지명된 적 있는 워커(`status.seenClusters`)를 모두 덮어야 한다.
- `spec.stopDeadline`을 넘기면 `Held`가 된다. 입장이 늦으면 `AdmitDelayed`로 표시하고 계속 기다린다. 실패 판단은 복구 컨트롤러가 한다.
- `devoops/recovery-cancel`이 붙으면 만든 JobSet을 철회하고 `Cancelled`가 된다. 값이 `user_stop`이나 `operator_cancel`이면 옛 JobSet과 새 JobSet을 모두 정리한다.

## action

| action | 격리 | 재제출 |
|---|---|---|
| `restartInPlace` | 없음 | `spec.nodes`가 있으면 옛 노드를 먼저 쓴다(가중치 100). 그다음 예비 노드, 학습 노드 순이고 원래 클러스터를 우선한다 |
| `moveToSpare` | `spec.excludeNodes`를 cordon하고 `devoops/faulty` taint를 단다 | 원래 클러스터를 우선하고, 모자라면 다른 클러스터로 간다 |
| `evacuateCluster` | `spec.excludeClusters`를 펜싱한다(`devoops/fenced-by`에 `relocator` 추가) | 그 클러스터를 빼고 제출한다 |
| `stopAndRelease` | 없음 | 옛 잡만 내린다. 복구 컨트롤러의 첫 ACK가 오면 원래 클러스터 선호 없이 제출한다 |

모든 재제출본은 예비 노드 toleration과 예비 선호(가중치 50)를 가진다. `target-cluster`는 넣지 않는다.

## 격리 노드 검사·복귀 ([node_return.py](node_return.py))

격리한 노드에 `devoops/faulty-reason`·`faulty-at`·`faulty-by` 주석을 남긴다. `NODE_RETURN_ENABLED=on`이면 원인별로 처리한다.

- `straggler`: 워커의 검사 Job 틀(`monitoring/gpu-check-job-template`)로 검사한다. 통과하면 격리를 풀고, 느리거나 계속 오류가 나면 교체한다.
  한 번 복귀했던 노드가 다시 격리되면 검사 없이 교체한다.
- `hardware`: 검사 없이 교체한다. 그 밖의 원인은 건드리지 않는다.
- 교체는 `devoops/faulty-replace`로 표시한다. `NODE_REPLACE_ENABLED=on`이면 그 노드의 EC2 인스턴스를 종료하고, 고정 노드그룹이 새 인스턴스를 채운다.
  자세한 내용은 [연계 계약 8절](RECOVERY_CONTRACT.md#8-격리-노드-검사복귀-gpu-341)에 있다.

## 접속 권한

- 워커: `kueue-system/<워커>-relocator-kubeconfig`를 쓰고, 없으면(kind) MultiKueue Secret을 쓴다.
  노드 cordon·taint와 검사 Job 생성·조회에만 쓴다.
- AWS: 교체할 노드의 `ec2:TerminateInstances`만 쓴다. 인스턴스 ID는 노드 `spec.providerID`에서 읽는다.

## 환경 변수

| 변수 | 기본 | 뜻 |
|---|---|---|
| `STOP_HOLD_SECONDS` | 900 | `spec.stopDeadline`이 없을 때 RR 생성부터 이 시간이 지나면 `Held` |
| `ADMIT_TIMEOUT_SECONDS` | 900 | 재제출 잡이 이 시간 안에 입장하지 못하면 `AdmitDelayed` |
| `SELF_FENCE_EVIDENCE` | on | 복구 컨트롤러가 넘긴 자기 펜싱 확인을 종료 증거로 인정한다 |
| `RELOCATOR_KUBECONFIG_SECRET` | `{name}-relocator-kubeconfig` | 워커 접속 Secret 이름 형식 |
| `NODE_RETURN_ENABLED` | on | 격리 노드 검사·복귀·교체 표시. 끄면 격리만 한다 |
| `NODE_REPLACE_ENABLED` | on | 교체 대상 인스턴스 종료. 장애 주입 시험 중에는 `off` |
| `NODE_RETURN_INTERVAL_SECONDS` | 30 | 격리 노드를 다시 보는 주기 |
| `NODE_CHECK_MAX_ATTEMPTS` | 3 | 검사가 오류로 끝날 때 다시 시도하는 최대 횟수 |
| `NODE_CHECK_NAMESPACE` / `NODE_CHECK_TEMPLATE` / `NODE_CHECK_TEMPLATE_KEY` | monitoring / gpu-check-job-template / job.yaml | 검사 Job 틀 위치 |
| `AWS_REGION` | us-east-2 | |
