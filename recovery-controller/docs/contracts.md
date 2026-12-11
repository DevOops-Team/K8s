# 복구 연동 규약 — ADR-19 CRD 연결

## 역할과 요청

복구 컨트롤러는 Kafka 판단·세대 증가·RelocationRequest 생성·실제 학습 재개 확인을 담당합니다.
relocator는 노드 격리·옛 실행 종료 확인·JobSet 작성과 재제출을 담당합니다.
이 컨트롤러는 관리 Kubernetes API만 호출하며 EKS Node/JobSet을 변경하지 않습니다.

관리 클러스터의 scheduling.devoops.site/v1alpha1, RelocationRequest를
job_namespace(기본 training)에 생성합니다. 이 namespace는 실제 JobSet과 같아야 합니다.
배포 렌더러가 해당 namespace의 create/get RoleBinding을 platform/recovery-controller에 연결합니다.
CRD와 namespace는 scheduling 구성을 먼저 설치해야 합니다.

- requestId = fencing recovery_id = 입력 event_id
- jobRef = training/job-{job_id}-g{원래 세대 4자리}
- action = restartInPlace / moveToSpare / evacuateCluster
- moveToSpare에는 excludeNodes, evacuateCluster에는 excludeClusters 설정
- reason은 현재 CRD enum에 맞춰 변환
- 리소스 이름은 event_id의 SHA256에서 생성. POST 응답 유실은 같은 이름 재요청,
  409이면 GET하여 spec 전체 일치를 확인합니다.
- ADR-50 이후 RR status.recoveryProgress를 검증해 펜싱에 반영하고 종료 기록 ACK를 보냅니다. old-execution-stopped 수동 승인 주석은 자동 생성하지 않습니다.

## 액션 변환 — 실패 영역 우선

| 신호·조건 | 컨트롤러 액션 | 요청·배치 |
|---|---|---|
| source=pod 일반 실패, GPU 격리 근거 없음 | RETRY_GROUP | restartInPlace. 기존 참여 노드 고정 유지 |
| source=node 일반 소실/NotReady, GPU·Spot 근거 없음 | RETRY_GROUP | restartInPlace. spec.nodes 생략으로 옛 노드 고정 해제, sourceCluster 우선 |
| DCGM/dmesg 등 GPU/드라이버 hw 신호 또는 명확한 Xid 48·63·64·79·119·120 | QUARANTINE_AND_RETRY | moveToSpare. 장애 노드 제외 |
| source=spot 또는 legacy spot_interruption | QUARANTINE_AND_RETRY | moveToSpare. 곧 사라질 노드에 다시 고정하지 않음 |
| fence_evacuate | FENCE_AND_EVACUATE | evacuateCluster. 장애 클러스터 제외 |
| hold / refuse / none | HOLD / NEEDS_CONFIG_FIX / NONE | 없음. 보류 / REJECTED / IGNORED 유지 |
| straggler | 기본 HOLD | 기존 증거·정책·용량·횟수 조건을 통과한 경우에만 moveToSpare |

node 필드는 위치이며 원인 판정이 아니다. gpu_uuid만 있는 것도 GPU 고장 증거가 아니다.
Pod/Node 봉투라도 명확한 GPU Xid 또는 hw 판정+GPU 상관 신호가 있으면 GPU 이전을 우선한다.
Xid 13 같은 앱 오류가 restart_in_place로 분류되면 일반 재시작으로 처리한다.
source가 없는 legacy node_hardware는 기존 격리 경로를 호환 유지하며, 이를 새 source=node와 동일시하지 않는다.
source=node인데 대상 노드가 없으면 HOLD하며, 등록된 옛 배치의 노드인지 세대 증가 전에 검증한다.
신규 분기는 source=node/pod의 재시작·이전 추천을 위 실패 영역에 맞게 보정하며, hold/refuse/none/site 판정을 자동 복구로 승격하지 않는다.
자세한 배치·롤아웃 경계는 [action-routing.md](action-routing.md).

기존 fault_type 입력도 새 내부 액션으로 변환합니다.
collector_healthy=false인 비-site 이벤트는 HOLD로 낮춥니다.
job_id/generation을 특정하지 못한 신호는 기록하고 HOLD합니다.
실제 실행 대상 cluster는 eks-a/b/c 계약을 유지합니다. 그 외 비어 있지 않은 문자열은
별칭으로 변환하지 않고 reason=unknown_cluster, state/action=HOLD로 기록합니다.
inbox 영속 저장 성공 후 Kafka offset을 커밋하므로 이 사건 하나가 이후 정상 사건의
소비를 막지 않습니다. 잘못된 event_id/필드 타입/세대 및 inbox 저장 실패는 기존처럼
커밋하지 않습니다. unknown_cluster는 backend 메타데이터 조회·펜싱 변경·RR 생성 없이 끝납니다.
원본 v1과 payload 봉투 입력 모두 수용하며 Kafka rule_version 헤더를 inbox에 보관합니다.

클러스터 전체 펜싱인 evacuateCluster로 대신 승격하지 않습니다.
Watchdog 단절은 아래 HOLD 규칙으로 처리합니다.

## DynamoDB 진행

fencing_table(PK job_id)과 recovery_table(PK pk)은 분리합니다.
첫 세대 증가 조건은 기존 세대·source owner·다른 recovery_id 없음입니다.
첫 조건부 UpdateItem은 CLAIMED와 recovery_id/from/to, 복원 기준을 기록합니다.
이 단계에서 generation·owner·retry_count는 유지합니다. 다음 조건부 UpdateItem에서
generation+1, owner 제거, GENERATION_ADVANCED, retry_count+1을 기록합니다.
승인본은 유지합니다. 재처리는 세대를 다시 올리거나 새 owner를 지우지 않습니다.

relocator가 OLD_RUN_STOPPED와 NEW_RUN_SUBMITTED(new_jobset_name/uid 포함)를 기록합니다.
컨트롤러는 NEW_RUN_SUBMITTED 이후 새 owner가 확인되면 RESUMING을 기록합니다.
COMPLETED는 새 세대의 progress 증거, 복원 지점보다 높은 completed_step,
실제 새 배치 정보와 owner를 확인한 뒤에만 기록합니다.

새 배치 정보는 recovery_table의 기존 job#ID 항목에
placement_generation=새 세대, cluster=새 owner, active_nodes=실제 참여 노드 목록으로 반영되어야 합니다.
참여 노드 수는 gpu_count와 일치하고 중복·고장 노드가 없어야 합니다.
이 정보의 생산자 연결은 별도 통합 작업입니다. 현재 relocator는 이 테이블을 갱신하지 않으므로,
해당 연결 전에는 안전하게 RESUMING에 머뭅니다. Pod Running이나 RR Done만으로 완료하지 않습니다.

완료 기록 후 복구 잠금을 해제하고 COMPLETED 단계는 남깁니다.
별도 inbox 결과는 recovery.action으로 최소 한 번 발행합니다.
HOLD/IGNORED는 별도 dedup_key 소비 없이 저장하며 같은 사건의 새 event_id 재판정을 받을 수 있습니다.
event_id와 원본 내용의 충돌은 거부합니다. dedup_key를 실행 중복 제거용으로 영속 소비하지 않습니다.

## 사이트 사건과 늦은 HOLD 재분류 — GPU-220 연동

site 입력은 node=null, collector_healthy=false여도 fence_evacuate를 처리할 수 있습니다.
job_id/generation을 모르는 신호는 저장 후 HOLD하며 클러스터 전체 작업을 임의로 추측하지 않습니다.
분류기의 cluster/job_id 단위 dedup_key를 유지합니다. 다른 작업·세대·클러스터로 정정 판단을 전파하지 않습니다.

Kafka 봉투의 type=fault.detected/fault.held/fault.reclassified와 occurred_at을
inbox event의 classification_type/classification_occurred_at으로 보관합니다.
occurred_at은 분류기 판정 시각이며 payload.ts는 원본 신호 시각입니다.
봉투 문맥 필드는 기존 payload digest를 바꾸지 않으므로 코드 업그레이드/중복 수신 때
동일 event_id의 기존 원본과 충돌하거나 판정 시각이 갱신되지 않습니다.

재분류의 상관 범위는 cluster + job_id + 원래 generation + dedup_key 전체 일치입니다.
event_id는 새 판정마다 달라야 하며 기존 판정/진행 레코드를 새 추천으로 덮어쓰지 않습니다.

| 도착 시점 | 처리 |
|---|---|
| 원본이 RECEIVED이고 아직 펜싱 CLAIMED도 기록되지 않음 | 더 늦은 판정 시각의 reclassified hold가 저장되어 있으면 원본도 HOLD. 새 세대/RR 없음 |
| 판정 시각 누락·유효하지 않은 시각·동일 시각 | 조치 전에는 순서를 임의 추정하지 않고 HOLD 우선. classification_order_unresolved 또는 classification_hold_before_claim 기록 |
| 펜싱 CLAIMED 이후, GENERATION_ADVANCED·종료/제출/복원 대기 중 | 원본 복구는 유지. 새 hold 사건만 IGNORED/NONE으로 기록하고 recommended_action=HOLD·related_event_id·관찰한 복구 상태/단계를 남김 |
| CLAIMED는 저장됐지만 응답 유실로 원본 inbox는 RECEIVED | 펜싱 recovery_id가 원본과 같으면 이미 시작한 것으로 판단. 기존 복구를 계속함 |
| 과거 hold 뒤 더 최신 시각의 actionable 새 재분류 | 기존 dedup_key를 소비하지 않았으므로 정상 펜싱/세대 조건을 다시 확인할 수 있음. 기존 HOLD 레코드를 자동 해제하는 것은 아님 |
| 관련 원본 없음·작업/세대/클러스터 미식별 | 해당 hold 사건만 HOLD. 다른 사건의 복구를 중단하거나 새로 만들지 않음 |

진행 중에는 세대/owner/retry_count를 되돌리거나 RR을 삭제·재생성하지 않습니다.
기존 단계 deadline·종료 증거·재개 확인·수동 HOLD 재개 규칙을 그대로 따릅니다.
CLAIMED 이후 복구를 취소하는 운영 인터페이스는 이번 범위가 아닙니다.
상관 조회는 기존 ConsistentRead·전체 pagination inbox scan을 재사용합니다. 조회 실패는
관련 사건 없음으로 해석하지 않으며 새 조치를 실행하지 않습니다. 대규모 이력의 GSI 최적화는 별도입니다.
복구를 진행한 뒤 받은 hold는 복구 실패/HOLD로 원본을 바꾸는 것이 아니므로
새 hold의 결과 type은 recovery.decided이며 별도 recovery.held 알람을 만들지 않습니다.

이 수정은 컨트롤러 로직·테스트·연동 규약만 변경합니다. 사이트 알람/분류기 실행 모드와
Gitops 배포 설정은 켜지 않으며 실제 EKS 대피 통합 시험은 담당자와 시간을 맞춰 수행해야 합니다.

## 적용·전환 경계

executor_url와 EXECUTOR_TOKEN은 더 이상 사용하지 않습니다.
이전 HTTP 실행기와 진행 중인 복구를 동시에 운영하지 않습니다.
이미 진행 중인 HTTP 복구는 먼저 종료 또는 수동 점검한 뒤 CRD 방식으로 전환합니다.
기존 render_recovery 함수는 이전 import 호환을 위해 남기지만 이미지/런타임은 사용하지 않습니다.
운영 재시도 상한·단계 대기는 구현되어 있습니다(아래 제한 정책). 사전 저장 handshake·SDC 승격·독립 펜싱 증거 자동 검증은 미구현입니다.


## 11/05 용어 통일

현재 액션은 RETRY_GROUP / QUARANTINE_AND_RETRY /
FENCE_AND_EVACUATE / NEEDS_CONFIG_FIX / HOLD 로 통일합니다.
새 내부 검토 결과도 HOLD로 기록하고 상세 원인은 reason에 남깁니다.
기존 inbox REVIEW 레코드는 읽을 때 HOLD로 변환합니다.
Watchdog 단절은 ADR-18 후속 보완으로 HOLD·알림을 구현했습니다.

## Watchdog 단절 시 HOLD — ADR-18 후속 보완

config.watchdog.enabled=true로 활성화합니다. 예시 Alertmanager 주소는
http://172.30.0.35:9093/api/v2/alerts입니다. 호스트는 새 모니터링 클러스터의 서비스 VIP로 변경했습니다.
`/api/v2/alerts`는 기존 조회 경로를 유지한 값이며, 모니터링 스택 기동 후 태림 담당자의 정확한 경로 확인이 필요합니다.
이 변경은 로컬 설정 반영이며 실제 배포·접속 검증 완료를 뜻하지 않습니다.
관리 클러스터 리더가 30초마다 active Watchdog의 updatedAt을 확인합니다.
오래 캐시된 firing 또는 단순 HTTP 200을 새 생존 신호로 인정하지 않습니다.
Watchdog 갱신이 300초 동안 없고 같은 기간 유효한 gpu.fault도 수신하지 못하면
monitoring_hold=true로 신규 RECEIVED 사건의 세대 증가·재배치 요청을 보류합니다.
진행 중 복구의 단계 확인은 계속하며 학습 자동 재시작은 수행하지 않습니다.
첫 관찰 후에도 300초 유예하고, 시각은 recovery_table의 watchdog#monitoring에
저장하여 리더 교체 후 이어갑니다. Alertmanager와 관리 노드는 시계를 동기화해야 합니다.
유효한 Watchdog 복귀 또는 fault 수신 시 보류 조건을 재평가합니다.

단절 회차별 HOLD 알림은 영속 inbox/outbox를 통해 recovery.action에 발행합니다.
action=HOLD, state=HOLD, job_id/generation=null,
reason=watchdog_missing_and_no_gpu_fault입니다.
event_id=watchdog-<마지막 생존/최초 관찰 epoch>:result로 최소 한 번 전달하므로
수집기는 event_id로 중복 제거해야 합니다. 실제 Slack 전달은 결과 토픽 소비 측 연결이 필요합니다.
기존 Monitoring의 Watchdog → healthchecks.io(1분 주기·5분 미수신 알림)는 유지합니다.
모니터링 주소·네트워크·실제 단절 통합 검증과 배포는 별도 확인 대상입니다.

## 표 기준 상태 전환과 학습 진행 신호

CLAIMED → GENERATION_ADVANCED → OLD_RUN_STOPPED → NEW_RUN_SUBMITTED →
RESUMING → COMPLETED 순서입니다. CLAIMED 기록은 기존 승인본을 조건부로 확인한 후
복원 기준 recovery_resume_gen/recovery_resume_step을 고정합니다.
프로세스가 CLAIMED 직후 중단되어도 같은 recovery_id로 이어가며,
세대 증가와 retry_count 증가는 한 번만 수행합니다.

COMPLETED는 checkpoint 승인과 독립입니다. 예를 들어 generation=2 / owner=eks-b에서
1번 실행 1200스텝을 복원하고 1201스텝 계산이 완료됐음을 확인하면,
approved_gen=1 / approved_step=1200 상태 그대로 복구 완료가 가능합니다.
이후 사이드카가 2번 실행의 1500스텝을 승인하면 approved 필드만 바뀝니다.
컨트롤러는 승인본을 새 세대로 임의 변경하지 않습니다.

진행 증거는 recovery_table의 기존 job#ID 레코드에 넣는 progress 객체를 읽습니다.
../examples/progress-record.example.json을 참고하세요. 신뢰된 학습/모니터링 수집 측이 다음을 기록해야 합니다.
- recovery_id, generation, cluster, jobset_uid(펜싱 기록 new_jobset_uid와 일치)
- checkpoint_loaded=true, restored_gen, restored_step(고정된 복원 기준과 일치)
- completed_step(정수, restored_step보다 큰 실제 완료 스텝)
- 같은 레코드의 placement_generation, cluster, active_nodes(요청 GPU 수만큼 실제 새 참여 노드)
승인본이 없으면 확정 규약 10절에 따라 처음부터 재시작하고 경고를 남깁니다. 해당 작업의 allow_restart_from_scratch=false는 더 엄격한 보류 정책이며, 재개 완료에는 started_from_scratch=true와 실제 step 증가가 필요합니다.
Pod Running, owner 선점, RR Done, heartbeat만으로 COMPLETED로 처리하지 않습니다.
이 진행 정보의 생산자와 AWS 실제 연결은 아직 별도 통합 대상입니다.
기존 progress가 없는 레코드는 RESUMING에 머물며 자동 성공으로 간주하지 않습니다.

## 제한 정책 (2026-11-09 로컬 구현)

- 일시적 DynamoDB/Kubernetes API 오류는 같은 단계에서 총 3회(최초 포함). 시도 전 기록하며, 리더 교체·응답 유실도 보수적으로 시도 1회로 계산한다. 정상 조회 반복은 재시도 횟수에 포함하지 않으며 단계 시각을 연장하지 않는다. 영구 오류는 즉시 HOLD. SDK 내부 재시도는 꺼 이중 재시도를 방지한다.
- 단계별 대기 기본값: 소유권/세대 전환·완료 기록 300초, 옛 실행 종료 900초, 재제출 900초, 복원·실제 학습 진행 확인 1800초. 정책 예시값으로 retry_policy에서 변경 가능하며 체크포인트 문서의 확정 시간으로 간주하지 않는다. 초과 시 HOLD. HOLD는 요청 취소·이미 시작한 relocator 작업의 중단을 뜻하지 않으며 자동 새 세대 제출을 멈춘다.
- 작업 전체 자동 복구 최대 3회. fencing retry_count를 조건부로 검사하고 세대 전환과 한 번만 증가시킨다. 4번째는 `retry_limit_reached` 사유의 `HOLD`로 기록하며 신규 요청이나 세대 전환을 하지 않는다. 3번째 복구 진행 중 재조회·재처리는 허용한다.
- Kafka 결과 outbox는 삭제하지 않는다. 전송 실패 시 5→10→20초…최대 300초 간격으로 재전송한다. 전송 시도·다음 시각은 별도 저장하며, 이미 완료된 학습 복구를 다시 수행하지 않는다. 결과 event_id는 동일하므로 수집기는 중복 제거해야 한다.
- HOLD 알림은 구조화 로그와 recovery.action 사건으로 내보낸다. Slack 직접 전송은 없고 모니터링/수집기 알림 연결이 필요하다. Kafka 장애 중에는 사건이 쌓이므로 로그 기반 알림 경로를 따로 확보해야 한다.
- DB 자체 장애로 시도 기록을 저장할 수 없으면 외부 복구 동작을 실행하지 않는다. DB 연결 상태 확인과 Lease/Watchdog 폴링은 상시 감시이며 3회 중단 대상이 아니다.
- 이 정책은 복구 컨트롤러 범위다. EKS ckpt-init의 S3 다운로드·체크섬 검증 재시도, relocator 내부 API 호출 및 단계별 취소 정책은 각 담당 구현과 별도로 맞춰야 한다.

## 2026-11-09 체크포인트·장애 복구 규약 대조 보완

- 승인본이 전혀 없는 복구는 규약 10절대로 처음부터 재시작합니다. 불완전한 승인 필드는 계속 HOLD하고, 일시 다운로드 실패를 승인본 없음으로 취급하지 않습니다. 확인된 코드 7 손상은 아래 fallback 정책으로 구분합니다. 더 엄격한 작업별 `allow_restart_from_scratch=false`도 지원합니다.
- 복원 기준은 CLAIMED에서 고정합니다. 승인본 없음의 기준은 `resume_gen=null`, `resume_step=0`이며, 진행 신호 `started_from_scratch=true`와 실제 첫 step 증가가 있어야 완료합니다.
- 경고 `checkpoint_warning=NO_APPROVED_CHECKPOINT_RESTART_FROM_SCRATCH`는 영속 inbox와 최종 recovery.action에 보존합니다. 이것은 새 승인 체크포인트를 임의로 만드는 동작이 아닙니다.
- 작업당 자동 복구 한도는 `retry_policy.max_recovery_attempts`로 설정하며 기본 3회입니다. 세대 전환의 조건부 갱신에도 같은 상한을 사용하고, 진행 중인 마지막 허용 시도의 재처리는 계속 허용합니다.
- relocator는 Pod 조회 권한 403을 이전 실행 종료로 인정하지 않습니다. 실행기 자격증명에 해당 namespace의 Pod 조회가 필요하며, 실제 Pod 0개 확인 또는 별도 검증한 운영자 종료 증거가 있어야 다음 단계로 갑니다.
- 종료를 대신하는 클러스터 펜싱 증거는 문서상 합의 대기이므로 자동 승인하지 않습니다. SDC 이전 정상본 판단·예비 소진 승격 신호·사전 체크포인트 handshake는 추가 합의/연동 대상으로 유지합니다.

## ckpt-init 종료 사건과 판단 (2026-11-09 로컬 구현)

기존 fault_topic(`gpu.fault`)의 원본/payload 봉투에 다음 필드를 전달한다. 이는 컨트롤러 측 수신 계약이며 **실제 EKS 탐지기 생산자 연결·팀 사건 스키마 합의 완료를 뜻하지 않는다.** 컨트롤러의 EKS API 접근 권한·Slack 전송은 추가하지 않았다.

```json
{
  "event_id": "ckpt-init-<stable hash>",
  "component": "ckpt-init",
  "exit_code": 7,
  "job_id": "job-7",
  "generation": 2,
  "cluster": "eks-a",
  "node": "gpu-node-1",
  "jobset_uid": "<verified current JobSet UID>",
  "pod_uid": "<observed Pod UID>",
  "category": "app",
  "checkpoint": {"generation": 1, "step": 1200}
}
```

`checkpoint`는 실제 다운로드에 사용한 승인본의 세대/step이며 코드 7에서 필수다. `generation`(실행 세대)과 다를 수 있다. exit_code만 있는 메시지나 로그 문자열로 실행 권한을 바꾸지 않는다. bool·미지원 종료 코드는 수신 검증에서 거부한다. 코드 7의 실패 복원점이 누락되거나 현재 복원 기준과 다르면 승인본을 격리하지 않고 HOLD한다. 잘못된 사건의 별도 DLQ는 후속 작업이다.

| 종료 코드 | failure_class | 기본 판단 |
|---|---|---|
| 2 | GENERATION_MISMATCH | HOLD. 현재 실행 세대와 다르면 STALE. 세대/owner 선점 강행 안 함 |
| 3 | OWNER_CONFLICT | HOLD. owner를 지우거나 덮어쓰지 않음 |
| 4 | TRANSIENT_CONNECTION / INIT_NON_TRANSIENT_FAILURE / INIT_FAILURE_DETAIL_INVALID | transient=true 또는 힌트 미제공인 기존 생산자는 현재 JobSet 동일성 확인 후 제한된 RETRY_GROUP. 명시적 false 또는 형식 오류는 HOLD |
| 5 | CONFIG_MISMATCH | 신원 검증 후 세대 +1·owner 해제·HOLD. 자동 재제출 안 함 |
| 6 | REGISTRATION_MISSING | HOLD. fencing 항목을 생성하지 않음 |
| 7 | CHECKPOINT_CORRUPT | 손상 승인본 격리 → prev_approved 복원, 없거나 손상 시 처음부터 학습. 기존 재시도 한도 유지 |

코드 4·7은 fencing의 현재 세대와 실행 클러스터, 현재 JobSet UID를 확인한다. 복구 중이면 fencing.new_jobset_uid, 정상 첫 실행이면 recovery_table의 job 메타데이터 `jobset_uid`·`placement_generation`·`cluster`를 사용한다. 증거가 없거나 일치하지 않으면 HOLD한다. 코드 4는 다른 recovery_id의 잠금을 빼앗지 않는다. 코드 7은 현재 새 JobSet UID와 복원 기준이 확인되고 단계가 NEW_RUN_SUBMITTED/RESUMING일 때에 한해 기존 잠금을 조건부 인계하고 다음 세대로 복구한다.

### Kafka job.init_failed 입력

복구 컨트롤러는 `job.lifecycle`을 함께 구독하며 `job.init_failed`와 안전망용 `job.failed`를 inbox에 저장한다. `job.submitted`(Backend, 원본 해시)·`job.placement`(감시기, 실제 배치)는 recovery_table `job#ID` 등록에 쓴다(`integrations/job_registration.py`, GPU-276). 다른 작업 사건은 오프셋만 커밋한다. Watchdog의 장애 수신 시각은 기존 장애 토픽으로만 갱신한다. 생산자는 발행과 S3 재전송에 동일한 envelope event_id를 사용하고, payload에 pod_uid·jobset_uid·exit_code·reason과 실제 시도한 checkpoint_gen·checkpoint_step을 넣는다. 코드 4·7은 현재 배치 신원과 펜싱을 다시 검사한다. 운영에서 생산자와 토픽 접근 권한을 함께 검증한다.

### 최초 실행 UID와 일시 오류 힌트 (GPU-322, 2026-11-30)

- 첫 실행의 manager JobSet UID는 관리 감시기의 `job.placement` → `JobRegistry` →
  `recovery_table job#<job_id>`의 `jobset_uid`·`placement_generation`·`cluster` 경로를 대조 원본으로 사용한다.
  Pod의 로컬 워커 JobSet UID와 관리 JobSet UID를 같은 것으로 간주하지 않는다.
- `job.init_failed` 생산자도 동일 관리 실행의 UID를 제공해야 한다. 최초 실행에서 이를 전달하는
  생산자 연결이 아직 없으면 `jobset_uid`를 비워 보낼 수 있으나 결과는 `INIT_IDENTITY_MISSING/HOLD`다.
  컨트롤러가 현재 배치 UID를 누락 사건에 자동 채워 넣거나 UID 검사를 생략하지 않는다.
- UID가 있어도 해당 세대·클러스터의 등록 배치와 불일치하거나 배치 기록이 없으면
  `INIT_IDENTITY_UNVERIFIED/HOLD`다. 첫 실행에서는 fencing.owner가 같아도 배치 cluster 불일치를 무시하지 않는다.
  배치 생산자 신뢰는 기존 Kafka 인증/접근 계약에 의존하며 문자열 source만으로 인증됐다고 보지 않는다.
- 코드 4의 `payload.detail.transient`가 명시적인 JSON boolean `false`이면
  `INIT_NON_TRANSIENT_FAILURE/HOLD`로 권한·설정 확인을 요청한다. 현재 실행 신원이 검증되면
  세대를 한 번 올리고 owner를 해제해 기존 사이드카의 STOP을 유도한다. 승인본·retry_count는
  유지하고 RR은 생성하지 않는다. S3 403을 단순 연결 재시도로 반복하지 않는다.
- `true`는 기존 제한된 그룹 재시도와 UID 검증을 유지한다. `detail` 또는 `transient`가 없으면
  기존 생산자 호환을 위해 코드 4 정책을 유지한다. 제공했는데 null/문자열/숫자 등 잘못된 형식이면
  `INIT_FAILURE_DETAIL_INVALID/HOLD`다. 형식 오류도 저장 후 offset을 커밋하므로 파티션을 막지 않는다.
- UID 누락은 transient 판단보다 우선하며 옛 세대는 STALE로 처리한다. 코드 7의 손상본 fallback은
  transient=false 때문에 막지 않는다. 두 필드가 같은 False라는 이유로 오류 종류를 섞지 않는다.
- HOLD는 자격 증명을 고쳤다고 자동 해제되지 않는다. 생산자 UID 전달·실제 S3 권한 수정 및
  운영 재개는 담당자 연결이 필요하며 이번 변경은 AWS IAM이나 학습 이미지 수정이 아니다.

### Pod 상태 수집 어댑터

`init_failure.collect(pod, cluster=..., job_id=..., generation=..., jobset_uid=..., checkpoint=...)`는 신뢰된 탐지기에서 호출할 순수 변환 함수다. `training` Pod의 job/generation 레이블을 검증하고 `status.initContainerStatuses[name=ckpt-init].state.terminated.exitCode`를 읽는다. 성공·실행 중·lastState의 과거 실패는 사건으로 만들지 않는다. Pod UID·컨테이너 종료 정보로 안정된 event_id를 만든다. GPU-120의 termination-log JSON은 현재 terminated.message에서 읽는다. 종료 코드는 Kubernetes의 exitCode를 기준으로 하고, 코드와 일치하는 reason을 init_reason에 남긴다. checkpoint_gen과 checkpoint_step은 실제 복원을 시도한 승인본의 값이며 유효한 쌍만 checkpoint로 전달한다. detail에서는 boolean transient만 추출해 코드 4의 재시도 여부를 판단한다. SDK 오류 문자열·응답 본문·소수 시간 등 다른 detail 필드는 이 어댑터의 inbox에 복사하지 않는다. 메시지가 없는 이전 이미지에 한해 신뢰된 생산자가 전달한 checkpoint 인자를 사용할 수 있다.

**생산자가 Pod → Job → JobSet의 ownerReference/UID를 검증해야 한다.** 함수의 jobset_uid 인자만으로 소유 관계를 검증했다고 볼 수 없다. 생산자는 실제 복원 기준도 확인해야 하며 컨트롤러는 클라이언트 로그가 주장하는 승인본을 임의로 신뢰하지 않는다. Kafka 생산 ACL·생산자 인증·탐지기 배포는 담당 파트에서 연결한다. 이 함수가 EKS Watch를 시작하거나 자동 발행하지 않는다.

### 코드 7의 영속 차단

확인된 코드 7은 recovery_table에 `pk=checkpoint#{job_id}#{approved_gen}#{approved_step}`, `kind=checkpoint_block`, `blocked=true`를 멱등 기록한다. 승인본은 현재 fencing approved_gen/step 또는 복구 중 고정한 recovery_resume_gen/step과 같아야 한다. 기록 실패 시 성공으로 간주하지 않으며 외부 재배치도 시작하지 않는다.

새 claim에서 현재 승인본이 차단됐으면 prev_approved를 선택한다. 이전 승인본은 유효한 정수 세대/step 쌍, 현재 승인본보다 작은 global step, 세대 범위, 손상 차단 여부를 확인한다. 이전 승인본이 없거나 부적합하거나 이미 손상 확인됐으면 처음부터 학습한다. 일시 연결 오류나 권한/설정 오류는 손상으로 간주하지 않는다.

사용자 결정에 따라 CLAIMED 조건부 갱신에서 approved_gen/step을 이전 승인본으로 전환하거나, 처음부터 학습일 때 두 필드를 함께 제거한다. 승인본과 이전 승인본의 읽은 값·존재 여부를 모두 CAS 조건으로 검사한다. CLAIMED에서는 사이드카 승인을 허용하지 않으며, 다음 갱신에서 세대+1·owner 제거·retry_count+1을 수행한다. 선택 결과는 recovery_resume_gen/step·recovery_checkpoint_warning에 고정해 응답 유실/컨트롤러 재시작 후 재선택하지 않는다. 경고는 PREVIOUS_APPROVED_CHECKPOINT 또는 CHECKPOINTS_UNUSABLE_RESTART_FROM_SCRATCH다.

기존 ckpt-init은 approved_gen/step으로 복원하므로 새 환경변수나 CRD 필드를 추가하지 않는다. 실제 파일 존재·크기·체크섬·학습 설정 호환성은 ckpt-init에서 검증한다. 선택된 이전 승인본에서도 코드 7이 오면 그 승인본도 격리하고 다음 세대는 처음부터 학습한다. CLAIMED/진행 중 재처리에서 이미 선택된 기준이 새로 차단됐으면 동일 기준 재제출을 HOLD한다. 손상 기록과 prev_approved 필드는 자동 삭제하지 않는다.

복구 중 코드 7은 기존 recovery_id·phase·new_jobset_uid를 CAS로 검사해 잠금을 인계한다. 일반 장애 사건은 이 인계를 하지 않는다. retry_count는 유지하며 기존 최대 시도 횟수를 적용한다. 기존 복구는 권한 변경/옛 세대로 더 진행하지 못한다. 이미 제출된 relocator 작업을 자동 취소하는 것은 아니며, 새 요청도 옛 실행 종료 확인 후 재제출한다. 이 경로는 일반 HOLD의 수동 해제 정책과 별개다.

복구 완료 판정은 선택한 이전 승인본 복원 및 이후 step 증가, 또는 started_from_scratch=true 및 step>0을 요구한다. 새 세대·JobSet UID·배치 증거도 일치해야 한다. 실제 생산자·ckpt-init 이미지·AWS와의 통합 검증은 별도다.

### recovery.action 추가 필드

기존 event_id·job_id·state·generation·action·reason·checkpoint_warning을 유지하며 다음 필드를 항상 포함한다.

- `stage`: CKPT_INIT 또는 멈춘 복구 단계(예: CLAIMED, OLD_RUN_STOPPED, RESUMING). 시간 초과 시 HOLD로 바뀌기 전 단계를 보존한다.
- `retry_count`: fencing에서 확인한 학습 재실행 횟수. API 호출 횟수와 다르다. 확인하지 못했으면 null이며 0으로 추정하지 않는다.
- `exit_code`, `failure_class`: init 실패이면 구체적 코드/분류, 일반 사건이면 null.

DynamoDB Decimal 숫자를 JSON 정수로 변환하며 outbox 재전송은 복구 동작을 다시 실행하지 않는다. 모니터링/수집기는 이 사건을 소비해 alerts-gpu로 전달할 수 있으나, 소비자 스키마 반영·Slack 경로는 별도 연동이다. 컨트롤러에서 Slack을 직접 호출하지 않는다.


## 배치·복원·첫 step 증거 v1

현재 작업 메타데이터의 progress만으로는 완료하지 않습니다. [evidence-contract.md](evidence-contract.md)의 버전·기록 주체·시각·실행 동일성 검사를 적용합니다. EvidenceWriter API 및 조건부 projection은 로컬 구현했으며 실제 생산자·인증 채널/IAM·AWS 연결은 미완료입니다. 재개 대기 30분은 제출/재개 단계 전환으로 초기화하지 않습니다.


## 회수 예고의 현재 처리 (ADR-19, 11/10)

노드 단위 evacuate_preemptive(legacy spot_interruption 포함)는 기존 moveToSpare 경로를 사용한다.
대상 node가 필수이며 CLAIMED → 세대 증가·owner 비움 → RelocationRequest 순서를 유지한다.
relocator가 회수 예정 노드를 격리하고 옛 실행 종료를 확인한 뒤 같은 클러스터에 재제출한다.
새 학습은 마지막 승인 체크포인트에서 재개하므로 승인 이후 계산은 다시 수행한다.
마지막 저장·승인 후 세대를 증가시키는 PLANNED_MIGRATE 절차는 향후 확장으로 보류한다.
예비 소진의 타 클러스터 자동 승격은 이 변경에 포함하지 않는다. 이미 HOLD인 사건도 자동 재개하지 않는다.
Kafka 토픽·사건 필드는 바꾸지 않으며, source=spot 또는 legacy fault_type은 요청 reason=spot으로 전달한다.

### HOLD 사건 이름 (2026-11-10)

Kafka 토픽은 `recovery.action`, 복구 보류 사건의 봉투 `type`은 `recovery.held`로 정한다.
모니터링 매핑 `suggested_action=hold → action=HOLD → RelocationRequest 없음`을 따른다.
분류기 입력 `gpu.fault`의 `fault.held`와 구분한다. 단계 제한 시간/API 오류/Watchdog 등으로
컨트롤러가 HOLD를 결정한 경우도 같은 이름을 쓰며 구체적 이유와 단계는 payload에 남긴다.
기존 REVIEW 상태도 보류 사건으로 분류한다. NEEDS_CONFIG_FIX/REJECTED는 HOLD로 분류하지 않는다.

봉투 필드: `schema_version=1`, `event_id`, `type`, `occurred_at`(UTC ISO 8601),
`source=recovery-controller`, `job_id`, `generation`, `cluster`, `node`, `payload`.
기존 최상위 결과 필드는 호환을 위해 유지한다. payload에는 기존 결과 필드와
`source_event_id`, `recovery_id`(현재 구현의 원본 event_id), `dedup_key`를 넣는다.
`event_id`는 기존 `{원본 event_id}:result`를 유지하며 `occurred_at`은 최초 outbox 발행 준비 시
영속 기록하고 Kafka 재전송에서도 보존한다(정확한 HOLD 전이 시각과는 구분).
다른 최종 판단은 `recovery.decided`로 기록한다. 이 변경은 제출 단계 사건을 새로 발행하지 않는다.

HOLD는 새 세대나 재배치 요청을 만들지 않는다. outbox 재전송도 복구를 다시 실행하지 않는다.
PostgreSQL의 기존 text `type` 컬럼에 저장하는 계약이며 컬럼 추가는 필요 없다.
현수 수집기 허용 목록과 태림 알림 쿼리에 `recovery.held` 반영은 별도 연동 확인이 필요하다.
Slack 직접 전송은 구현하지 않는다. Kafka 접속 예시는 .40/.41/.42 세 브로커가 이미 반영돼 있다.

### 종료 대기 HOLD 이후 같은 복구 재개 (11/10 로컬 구현)

종료 대기 제한 시간 초과로 HOLD된 REQUESTED/GENERATION_ADVANCED 사건만 추적한다.
기존 relocation_request가 있어야 하며 설정 오류·API 실패·분류기 hold·복원 실패·재개 시간 초과는
이 경로로 해제하지 않는다. observe 모드와 Watchdog 보류 중에도 해제하지 않는다.

relocator가 fencing에 기록한 OLD_RUN_STOPPED/NEW_RUN_SUBMITTED/RESUMING을 강한 일관성으로 읽고,
동일 recovery_id, 현재 세대, recovery_from_gen/recovery_to_gen을 대조한다.
제출 이후 단계는 new_jobset_uid도 요구한다. RR status나 어노테이션 자체를 증거로 읽지 않는다.
사람의 종료 승인·실제 종료 증거 검증과 OLD_RUN_STOPPED 작성은 relocator 책임이다.
복구 컨트롤러는 그 권한 있는 기록을 확인해 기존 요청의 추적·복원·step 검증을 이어간다.
세대 증가·새 RR 생성·retry_count 변경/초기화는 수행하지 않는다.

중단 이후 제출 대기(15분) 또는 재개 확인(30분) 예산은 검증된 후속 단계를 최초 관측할 때 한 번 시작하고
DB에 보존한다. 재조회/리더 교체로 연장하지 않는다. 후속 단계에서 다시 HOLD되면 자동 재해제하지 않는다.
종료 대기 공통 stop_wait_*의 기록·컨트롤러 소비는 아래 후속 연결을 따른다. relocator 소비와 실제 증거 시각 연동은 별도다.
조회 오류는 HOLD를 유지한 채 5초부터 최대 300초까지 간격을 늘려 재조회한다.
hold_resume_history에 복구 ID·세대·이전 사유·관측 단계·시각·확인 주체를 기록한다.
이는 사람의 승인자 감사 기록을 대신하지 않으며 수동 승인 RBAC는 relocator/운영 계약에서 관리한다.

미전송 HOLD 결과는 pending_results에 보존하고 활성 복구 중에도 재전송한다.
첫 결과 ID는 {원본 event_id}:result, 재개 후 결과는 :result:1 등 result_sequence 접미사를 사용한다.
같은 결과의 재전송 ID·시각은 고정하되 HOLD와 이후 완료를 서로 다른 사건으로 적재한다.
기존 HOLD 결과의 published=true 때문에 이후 완료 사건이 누락되지 않도록 발행 상태를 분리한다.
실제 DynamoDB·수동 승인·Kafka/EKS 통합 검증과 배포는 별도다.

## 컨트롤러 측 후속 연결 (11/10)

### 공통 종료 대기 시각

세대 증가·owner 제거·retry_count 증가와 같은 조건부 UpdateItem에
`stop_wait_started_at`과 `stop_wait_deadline`을 함께 기록한다. 값은 UTC Unix 초(Number),
기본 deadline=시작+900초이며 retry_policy.stop_timeout_seconds를 사용한다.
동일 recovery_id의 재처리에서는 변경하지 않고 새 복구의 세대 전환 때 교체한다.
JobSet 재제출·승인본·owner 선점·완료 처리는 이 두 시각을 초기화하지 않는다.

컨트롤러는 이를 event 항목에도 보존한다. 종료 대기 마감 판단은 같은 복구 ID·세대의 펜싱 항목을 강한 일관성으로 읽어 적용한다. 종료 확인 이후에는 다음 단계의 시간 제한을 적용한다.
단계 전환/프로세스 재기동으로 마감을 늦추지 않는다. 두 값이 일부만 있거나 잘못됐으면 HOLD한다.
기존 필드가 전혀 없는 진행 건은 기존 로컬 단계 시각을 사용하며 시간을 임의로 소급 생성하지 않는다.
relocator의 공통 deadline 읽기 변경은 성모님 작업이며, 그 변경 전에는 양쪽 타이머 통일 완료가 아니다.

### 펜싱 테이블의 학습 진행 입력 어댑터

`integrations/fencing_input.py`는 현수님 제안 경로의 컨트롤러 수신부다. 기본 비활성이다.
별도 설정 fencing_progress_input.enabled=true 및 producer_contract_confirmed=true가 있어야 동작한다.
실제 생산자 조건부 쓰기·IAM·필드 계약을 확인하기 전에는 켜지 않는다.
IAM 권한을 생성하거나 임의 Kafka 본문을 신뢰하는 변경은 하지 않았다.

제안 속성 `recovery_training_evidence`는 fencing 항목 안의 Map이며 아직 외부 확정 스키마가 아니다.
Map에는 evidence-contract.md의 progress 메시지를 넣고 producer·received_at은 넣지 않는다.
GPU-254의 `jobset_uid`는 relocator가 기록한 **관리 클러스터 JobSet UID**다.
사이드카는 자기 작업·세대로 계산한 이름과 fencing.new_jobset_name을 확인하고 관리 UID를 사용한다.
이 비교는 보고 Pod 소속의 독립 검증이 아니다. 상세 신뢰 경계와 관측 ID 규칙은
[evidence-contract.md](evidence-contract.md#gpu-254-관리-jobset-uid와-생산자-연결)를 따른다.
사이드카는 generation·owner·recovery_id·new_jobset_uid 및 허용 phase를 조건으로 전체 Map을 쓰고 실제 학습 복원·첫 업데이트
완료를 보고해야 한다. 컨트롤러가 만든 성공 값이나 init 다운로드 성공으로 대체하지 않는다.

어댑터는 강한 일관성 읽기로 현재 job_id·복구 ID·세대·owner·JobSet UID를 대조한 뒤
EvidenceWriter에 producer=training으로 연결한다. 이 이름의 신뢰는 외부 IAM/속성 쓰기 계약에서
오며 설정 확인 플래그 자체가 AWS 인증·조건부 쓰기를 보장하지 않는다.
EvidenceWriter는 fencing을 재조회해 조건과 복원 기준·시각·진행 step을 다시 검증하고
기존 recovery_table projection에 조건부 기록한다. 배치 증거·등록된 job이 없으면 완료하지 않는다.
DynamoDB Decimal 정수 변환, 중복 수신 시각 보존, 지연/옛 세대/가짜 producer 거부를 적용한다.
조회/형식/쓰기 오류는 증거로 수락하지 않고 5초부터 최대 300초까지 backoff한다.
기존 복구 제한 시간을 연장하지 않으므로 증거가 끝내 없으면 HOLD한다.

### 이번 변경의 경계

참여 EC2 수집/배치 기록 생산자, 예비 용량 신호와 자동 타 EKS 승격,
사이드카 실제 증거 쓰기·IAM, relocator 공통 deadline 소비, AWS/EKS 운영 장애 시험은
다른 담당자와의 실제 연동이 남아 있다. 직접 EC2 호출·종료 권한을 추가하지 않았다.
로컬 컨트롤러 테스트 145개 통과. push·이미지 게시·클러스터 적용·AWS 통합 검증 전이다.

## GPU-120: Data #33 연동 및 사용자 취소

- `gpu.fault`와 `job.lifecycle`을 함께 구독한다. lifecycle 중 `job.init_failed` 및 `job.failed`를
  영속 inbox에 저장한 다음 offset을 커밋한다. 이 사건으로 모니터링 Watchdog를 갱신하지 않는다.
- Data #33의 v1 봉투(event_id/job_id/generation/cluster/node)와 payload의
  exit_code/reason/rank/checkpoint_gen/checkpoint_step을 읽는다. checkpoint 값은
  최신 포인터 추측이 아닌 실제 실패 복원점이어야 한다.
- **생산자 추가 필요:** payload에 실제 `pod_uid`, `jobset_uid`를 넣어야 한다.
  Data develop 6a79baa의 failure_info에는 아직 없으므로 그 형식은 저장 후
  INIT_IDENTITY_MISSING/HOLD한다. UID를 추측하거나 현재 배치 값으로 채우지 않는다.
  누락 사건도 저장 후 커밋하여 같은 파티션의 다음 사건을 막지 않는다.
- `job.cancelled`, `job.stopped`는 새 복구를 시작하지 않는다. 배치 전 사용자 `job.cancelled`만 클러스터가 비어 있을 수 있다. 빈 문자열은 null로 정규화하고 `event_id`는 항상 필수다. 이 취소는 워커가 배정된 실행이나 활성 RR을 취소하지 않는다. 형식이 잘못된 취소 입력은 거부 로그를 남기고 offset을 커밋하며, 정상 입력의 저장 실패에서는 offset을 커밋하지 않는다.
  `job.failed`는 아래 안전망으로 영속 저장하되 자동 복구를 시작하지 않는다.
  사용자 취소 주석/사건 생성은 Backend·감시기 소관이다. job.failed 요약만으로
  하드웨어 장애를 추정하지 않으며 자동 복구에는 분류된 gpu.fault가 필요하다.
- STOP 75를 종료 증거나 복구 트리거로 사용하지 않는다. 옛 실행 종료 확인과
  OLD_RUN_STOPPED는 relocator의 기존 계약을 유지한다.

### POD-002 복원 및 진행 증거

기존 Store.claim은 손상 체크포인트를 차단하고 이전 승인본을 선택한다. fallback일 때
승인 포인터 snapshot 및 실행 권한 조건으로 approved_gen/approved_step을 이전 승인본으로
전환하고, 이전 승인본도 없거나 차단됐으면 제거한다. 따라서 approved_*만 읽는 ckpt-init도
선택된 복원점을 받는다. recovery_resume_*는 컨트롤러의 검증 기준으로 함께 고정한다.
추가 세대 실행마다 retry_count +1이며 단순 포인터 선택은 별도 시도를 소비하지 않는다.

진행 사실은 trainer가 생성하고 rank 0 사이드카(데이터)가 fencing의
recovery_training_evidence Map에 조건부 기록하는 기존 제안을 사용한다.
조건에는 generation·owner·recovery_id·new_jobset_uid 일치를 포함해야 한다.
컨트롤러 FencingProgressInput이 읽어 EvidenceWriter(producer=training)로 recovery_table에
투영한다. 형식은 evidence-contract.md의 progress 예시를 따른다.
사이드카에 recovery_table 직접 쓰기 권한을 주지 않는다. 생산자 구현·제한된 IAM 검증 전에는
fencing_progress_input.enabled 및 producer_contract_confirmed를 켜지 않는다.
배치 증거 입력도 별도로 필요하며 이 PR은 실제 EKS/Kafka 종단 간 배포 완료를 뜻하지 않는다.


## GPU-120: job.failed 안전망과 복구 기록 연결

Kafka의 분류기 사건과 `job.lifecycle`의 `job.failed`는 각자 기존 스키마와
이벤트 ID를 유지한다. 컨트롤러는 수신을 영속 저장한 뒤 오프셋을 커밋한다.

- `job.failed`가 먼저 도착하면 최초 수신 시각 기준 300초(기본
  `job_failed_wait_seconds`)를 기다린다. 중복 수신이나 리더 재시작은 마감을
  갱신하지 않는다.
- 작업 ID·세대·클러스터가 같고, 영속 수신 시각이 대기 창 안인 분류기 후보
  중 최초 영속 수신 시각(created_at)이 가장 이른 한 건에 연결한다. 같은 시각은
  event_id 오름차순으로 결정한다. 노드 일치를 요구하지 않는다. 먼저 온 사건이
  이미 결과 발행·연결을 마쳤으면 다음 후보로 바꾸지 않고 그 사건에 참조 연결한다.
  기존 ambiguous_job_failure HOLD도 같은 규칙으로 재평가하여 기존 복구 연결로 닫는다.
- 연결 시 DynamoDB 트랜잭션으로 분류기 사건에 실패 ID와 최초 수신 시각·마감을
  기록하고, `job.failed`는 재수신을 식별할 영수증으로 전환한다. 영수증은
  별도의 복구 판단이나 결과를 발행하지 않는다. 실제 복구 판단, RR, 펜싱의
  `recovery_id`는 기존처럼 분류기 사건 ID를 사용한다.
- 분류기 사건이 먼저 와도 복구 실행은 즉시 진행한다. 확정된 HOLD는 즉시 Kafka에
  발행하고, 아직 연결된 실패가 없으면 job_failed_event_id를 null로 남긴다.
  REJECTED나 RECOVERED 결과는 연결 대상이 없으면 대기 창 끝까지 발행만 미룬다.
  창 안에 수신된 실패는 발행 전에 한 번 더 확인한다.
- `recovery.decided`와 `recovery.held` payload에 `fault_event_id`,
  `job_failed_event_id`, `recovery_id`를 담는다. 연결되지 않은 원본 ID는 null이다.
  이미 발행을 시도한 결과는 같은 ID로 새 payload를 만들지 않는다.
- 창 안에 관련 사건이 없으면 `unclassified_job_failure`로 HOLD한다. 같은
  세대의 init 실패가 이미 있으면 안전망 HOLD를 생략하고, 이전 세대는 STALE로
  닫는다. DB 조회 실패는 관련 사건 부재로 해석하지 않는다. 이 안전망은 새
  JobSet이나 세대를 만들지 않으며, 뒤늦은 분류 사건의 독립 실행을 막지 않는다.

## GPU-297: 다중 노드 장애 RR 멱등성

노드 재배치 `excludeNodes`는 복구 컨트롤러가 옛 세대 placement의 primary 노드 소속을
`Store.claim` 이전에 확인한 뒤, 동일 event_id의 DynamoDB inbox
`exclude_nodes_snapshot`에 조건부 최초 저장한다. 같은 복구 요청을 재시도하거나
컨트롤러가 교체되어도 저장된 목록을 다시 사용한다. 따라서 RR spec 409 비교에서
나중에 도착한 장애 노드 때문에 기존 불변 spec이 달라지지 않는다.
옛 배치와 사건이 불일치하면 세대 증가 전 HOLD한다. 세대 증가 이후에도
`RecoveryBlocked`가 발생하면 펜싱 세대를 되돌리지 않고 HOLD로 남긴다.
RR 생성 후 추가 장애는 이 RR의 spec을 변경하지 않으며 별도 후속 처리가 필요하다.


자동 복구 횟수는 현재 복구 세대가 완료 처리된 후, 그 세대의 승인 체크포인트가
`recovery_resume_step + checkpoint_every_steps` 이상일 때 세대당 한 번 초기화한다.
`checkpoint_every_steps`는 Backend `job.submitted` payload의 선택적 양의 정수다.
입력이 없는 작업에는 기존 제한을 유지한다. 분류기의 step 지표나 이전 세대 승인은
사용하지 않는다. 컨트롤러가 완료 작업을 주기적으로 점검하고 다음 복구 판단 전에도
조건을 확인한다. `recovery_attempts_total{job_id}`에는 초기화와 독립적인 누적값을 노출한다.

### HOLD 증거 진단 스냅샷

기존 `recovery_table`의 `event#<event_id>` 항목에 `hold_diagnostic` 맵을
HOLD 상태 전환과 같은 조건부 갱신으로 기록한다. 유지 중인 HOLD에 다시 저장해도
스냅샷과 이력은 그대로이며, 진행 상태를 거쳐 새로 HOLD하면 최신 스냅샷을 교체하고 같은 조건부 갱신에서 `hold_history`에 한 건 추가한다. 기존 최신 스냅샷만 있는 레코드는 첫 재진입 시 그 스냅샷을 이력의 첫 항목으로 보존한다.
여기에는 단계, 필요한 증거(확인할 수 없으면 null), 마지막 판정, 기록 시각(Unix 초),
알려진 세대 및 RR 이름만 저장한다. 일반 조회 결과나 증거 원문은 복제하지 않는다.
이 값은 진단용이며 재제출 또는 자동 재개 권한으로 사용하지 않는다.

샘플: `examples/hold-diagnostics.example.json`.
`python tools/inspect_holds.py --records-file examples/hold-diagnostics.example.json --job-id example-job`
으로 AWS 접근 없이 조회할 수 있다.

### 첫 관리 JobSet 신원과 비일시적 init 실패 (GPU-345, GPU-322)

job-watcher의 세대 1 `job.placed`에서 이름·UID·클러스터를 job 항목의
`initial_jobset_identity`에 별도로 기록한다. 기존 세대의 실제 배치와 노드 목록은
`job.placement`로 유지한다. 초기 신원은 현재 펜싱 세대와 클러스터가 일치하고
실제 배치가 아직 없을 때 대조에 사용한다. 수신된 실패 이벤트에 UID가 없으면
등록된 UID를 대신 채우지 않는다.

코드 4의 `detail.transient=false`와 code 5 설정 불일치는 분류기 대기를 건너뛰고 HOLD한다. 신원 검증 후에는 아래 stop-only 펜싱을 수행한다. 필요한
신원이 검증되지 않으면 신원 미확인으로 HOLD하고, 비교값이 늦게 등록되면 같은
사건을 다시 대조한다. 개별 실패를 위임하거나 재시작하지 않는다. 뒤따르는 같은
작업·세대·클러스터의 분류기 재시작 제안은 이미 받은 비일시적 보고 때문에 HOLD하며
관련 사건 ID를 남긴다. 이미 시작한 복구를 이 규칙으로 소급 취소하지 않는다.

HOLD 결과인 `recovery.action`의 `recovery.held`는 `reason`, `reason_code`,
`stage`와 함께 `hold_diagnostic`(최신 진입 진단) 및 `hold_history`(시간순
진입 이력)를 보낸다. 두 필드는 결과 봉투의 payload와 기존 평면 필드에 동일하게
들어간다. 기존 레코드에서 이력이 없으면 최신 진단을 첫 항목으로 보낸다.
진단이 없으면 null, 이력이 없으면 빈 배열이다. 이전에 발행된 결과는 재발행하지
않는다. 수집기와 조회 API는 Kafka에서 받은 필드를 저장하고 내려줄 수 있다.

### 같은 실행의 init/infra HOLD 연결 (GPU-191)

`cluster/job_id/generation`이 같고 아직 재개하지 않은 비일시적 ckpt-init 실패와
분류기의 `source=pod/category=infra/suggested_action=hold`를 하나의 열린 HOLD에 연결한다.
첫 HOLD의 원인·진단 이력·사건 ID를 유지하고, 후속 사건은 원본을 보존한 채
`IGNORED/related_hold_evidence`, `related_event_id=<첫 HOLD ID>`, `related_hold_reason`으로 기록한다.
후속 결과는 `recovery.decided`로 내보내며 `recovery_hold_total`을 늘리지 않는다.
부모에는 `related_hold_event_ids`를 남긴다. 이미 발행된 알림/지표를 소급 취소하지 않는다.

분류기가 먼저 온 경우에도 검증된 init 근거를 부모에 별도로 보존하므로 환경 수정 후의
명시적 운영자 재검토 경로는 유지된다. 근거 연결만으로 HOLD를 풀거나 재제출하지 않는다. 검증된 비일시 init 근거가 연결되면 부모 HOLD ID로 아래 stop-only 펜싱을 수행한다.
새 작업·세대·클러스터, 서로 다른 것으로 명시된 Pod/JobSet/노드, 신원 미확인 init,
다른 종류의 HOLD, 이미 재개·종료·은퇴한 HOLD는 합치지 않는다. 기존 이력이 여럿이라
연결 대상을 특정할 수 없는 경우에도 별도 판단한다.

`kind=hold-group` 항목은 recovery_table의 내부 연결 인덱스다(장애/복구 권한이 아님).
조건부 anchor 쓰기로 최초 HOLD를 직렬화하고, 부모의 열린 HOLD 상태와 자식의 현재 상태를
트랜잭션으로 확인한 뒤 연결한다. 읽기 실패·경합을 '연관 없음'으로 해석해 중복 HOLD로
전환하지 않는다. 연결 이후의 HOLD polling에는 inbox 전체 스캔을 추가하지 않는다.

### 영구 init 실패의 중단 전용 펜싱

- 대상: 신원이 검증된 `ckpt-init` code 4 + JSON `detail.transient=false`, 또는 code 5 설정 불일치.
  code 2/3(세대·owner 충돌), code 6(등록 없음), 신원 누락·미확인 사건은 다른 실행을 멈추지 않는다.
- 현재 generation·owner 및 기존 복구 잠금을 CAS로 검사하고 `generation=old+1`, owner 해제,
  `recovery_phase=GENERATION_ADVANCED`, `init_failure_stop`을 한 번에 기록한다. 현재 새 실행의
  init 실패라면 `NEW_RUN_SUBMITTED/RESUMING`과 해당 JobSet UID가 맞을 때만 이전 복구에서 넘겨받는다.
  이미 같은 세대에서 진행 중인 다른 복구는 덮어쓰지 않는다.
- 이 단계는 `HOLD`와 retry_count·승인본을 유지한다. 기존 `restartInPlace` RR을 생성해 옛
  관리 JobSet/Workload 정리를 요청하되, 복컨은 첫 `recovery-stop-recorded` ACK를 보류한다.
  재배치기는 기존 첫 ACK 장벽에서 대기하므로 새 JobSet을 만들 수 없다. 별도 action이나
  사용자 취소 의미를 추가하지 않으며, RR 원본·배치 검증 실패는 정리 대기로 남긴다.
  사이드카가 세대 불일치를 확인해 STOP 파일을 쓰는 기존 경로를 사용한다. **쓰기 성공은
  실제 trainer 종료·Pod 삭제·OLD_RUN_STOPPED 증거가 아니다.** step 정체나 DynamoDB 단절은
  즉시 종료를 보장하지 않는다. 재배치기의 종료 status를 검증·DB 기록한 뒤에도 ACK는 보내지 않는다.
  `worker_stop_input`의 읽기 전용 API로 source/seen 클러스터 전체에서 옛 JobSet·Workload·Pod가
  사라졌는지 별도로 확인해야 `init_cleanup_state=STOP_CONFIRMED`로 기록한다. 자기 펜싱만으로
  GPU 예약 반환을 확정하지 않는다. 워커 조회 실패/잔여 Pod는 계속 HOLD하고 재검토를 노출하지 않는다.
  종료 마감은 최초 중단 요청 때 고정하며, 만료 뒤 일반 종료 증거 생성 제한을 우회하지 않는다.
- HOLD를 먼저 영속화하고 `init_stop_pending`으로 중단 요청을 복구한다. DB 쓰기 후 응답 유실에도
  동일 실행의 `init_failure_stop`을 대조해 세대를 추가로 증가시키지 않는다. 분류기 먼저 도착 시
  연결된 init의 UID를 검증하고 첫 HOLD ID를 사용한다. 기존 중복 알림 억제는 유지한다.
- 실제 학습 역할로 S3 접근/설정 수정을 검증한 운영자의 기존 재검토 승인 및 전체 자원 정리 확인,
  승인 체크포인트 존재가 모두 충족된 뒤에만 재제출을 허용한다. 승인본이 없으면 scratch로 우회하지 않는다.
  중단 때 올린 세대를 재사용하고, 기존 복구 한도를 검사해 재시도 1회를 조건부로 소비한다.
  RR의 옛 실행 종료 확인·첫 ACK·제출 기록·두 번째 ACK·복원 및 첫 step 검증은 생략하지 않는다.
  한도가 소진돼도 중단 요청은 수행하지만 재제출은 차단한다.

운영 적용 전 재배치기의 첫 ACK 전 정리·재제출 차단 계약 및 MultiKueue의 워커 복사본 삭제 전파를
공동 확인한다. 물리 GPU 예약 반환과 디스패처의 복구 자리 예약은 별개이며, 기존 디스패처는
진행 중 RR의 자리를 설정된 TTL 동안 지킬 수 있다. 수정 대기 중 논리적 자리 예약까지 즉시
해제하려면 스케줄링 담당과 별도 연계가 필요하다. 이 변경은 워커 API에 삭제 권한을 추가하지 않는다.

### GPU-349: HOLD의 수동 재조회

실행 범위(job·세대·클러스터·HOLD 기록 시각)가 확인되는 모든 HOLD에 사유별 요청을 제공한다.
VPN은 기존 recheck_vpn, 권한·설정 수정/용량/지원되는 단계 마감 재검토는
recheck_after_repair, 전용 경로가 없는 사유는 recheck_fault로 분류기 근거를 재조회한다.
중단·정리 미확인, 취소 중 또는 종료된 과거 실행은 repair 승인을 허용하지 않고
읽기 전용 recheck_fault만 제공한다. 이는 RR 제출·펜싱 승인이나 강제 HOLD 해제가 아니다.
VPN 재조회 중에는 기존 중복 요청 차단을 유지한다. 최신 스냅샷의 availableActions와
Backend의 운영자 인증·신선도·버전 확인을 모두 통과해야 요청을 발행한다.

기존 ambiguous_job_failure HOLD는 주기 재평가에서 완전한 사건 조회 후
최초 수신 후보를 참조하여 IGNORED/existing_recovery_linked로 닫는다.
기존 사건 ID·HOLD 이력은 유지하며 기존 결과 outbox로 변경 결과와 최신 스냅샷을 발행한다.
후보가 없거나 조회가 실패하면 임의 사건을 선택하지 않는다.
