# job.init_failed 분류기 우선 대기 (GPU-322)

Kafka job.init_failed를 즉시 재실행하지 않고 영속 inbox 수신 시각(created_at)부터 기본 300초 동안 관련 분류기 사건을 기다린다. retry_policy.init_failed_wait_seconds로 양의 정수 초를 설정할 수 있으며 기존 GitOps 설정 변경 없이 기본값이 적용된다.

- cluster·job_id·generation이 같은 fault.detected/fault.held/fault.reclassified가 있으면 init 사건은 IGNORED로 기록하고 related_event_id로 연결한다. 다른 init/lifecycle 사건, STALE/IGNORED/OBSERVED 분류기 기록은 대신 쓰지 않는다.
- 분류기 사건이 HOLD/REJECTED여도 독립 init 재실행으로 우회하지 않는다. 분류기는 기존 판단 절차를 따른다.
- 대기 끝까지 관련 사건이 없으면 기존 init 정책으로 진행한다. UID 확인, non-transient HOLD, 손상 승인본 검증·fallback, 재시도 한도는 그대로다.
- 수신·offset commit을 기다림 때문에 막지 않는다. 대기는 RECEIVED + WAITING_FOR_FAULT이며 세대/owner/retry_count/RR를 변경하지 않고 API 재시도 예산도 소비하지 않는다.
- deadline은 inbox에 한 번 저장하며 중복 수신·리더 재시작·설정 변경으로 연장하지 않는다. 전체 일관성 스캔(페이지 포함)에 실패하면 분류기 부재로 판단하지 않는다.
- timeout으로 init 판단을 시작하는 시점에 claim API 예산을 시작한다. 대기 300초가 기존 claim_timeout 300초에 포함되지 않는다.
- 이미 CLAIMED 또는 펜싱 recovery_id를 획득한 init은 다시 대기·위임하지 않는다. 늦은 분류기 사건으로 기존 세대를 되돌리거나 진행을 취소하지 않는다.
- 이 연결은 동일 실행의 복구 중복을 피하는 상관관계이며 같은 원인임을 증명하는 새로운 producer 신원 인증이 아니다. 실제 입력에 누락된 POD_UID/첫 실행 JobSet UID를 추측해 채우지 않는다. 기존 일반 Pod 분류 결과에 init detail을 자동 합성하는 기능도 추가하지 않는다.
- observe는 기존 OBSERVED 처리를 유지하고, 이미 HOLD/OBSERVED 처리된 사건은 이번 변경만으로 자동 재개하지 않는다.

구현: runtime Runner → recovery.init_wait.before_init → (관련 분류기로 위임 또는) 기존 Workflow init 정책.
실제 Kafka/첫 실행 E2E는 producer UID 전달과 배포 뒤 별도 검증한다.
