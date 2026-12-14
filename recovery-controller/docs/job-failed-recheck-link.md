# 분류 재조회 후 job.failed HOLD 연결 종료 (GPU-349 · GPU-365)

`job.failed`만 수신해 300초 뒤 `unclassified_job_failure` HOLD가 된 작업은 관리자 상세의 `recheck_fault` 요청으로 분류기가 새 `gpu.fault`를 발행할 수 있다. 기존 시간 창은 이미 끝났으므로 작업 ID만으로 늦은 사건을 연결하지 않는다.

연결 조건:

- 원래 기록은 `job.failed`의 `unclassified_job_failure` 또는 기존 `ambiguous_job_failure` HOLD.
- 새 분류 사건의 `source_event_id`가 원래 job.failed의 event ID와 일치하고 `recheck_request_id`가 존재.
- 작업·세대·클러스터가 모두 일치하고 새 사건의 영속 수신 시각이 원래 대기 기한 이후.
- 새 사건은 STALE/IGNORED가 아니며, 원래 HOLD에 RR·취소 요청·취소 처리 기록이 없음.

조건을 만족하면 원래 HOLD에 `state=IGNORED`, `action=NONE`, `reason=existing_recovery_linked`, `related_event_id=<새 장애 사건 ID>`를 CAS로 저장한다. 기존 outbox를 통해 증가한 result_sequence의 `recovery.decided`를 발행한다. 미발행 HOLD 결과도 pending_results로 보존한다. 새 사건의 결과나 이미 발행된 결과를 덮어쓰지 않는다.

이는 **원인 미분류 보류를 새 분류 기록에 연결하는 처리**다. 복구 완료로 표시하거나 새 RR을 만들지 않는다. 명시적 재조회 참조가 있는 새 장애 사건이 HOLD/REJECTED이면 그 판단을 유지한다. 실행·펜싱·종료 증거·재시도 한도 검증은 새 사건의 정상 복구 경로가 수행한다.

## 일반 지연 gpu.fault로 이미 복구된 경우

버튼 요청 없이 정상 감시 경로에서 늦게 도착한 분류 사건도 같은 옛 실행의 복구를 끝냈다면 `unclassified_job_failure` HOLD를 연결 종료한다. 분류기가 HOLD를 보고 자동 재조회하는 기능을 추가하는 것은 아니다.

- 원래 작업·장애 당시 세대·클러스터가 모두 일치하고 알려진 옛 JobSet UID끼리 충돌하지 않음.
- 새 사건에 다른 원본을 가리키는 source_event_id 또는 재조회 요청 ID가 없음. 수신 시각은 기존 대기 기한 이후.
- 복구 기록은 RECOVERED / COMPLETED / finalized=true. 해당 사건의 RR, 바로 다음 세대, 유효한 target_cluster가 있음.
- 정상 복구 완료 경로가 기록한 새 JobSet UID·배치 증거 ID·학습 진행 증거 ID·완료 step 스냅샷이 있음. COMPLETED는 승인본 복원과 기준 다음 step 검증 뒤에만 기록되며, finish가 완료 스냅샷을 검사한 후 finalized를 기록한다.
- 취소·init 정리·VPN 중단 대기가 없고 조건을 만족하는 완료 복구가 정확히 한 건임. 다수 후보는 추측하지 않고 HOLD 유지.

현재 fencing recovery_id는 완료 시 제거되며 다음 복구가 덮어쓸 수 있으므로, 현재 락 보유자를 과거 복구로 추정하지 않는다. 영속 완료 스냅샷을 사용해 검증한 사건 ID를 related_event_id로 기록한다. 일반 지연 사건이 RECEIVED/RESUMING/HOLD/REJECTED이거나 finalized 이전이면 기존 HOLD를 닫지 않는다. 완료한 복구의 결과를 수정하거나 RR·세대·예산을 다시 만들지 않는다.

기존 ambiguous HOLD의 원래 시간 창 내 연결 동작은 유지한다. 스케줄러는 새 장애·진행 중 복구를 먼저 처리하고, 이 HOLD 연결 조회는 기존 제한된 백그라운드 경로로 수행한다. 조회 실패는 HOLD 유지 및 backoff, 중복 입력·리더 교체는 기존 영속 상태/CAS/outbox로 처리한다.

## 재현과 배포 후 확인

2026-12-14 전용 시험 작업 `c347a867`에서 실제 job.failed → 15:57:44 HOLD → 정정 요청 → 15:58:23 새 사건 `57121382448ded0e28675aecf56f4153` → 세대 2 step 100 복원 → 16:03:30 학습/복구 완료를 확인했다. 수정 전 원래 HOLD는 WAITING_FOR_FAULT로 남았으며 이 PR은 그 정리 누락을 보완한다.

배포 후 정정 요청 사건과 일반 지연 사건을 각각 시험한다. 일반 지연 사건은 재조회 메타데이터 없이 늦게 전달하고, 새 실행의 승인본 다음 step과 finalized를 확인한 뒤 원래 HOLD가 해당 복구를 related_event_id로 가리키며 닫히는지 확인한다. 진행 중·복원 실패·취소·다른 실행·다수 완료 후보에서는 HOLD 유지, Collector/관리자 상세 반영까지 대조한다. 코드 테스트 통과는 배포 후 실환경 확인 완료를 의미하지 않는다. GitOps·IAM·CI·운영 데이터 직접 수정은 포함하지 않는다.
