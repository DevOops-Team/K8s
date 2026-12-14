# 분류 재조회 후 job.failed HOLD 연결 종료 (GPU-349 · GPU-365)

`job.failed`만 수신해 300초 뒤 `unclassified_job_failure` HOLD가 된 작업은 관리자 상세의 `recheck_fault` 요청으로 분류기가 새 `gpu.fault`를 발행할 수 있다. 기존 시간 창은 이미 끝났으므로 작업 ID만으로 늦은 사건을 연결하지 않는다.

연결 조건:

- 원래 기록은 `job.failed`의 `unclassified_job_failure` 또는 기존 `ambiguous_job_failure` HOLD.
- 새 분류 사건의 `source_event_id`가 원래 job.failed의 event ID와 일치하고 `recheck_request_id`가 존재.
- 작업·세대·클러스터가 모두 일치하고 새 사건의 영속 수신 시각이 원래 대기 기한 이후.
- 새 사건은 STALE/IGNORED가 아니며, 원래 HOLD에 RR·취소 요청·취소 처리 기록이 없음.

조건을 만족하면 원래 HOLD에 `state=IGNORED`, `action=NONE`, `reason=existing_recovery_linked`, `related_event_id=<새 장애 사건 ID>`를 CAS로 저장한다. 기존 outbox를 통해 증가한 result_sequence의 `recovery.decided`를 발행한다. 미발행 HOLD 결과도 pending_results로 보존한다. 새 사건의 결과나 이미 발행된 결과를 덮어쓰지 않는다.

이는 **원인 미분류 보류를 새 분류 기록에 연결하는 처리**다. 복구 완료로 표시하거나 새 RR을 만들지 않는다. 새 장애 사건이 HOLD/REJECTED이면 그 판단을 유지한다. 실행·펜싱·종료 증거·재시도 한도 검증은 새 사건의 정상 복구 경로가 수행한다. 일반적인 늦은 사건, 다른 세대, 다른 클러스터, 참조 없는 사건으로는 기존 HOLD를 해제하지 않는다.

기존 ambiguous HOLD의 원래 시간 창 내 연결 동작은 유지한다. 스케줄러는 새 장애·진행 중 복구를 먼저 처리하고, 이 HOLD 연결 조회는 기존 제한된 백그라운드 경로로 수행한다. 조회 실패는 HOLD 유지 및 backoff, 중복 입력·리더 교체는 기존 영속 상태/CAS/outbox로 처리한다.

## 재현과 배포 후 확인

2026-12-14 전용 시험 작업 `c347a867`에서 실제 job.failed → 15:57:44 HOLD → 정정 요청 → 15:58:23 새 사건 `57121382448ded0e28675aecf56f4153` → 세대 2 step 100 복원 → 16:03:30 학습/복구 완료를 확인했다. 수정 전 원래 HOLD는 WAITING_FOR_FAULT로 남았으며 이 PR은 그 정리 누락을 보완한다.

배포 후 같은 유형의 시험에서 원래 HOLD가 위 새 사건을 related_event_id로 가리키며 연결 종료되는지, Collector/관리자 상세에도 종료가 반영되는지 확인한다. 코드 테스트 통과는 배포 후 실환경 확인 완료를 의미하지 않는다. GitOps·IAM·CI·운영 데이터 직접 수정은 포함하지 않는다.
