# 복컨 작업 오류 진단

`operation_error` 또는 일시 오류 재시도 한도 초과 시 `operation_error` 객체를 복구 기록에 저장하고 기존 복구 결과 Kafka 봉투의 payload에 포함한다. 현재 상태 투영에도 같은 데이터를 `operationError`로 넣는다.

- DynamoDB: 기존 event#<event_id> 항목의 operation_error
- 결과: 기존 recovery.action 토픽, recovery.held payload.operation_error
- 현재 상태: 기존 recovery.state payload.operationError → Data recovery_hold_state.snapshot JSONB → Backend CurrentHold.operationError
- Data 수집기는 recovery.state payload 전체를 저장하므로 추가 토픽·DDL 변경이 필요하지 않다. 새 진단을 포함해 스냅샷이 바뀌면 기존 stateVersion 증가 규칙이 적용된다.

데이터: schemaVersion, recordedAt(epoch 초), stage(실제로 예외를 처리한 단계), stageLabel, exceptionType, message(안전한 유형별 설명), httpStatus/ serviceErrorCode(예외에 있는 경우), failureLocation/ callPath(파일명·함수·줄 번호).

예외 원문·HTTP 응답 본문·헤더·URL·지역 변수는 전달하지 않는다. HTTP 상태나 AWS 오류 코드가 없는 예외는 코드 위치와 예외 종류까지만 확정할 수 있다. 단계 표시만으로 RR 생성·세대 증가·종료 확인의 완료를 추정하지 않는다.

분류기의 raw는 장애 감지 근거이므로 유지한다. Backend/UI에서는 operation_error와 api_attempts_exhausted를 분류기 raw로 설명하지 않고 전용 스냅샷 진단을 사용한다.

배포 전의 기록에 상세를 소급 생성하지 않는다. 기존 reason의 요약과 당시 로그를 확인하며, 상세가 없는 것을 마이그레이션 진행 중이라고 표시하지 않는다. 이 필드는 관측용이며 승인·세대 증가·재시도 횟수·HOLD 자동 해제 조건에 사용하지 않는다.

검증: HTTP 403 실패를 주입한 단위 테스트에서 HOLD 저장 → 결과 outbox 직렬화 → 현재 상태 snapshot 데이터 일치를 확인한다. 이는 운영 Kafka 발행 확인이 아니다.
