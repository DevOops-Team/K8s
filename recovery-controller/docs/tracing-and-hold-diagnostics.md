# GPU-325 트레이스 연결 · GPU-322 HOLD 사유 진단

## 분류기 → 복구 컨트롤러

분류기는 gpu.fault payload의 W3C `traceparent`에 trace-id와 gpu.fault 부모 span-id를 넣는다.
컨트롤러는 payload → 봉투 → Kafka header 순으로 유효한 v00 문맥을 찾아 inbox 사건에 보존한다.
잘못된/누락 문맥은 추적만 생략하며 복구 입력·offset commit을 막지 않는다. sampled bit가 꺼진
문맥은 전송하지 않는다. 추적 문맥을 작업 권한이나 장애 원인 증거로 사용하지 않는다.

Runner가 `decide`, `recovery.claim`, `recovery.stop`, `recovery.resume`, `recovery.finalize`,
`recovery.hold` 처리 span을 분류기 gpu.fault span의 자식으로 보낸다. 각 span은 **그 reconcile의
처리 시간**이며 종료 대기/재개 대기 전체 시간을 하나의 열린 span으로 재는 것은 아니다.
변화 없는 성공 폴링은 보내지 않고 단계/상태 전환과 오류만 보낸다. 리더 교체 뒤에도 저장된
traceparent를 쓰며 별도 프로세스 메모리의 열린 span에 의존하지 않는다.

기본 활성화, 목적지는 `http://172.30.0.35:4318/v1/traces`, OTLP/HTTP JSON이다.
기존 배포 config에 새 항목이 없어도 새 이미지부터 적용된다. 필요하면 다음으로 변경/비활성화한다.

```json
{"tracing":{"enabled":true,"endpoint":"http://172.30.0.35:4318/v1/traces","timeout_seconds":2,"queue_size":128}}
```

별도 bounded queue/daemon thread로 전송한다. 큐 초과·전송 실패·종료 시 남은 trace는 버릴 수 있다.
재전송용 복구를 만들거나 Kafka 처리·학습 복구를 기다리게 하지 않는다. exporter 오류는 고정된
`component=recovery-tracing, reason=export_failed`만 기록한다. 추적은 감사/완료 증거 저장소가 아니다.

서비스 이름은 `recovery-controller`. 공통 span 속성은 event_id/job_id/cluster/generation이며
상태·단계·action·failure_class·hold_reason은 recovery.*에 넣는다. raw 로그/상세 오류 본문,
JWT·인증서·비밀번호·S3 원본은 넣지 않는다. endpoint는 config에서만 받고 사건 본문으로 바꾸지 않는다.

traceparent는 business digest에서 제외한다. 이전 버전 digest에 문맥이 들어 있던 사건도 업무 필드가
같을 때만 중복으로 수용하고 최초 저장된 문맥은 보존한다. 업무 내용이 달라지면 여전히 충돌이다.

공식 규격: [W3C Trace Context](https://www.w3.org/TR/trace-context/),
[OTLP JSON](https://opentelemetry.io/docs/specs/otlp/).

## HOLD 사유와 11/30 S3 시험

`recovery_hold_total`은 **HOLD 전이 횟수**다. 값 3은 학습 재시도 3회라는 뜻이 아니며 Pod별
시계열·재시작·재진입·다른 사건과 함께 봐야 한다. 같은 HOLD 상태를 폴링해도 추가 증가하지 않는다.
라벨은 기존 job_id/reason만 유지하고 recovery_id/node/raw 오류 문자열을 새 라벨로 추가하지 않는다.

고정 사유에는 init_identity_missing, init_jobset_unverified, init_non_transient_failure,
init_detail_invalid, checkpoint_identity_missing, stage_timeout, api_attempts_exhausted,
invalid_stop_deadline, old_placement_incomplete, original_jobset_missing 등이 있다.
알 수 없는 사유는 other로 남기고 무제한 문자열 라벨로 확장하지 않는다.

새 HOLD에는 hold_reason_code를 DB에 기록하고 recovery-transition 구조화 로그와
recovery.held의 reason_code에도 넣는다. 기존 기록은 자동 수정하거나 카운터를 소급 증가시키지 않는다.
읽기 전용 도구는 과거 reason을 현재 고정 코드로 해석해 함께 출력한다.

```bash
kubectl -n platform exec deployment/recovery-controller -c controller -- \
  python /app/tools/inspect_holds.py --job-id 22ef4b25
```

기존 컨트롤러의 DynamoDB Scan/Get용 자격 증명을 사용하며 새로운 쓰기 권한을 요구하지 않는다.
Foundation 규모의 페이지 전체 Scan이므로 읽기 비용이 있고 처리 이력이 크면 진단용 인덱스를 고려한다.
출력은 event_id/state/reason/reason_code/stage/retry_count/시각 등 제어 필드뿐이며 원본 payload를
출력하지 않는다. 오프라인 JSON 배열에는 --records-file을 쓸 수 있다.

**현재 22ef4b25의 실제 운영 DB/로그를 조회하지 않았다.** 기존 UID 누락 문구가 other로 분류될 수
있었던 것은 코드에서 확인했지만, 이를 당시 3회의 실제 원인으로 확정하지 않는다. 위 읽기 결과와
14:22:45 사건·Pod별 Prometheus 시계열을 대조해야 한다.

## Evicted / 노드 압박 (분류기 1.55.0 호환)

현재 분류기는 Pod 자체 한도 초과 Evicted를 infra + restart_in_place로 보내고, 노드 압박 또는
압박 여부 불명인 경우 infra + hold로 보낸다. 컨트롤러는 전자를 RETRY_GROUP/restartInPlace,
후자를 HOLD로 유지한다. node가 붙었다는 사실이나 category=infra만으로 moveToSpare/격리를 하지 않는다.
현재 payload만으로 Evicted 원인과 확인된 노드 압박을 독립 재판정하지 않는다.

노드 압박 자동 이전은 **이번에 켜지 않는다**. 원인·현재 압박 신호·옮길 노드의 자원·요청 GPU 유지·
다른 작업 영향·relocator 제외/격리 계약을 모니터링/스케줄링과 확정해야 한다. 본 변경은 기존 hold를
무시하고 새 RR을 만들지 않음을 회귀 검증한다. GPU/드라이버 장애의 moveToSpare는 그대로다.

## 검증 범위

Kafka 문맥 수신·inbox 멱등성·리더 교체·OTLP JSON·전송 실패·queue 포화·사유 라벨/저장/outbox·
Evicted 매핑은 로컬/CI 테스트 대상으로 삼는다. 실제 Tempo trace 조회, 당시 S3 HOLD 원인 확인과
운영 압박 노드 시험은 별도이며 코드 반영만으로 완료로 표기하지 않는다.
