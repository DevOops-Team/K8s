# HOLD 재평가와 운영자 재검토

다른 서비스의 코드 변경 없이 복구 컨트롤러가 기존 사건을 다시 확인한다. 새 Kafka 장애 사건, recovery_id, RR을 만드는 기능이 아니다.

| 상황 | 재개 조건 |
| --- | --- |
| 작업 메타데이터·제출본 URI/해시·체크포인트 정책 누락 | 등록 정보와 펜싱을 다시 읽어 유효성 검사. 정상 복구 정책을 다시 통과해야 진행 |
| init JobSet 신원 검증 대기 | 사건의 Pod/JobSet UID가 이미 존재하고 현재 배치 신원과 일치. 원본 사건에 없는 UID는 추측하지 않음 |
| 종료 대기 마감 | 기존 검증된 종료 증거/펜싱 단계 추적 유지. 승인만으로 종료를 인정하거나 공유 stop_wait_deadline을 연장하지 않음 |
| 새 제출 확인 중 마감/API 한도 HOLD (`OLD_RUN_STOPPED`) | DB 단계가 아직 OLD_RUN_STOPPED여도 같은 RR을 재조회. 검증된 새 제출 결과를 DB에 기록하고 두 번째 ACK를 전달한 뒤 같은 복구 재개. 제출 결과가 없으면 HOLD·마감 유지 |
| 복원·재개 증거 지연/조회 실패 | HOLD에서도 배치·진행 어댑터 실행. 현재 복구 ID·세대·JobSet UID와 복원/첫 step이 검증되어야 재개 |
| 스트래글러 용량 부족 | 같은 클러스터·작업·세대·노드의 새 분류기 사건을 기존 HOLD에 연결하고, 새 근거·현재 디스패처 가용량·작업당 이전 한도를 재검사. 새 사건이 없다면 기존 운영자 1회 승인 경로 사용 |
| S3 403 등 비일시적 init 실패·code 5 설정 오류 | 신원 검증 → 세대 +1·owner 해제 → 기존 RR로 옛 실행 정리. HOLD 중 첫 ACK를 보류해 새 제출 금지. 전체 워커 JobSet·Workload·Pod 부재와 종료 DB 기록 확인 후, 실제 수정 근거가 있는 1회 재검토·승인 체크포인트·기존 한도를 검사해 같은 복구 재개 |
| 그 밖의 설정/API 오류 | 운영자의 1회 재검토 요청 후 기존 정책 재검사. 승인 자체가 정책 검사 통과를 뜻하지 않음 |

정상 조회는 30초 간격, 실패는 5~300초 backoff로 재검토한다(기존 종료 대기 경로는 기존 주기). observe·모니터링 보류·취소·다른 복구의 권한은 재개하지 않는다. 실패한 학습 진행 증거는 덮어쓰지 않는다. 작업 신원 누락, 알 수 없는 클러스터, 재시도/스트래글러 한도 초과는 승인으로 우회하지 않는다. 원본 사건이 잘못된 경우 신뢰할 입력을 보완하는 별도 절차가 필요하다.

## 운영자가 문제를 수정한 뒤

복구 테이블 쓰기 권한과 STS GetCallerIdentity가 가능한 운영 자격 증명으로 실행한다. 테이블/리전은 실제 설정을 사용한다. 컨트롤러 Pod의 학습용 권한을 확장할 필요는 없다.

```bash
python tools/request_hold_recheck.py \
  --table <recovery_table> --region us-east-2 \
  --event-id <기존 사건 ID> \
  --note '학습 역할의 S3 읽기 권한 수정 후 해당 역할로 다운로드 성공 확인'
```

도구는 현재 HOLD 사유·원래 세대에 묶인 15분 유효 요청을 조건부 기록한다. actor는 AWS STS 신원이며 비밀값을 기록하지 않는다. 컨트롤러는 요청을 1회 소비하고 hold_resume_history에 사유·근거·시각·승인 정보를 남긴다. 재개 CAS가 충돌하면 최신 레코드를 다시 읽는다. 요청이 소비되기 전에는 중복 요청을 만들지 않는다.

재개 시 API/단계 예산은 새로 부여하지만 작업의 retry_count, straggler_migration_count, 이미 증가한 세대, RR, 공유 종료 마감은 초기화하지 않는다. 같은 RR은 기존 계약으로 재사용한다. 실행 전 정책 검사와 fencing CAS가 다시 적용된다. 다시 HOLD가 되면 동일 승인을 재사용할 수 없다.

HOLD 알림이 Kafka 장애로 아직 발행되지 않았어도 pending_results에 보존한다. 재개 결과는 result_sequence로 구별한다. 실제 배포 전 운영 자격 증명/IAM과 E2E 검증이 필요하다.

## 스트래글러 재사건 연결

분류기는 계속 느린 작업에 새 event_id·새 dedup_key·재발행 시각 ts로 사건을 보낼 수 있다. 컨트롤러는 ID 동일성을 요구하지 않고 cluster/job_id/generation/node로 연결한다.

1. 첫 사건에서 용량이 충분하면 기존 moveToSpare 복구를 시작한다. 부족하면 세대/이전 횟수를 소비하지 않고 기존 학습을 유지한 채 HOLD한다.
2. 새 사건이 도착하면 전체 inbox를 조회해 아직 시작하지 않은 straggler_capacity_insufficient/unknown HOLD를 찾는다. 원본 event·digest는 변경하지 않고 straggler_recheck_source에 새 사건을 조건부 저장한다. 새 사건은 IGNORED와 related_event_id로 원래 복구에 연결한다.
3. 기존 HOLD의 재평가에서 새 duration/cause/gain 근거, 현재 GPU 가용량, 이전 한도와 메타데이터 정책을 다시 확인한다. 통과하면 원래 recovery_id로 재개하고 사용한 source_event_id를 감사 이력과 소비 표시에 남긴다. 여전히 부족하면 HOLD와 기존 학습을 유지한다.
4. 재판정 ts는 이전 사건/연결 근거보다 최신이어야 하며 수신 판단 시 5분 이내(미래 오차 최대 30초)만 자동 재평가에 사용한다. 만료 후에는 다음 분류기 사건 또는 운영자의 현재 상태 확인이 필요하다. 과거 사건을 계속 재사용해 예산을 초기화하지 않는다.
5. 이미 펜싱 권한을 선점했거나 세대가 바뀐 작업의 재사건은 기존 복구에 연결하거나 STALE로 기록한다. 새 RR/세대 증가/HOLD/Cancel을 발생시키지 않는다. 기존 복구의 종료 증거·마감 검사는 별도로 유지한다.

조회 오류는 5~300초 backoff로 재시도하며, 조회 실패를 기존 복구가 없다는 뜻으로 해석하지 않는다. 연결과 재개 CAS가 충돌하면 독립 복구를 생성하지 않는다. 새 근거를 읽는 것만으로 GPU를 예약하거나 노드를 격리하지 않는다.

## 제출 확인 HOLD와 두 번째 ACK 재개 (GPU-351)

`stopped_stage`·`budget_stage`가 OLD_RUN_STOPPED이며 제출 확인 마감 초과 또는 해당 단계의 API 재시도 소진으로 HOLD된 경우에도 RR을 재조회한다. DB가 NEW_RUN_SUBMITTED가 되거나 첫 step이 나올 때까지 기다린 뒤 조회하는 것이 아니다. 첫 step은 두 번째 ACK 이후에야 가능하기 때문이다.

재조회 전후 현재 recovery_id·generation·from/to 세대 일치를 확인한다. 기존 status 입력 검증과 조건부 DB 기록, 신원에 묶인 ACK PATCH가 성공한 경우에만 새 UID가 있는 NEW_RUN_SUBMITTED/RESUMING으로 기존 복구를 재개한다. 아직 RR이 OLD_RUN_STOPPED면 HOLD를 유지하고 제출 마감을 새로 시작하지 않는다. API/ACK 실패는 기존 5~300초 backoff를 사용한다. 정상 미진행 확인은 기존 30초 주기를 따른다.

취소·권한 상실·설정 오류·신뢰된 복원 실패 HOLD는 이 경로의 대상이 아니다. RR을 새로 생성하거나 세대/작업 재시도 횟수/공유 종료 마감을 초기화하지 않는다. HOLD의 미발행 결과와 재개 감사 이력은 기존 outbox/CAS 경로로 보존한다. 실제 복구 완료는 이후 배치·복원·첫 step 증거 검증을 거쳐야 한다.

### Refusal of the resumed execution

A controller-recorded refusal of the current new generation also stops its parent
recovery from waiting for progress until RESUME expires. The parent must still own
the fencing claim and match its from/to generation, owner and manager JobSet UID.
The refusal marker must point to a committed REJECTED inbox event for that same
job, generation and cluster. Missing, mismatched or unavailable evidence never
becomes a successful recovery or an invented training-progress message.

The parent becomes HOLD with `restore_or_training_failed` and stores
`resume_failure_event_id`, `resume_failure_generation` and
`resume_failure_jobset_uid`. Existing timeout HOLDs may be reclassified on their
next reconciliation; unpublished prior results remain in the outbox. No new RR,
generation, cancellation or retry-budget reset is issued by this linkage. Failure
is latched: repair approval alone cannot resume this failed RR. This path covers
committed controller refusals; a failure without a refusal marker still requires
the normal trusted failure evidence or timeout handling.
