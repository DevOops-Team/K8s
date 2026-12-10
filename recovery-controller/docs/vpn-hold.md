# VPN 단절 중단과 정상화 후 자동 재개

## 현재 동작과 정책 변경

기존 `network/hold + site_evidence.cause=management_path`는 세대·owner를 바꾸지 않고
학습을 유지했다. `collector_unhealthy`는 `site_heartbeat_alive/unknown` 자동 재평가와
다른 사유이며, 기존 HOLD가 남아 있어도 새로운 실제 장애는 일반 신원·정책 검사로 처리됐다.

정확한 원본 사건을 가리키는 정상화 `site/none`을 받으면, 아직 실행을 바꾸지 않은
과거 VPN HOLD는 `IGNORED/management_path_recovered_without_restart`로 이력만 닫는다.
`RECOVERED`나 trainer 정상 증거로 해석하지 않는다. 다른 Spot/실제 장애 복구의 DB 권한·RR을
수정하지 않는다. 원본 HOLD가 미발행이면 outbox에 보존한다.
이미 예전 버전이 정상화 사건을 IGNORED로 소비했어도 기존 HOLD의 저속 재확인에서 정확한
원본 ID·작업·세대·클러스터와 단절 이후 정상화 근거를 찾아 이력만 닫는다. 정상화 관측
시점의 근거로 과거 이력을 정리할 뿐, 현재 학습 정상·새 복구 허가로 쓰지 않는다. 새 정책으로
실제 세대를 올린 VPN HOLD에는 적용하지 않는다. 터널·인스턴스 정수는 DynamoDB integral
Decimal도 허용하고 boolean·소수·문자열은 거부한다.

## 새 중단·자동 재개 설정

기본은 **비활성**이다. Gitops·사이드카·분류기·재배치기 운영 변경을 이 코드가 대신하지 않는다.

```json
{"vpn_hold": {"enabled": true, "contracts_confirmed": true, "stable_seconds": 30}}
```

`enabled=true`에는 계약 확인 및 `worker_stop_input.enabled=true`가 필요하다.
TLS/토큰·실제 워커 API 접근은 기존 worker-stop Secret을 사용하고 삭제 권한을 추가하지 않는다.
`stable_seconds`는 10~300초다. 샘플링 간격을 두고 실제 API 성공을 재확인하며, 실패 또는
Secret 버전 변경이면 안정 시간의 시작을 다시 기록한다. 생략 시 기존 학습 유지 정책은 유지된다.

1. 신선한 `source=site/category=network/suggested_action=hold` 및
   `site_evidence.state=down/cause=management_path`만 대상이다. 터널 전체 DOWN,
   정상 인스턴스 1개 이상, observed_at/aws_observed_at 시각을 확인한다. `undetermined`,
   임의 network HOLD, 누락된 작업/세대/배치 UID는 중단 대상으로 추측하지 않는다.
2. 등록 배치의 현재 작업·세대·클러스터·관리 JobSet UID와 펜싱 owner를 검증한다.
   CAS로 세대를 1회 올리고 owner를 해제해 자기 펜싱을 요청한다. `vpn_failure_stop`은
   source UID·원래 세대·사건 ID·요청 시각을 보존한다. retry_count·승인본은 유지한다.
3. **VPN 단절 중 RR·새 JobSet·자리 예약 요청을 생성하지 않는다.** 사이드카의 세대 관측은
   중단 요청의 전달 경로이며, DB 쓰기만으로 실제 trainer 종료를 기록하지 않는다.
4. `site/none`, collector_healthy=true, `state=recovered`, 정상 터널·인스턴스 근거와
   **recovers_event_id + 원래 작업·세대·클러스터**를 검증한다. `job_running=false`도 허용한다.
   최신 단절 이후의 정상화여야 하고, 새 단절·늦은 정상화·다른 사건은 재개 근거가 아니다.
5. 워커의 실제 Workload/Pod list를 현재 TLS·토큰으로 반복 조회한다. 안정 확인 뒤에도
   사용자 취소·완료·권한 상실·다른 복구 잠금·승인 체크포인트 없음·재시도 소진이면 재개하지 않는다.
6. 같은 recovery_id/이미 증가한 세대로 **그때 처음** 정상 `restartInPlace` RR을 제출한다.
   재시도는 1회만 소비한다. RR이 없던 VPN HOLD 시간에는 stopDeadline을 만들지 않으며,
   최초 재개 승인 때 생성한 RR의 종료 마감은 이후 연장/초기화하지 않는다.
7. 재배치기 옛 객체 정리 → 현재 계약의 전체 종료 증거 → DB OLD_RUN_STOPPED·첫 ACK →
   새 관리 JobSet UID DB 기록·두 번째 ACK → 배정 → 승인본 복원·실제 첫 완료 step 순서다.
   VPN 정상화/heartbeat만으로 종료 장벽을 생략하거나 기존 Pod를 다시 살리지 않는다.

조회/쓰기 실패는 영속 backoff로 재조회한다. 리더 교체·응답 유실·중복 사건은 세대와
retry_count를 추가 소비하지 않는다. 정상화가 먼저 도착하면 원본 사건 처리 뒤 연결을 재시도한다.
이전 복구 기록은 이력이고, 새 정책의 VPN HOLD는 실제 실행 권한을 차단했으므로 일반 과거
HOLD와 달리 별도 복구가 그 잠금을 우회해서는 안 된다.

## 담당자 연동 확인

- **분류기(태림):** 현재 site_evidence/recovers_event_id 계약 사용. 자기 펜싱으로 trainer가
  멈추거나 펜싱 세대가 증가했더라도 실제 새 제출 전 원본 VPN 사건의 정상화를 누락하지 않는다.
  `_site_recovered`의 intended/latest generation 제외와 파이프라인 재시작 후 사건 복원 확인 필요.
- **사이드카(데이터):** EKS→DynamoDB 경로에서 세대 불일치를 전체 rank가 관측해 STOP·종료
  보고를 생성해야 한다. 중앙 DB 단절 때의 권한 확인 실패 유예 정책은 별도 계약이며 복컨이
  워커 내부 타이머를 구현하지 않는다. 초기 세대 증가만으로 중단 보장을 선언하지 않는다.
- **재배치기(성모):** VPN HOLD에는 요청 없음. 정상화 후 RR은 명시적 재개 허가다.
  관리 JobSet/Workload 삭제의 워커 전파, 전체 종료 status, 첫 ACK 전 새 제출 금지,
  두 번째 ACK 전 배정 금지를 공동 확인한다. VPN API 복구만으로 별도 재시작하지 않는다.
- **S3/init HOLD:** 정리만 수행한 채 수정 대기하는 별도 계약은 이 VPN 흐름과 다르다.
  GPU-410의 stopAndRelease로 정리하고 첫 ACK를 권한·설정 수정 승인 전까지 보류한다.
  세대는 중단 때 이미 올린 old+1을 재사용한다.

운영 활성화 전 VPN 단절/정상화 E2E, 워커 API 불가·토큰 교체·반복 단절·취소·다른 장애·
체크포인트 없음·재시작/리더 교체를 검증한다. 테스트 통과는 실제 VPN 시험 성공을 뜻하지 않는다.

## RR 마감·종료 증거 계약 보완

- VPN HOLD에는 RR이 없으므로 정상화·실제 워커 API 안정 확인 후 최초 재개 승인 시 현재 시각 +
  stop timeout으로 마감을 고정한다. 중복·재시도·리더 교체로 연장하지 않는다.
- S3/init 정리 RR은 새로 만들 때 stopAndRelease를 사용한다. 결정적 RR 이름이 관리 API에서
  NotFound일 때만 DB 권한·원래 JobSet UID·옛/새 세대를 CAS 검사해 새 마감을 한 번 준비한다.
  API 권한/접속 오류는 NotFound가 아니다. POST 응답 유실에도 준비한 마감을 재사용한다.
- 기존 RR action·마감은 변경하지 않는다. 업그레이드 전 restartInPlace 정리 RR도 그대로 추적한다.
  이미 Held인 RR에는 worker-stop-verified가 수용되지 않으므로 마감을 연장해 우회하지 않는다.
  현재 계약의 검증된 old-run-stop-verified가 필요하다. 이 경로는 서명 검증 설정과 실제 전체
  종료·재생성 차단 증거 없이 자동으로 만들어 주지 않는다.
- toGeneration은 jobRef의 옛 세대 +1이다. 중단 때 증가한 세대를 그대로 쓰며 다시 올리지 않는다.
- 관리 JobSet 삭제는 재배치기가, 워커 사본 정리는 MultiKueue가 한다. 복컨이 모든 관련 워커의
  옛 JobSet·Workload·Pod 소멸을 실제 API로 확인하고 현재 requestId·RR UID에 묶인
  worker-stop-verified를 생산한다. 일반 경로는 WaitingForStop이며 마감 전일 때만 유효하다.
- 정리/VPN 재개 RR에는 중단 시 만든 자기 펜싱 보고를 재사용하지 않는다. 워커 API 소멸 확인을
  사용한다. 정상화·세대 증가·STOP 요청만으로 OLD_RUN_STOPPED를 기록하지 않는다.

선행 배포: RR CRD action enum에 stopAndRelease 허용 → 해당 relocator → 복컨. Gitops main의
enum 허용은 확인했지만 운영 CRD·실제 이미지 적용 여부와 VPN 종단 시험은 별도 확인이 필요하다.
