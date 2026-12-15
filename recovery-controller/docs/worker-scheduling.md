# HOLD 순회 병목 개선 (GPU-349)

한 스레드에서 모든 사건마다 DB·RR·증거를 조회하던 구조를 우선순위와 제한된 백그라운드 작업으로 바꾼다. GSI·추가 테이블·스레드 병렬 실행·새 IAM 권한은 추가하지 않는다.

## 처리 순서

1. 명시 취소 요청 및 전송 재시도, 새 장애/생명주기 사건.
2. CLAIMED·REQUESTED·SUBMITTED·RESUMING과 미완료 finalization. 종료 확인과 ACK도 이 활성 복구 단계에서 처리한다.
3. RR을 기다리는 HOLD와 유효한 정상화 사건이 연결된 VPN 중단 HOLD는 활성 확인 대상으로 순회당 최대 2건 처리한다. VPN 안정화 타이머가 시작된 뒤 새 메시지가 없어도 5초 로컬 cooldown으로 계속 확인한다. 실제 재개 권한·신원·연결·30초 안정화 조건은 기존 runner가 검증한다. 새 근거나 운영자 재검토가 있는 HOLD 1건과 기존 배경 HOLD 1건도 별도로 처리한다. 순환 선택으로 활성 확인과 과거 이력이 서로 굶지 않게 한다. VPN 정상화 근거 만료·대상 불일치는 활성 우선순위를 받지 않으며 영속 API backoff·취소·retirement를 존중한다.
4. 결과 outbox는 위 복구 작업 뒤에 순회당 1개 레코드씩 전달한다. 갱신된 결과를 우선하고 미전달 이력은 다음 순회에도 보존한다. 오래된 복구의 retry-budget 유지보수도 제한해서 수행한다.

재개 조건이 없는 설정/신원 오류 HOLD, 이미 종료 대상으로 제외한 HOLD, published terminal 이력은 workflow.operation·배치/진행 어댑터를 매번 실행하지 않는다. 미래 API backoff도 존중한다. 변화 없는 HOLD의 hold_poll_next_at을 매번 DB에 쓰는 대신 scheduler가 30초 cooldown을 메모리에 보관한다. 실제 오류 backoff·재개·retirement는 계속 영속화한다. 재시작 시 cooldown은 사라질 수 있으나 백그라운드 1건 제한과 영속 오류 backoff는 유지된다.

새 장애는 이전 HOLD 50건 전부의 I/O가 끝나기를 기다리지 않는다. 단일 HOLD 요청/전체 scan/외부 API 자체의 지연까지 없애는 기능은 아니며, 큰 데이터에는 기존 주석대로 pending GSI가 후속 과제다. HOLD 재확인 주기는 backlog에 따라 30초보다 길 수 있다.

## 완료·취소 HOLD 제외

job.lifecycle의 source=job-watcher, schema_version=1, 작업·세대·관리 JobSet UID가 있는 job.completed를 JobRegistry에서 수신한다. job.cancelled도 기존 사용자 중단 입력 처리를 유지하면서 동일 종료 기록을 남긴다(명시 user/user_stop 사유 필요). 등록된 placement의 세대/UID 또는 첫 JobSet identity와 일치할 때만 job#의 terminal_execution을 조건부 기록한다. source 문자열은 인증 증명이 아니며 기존 Kafka 신뢰 경계를 확대하지 않는다.

기존 사용자 중단 확인의 user_stop_generation/jobset_uid도 활용한다. 기존 전체 scan에 이미 포함된 job# 행에서 이 필드들을 함께 모으므로 HOLD마다 별도의 GetItem을 하지 않는다. scan은 끝까지 읽고 동일 순회의 snapshot으로 판단한다. 조회 실패/행 없음/객체 부재는 완료로 추정하지 않는다.

HOLD가 기다리는 실행 세대와 종료 기록 세대가 같을 때만 hold_recheck_retired, reason, 시각을 한 번 기록한다. 상태/원본 사건은 HOLD 이력으로 보존하고 미발행 알림은 계속 전달한다. 옛 세대 완료로 새 세대 복구를 제외하지 않는다. 미전달 명시 취소, 아직 옛 실행 종료 또는 새 제출 ACK 투영을 기다리는 RR은 이 제외 경로로 건너뛰지 않는다.

종료 기록이 없는 과거 작업은 자동으로 완료 처리하지 않는다. 기존 소비자가 무시했던 과거 completed 메시지는 새 코드 배포만으로 재생되지 않는다. 검증된 종료 메시지를 다시 전달하거나 생산자가 다시 관측해 보내야 하며, 그전에도 백그라운드 제한 때문에 새 복구 뒤로 밀린다. retirement는 학습/복구 COMPLETED를 새로 만들어 내거나 펜싱 권한을 해제하는 기능이 아니다.

## 검증

50 HOLD + 새 사건 + 활성 복구 순서, 1건 제한·공정성·cooldown, 완료/취소 세대 대조, ACK/취소 보존, outbox/예산 제한, 종료 입력의 source/UID/CAS, scan 행 재사용을 회귀 테스트한다. 실제 161초/70초 지연 감소는 배포 후 사건 수신·RR 생성·종료 확인·ACK 시각과 DynamoDB 호출량으로 비교 측정한다.
