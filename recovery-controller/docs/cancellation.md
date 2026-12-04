# 명시적 취소와 observe 전환 (GPU-305)

## 사유와 정리 계약

| RR `devoops/recovery-cancel` 값 | 의미 | relocator가 정리해야 할 범위 |
| --- | --- | --- |
| user_stop | 명시적인 사용자 학습 중단 | 이 RR에 연결된 옛·새 JobSet |
| operator_cancel | 운영자가 복구와 학습을 명시적으로 종료 | 이 RR에 연결된 옛·새 JobSet |
| 기존 권한 상실 사유 | 다른 복구로 권한이 넘어감 | 기존 RR이 만든 새 JobSet만 |

본 변경은 복구 컨트롤러의 입력 검증·취소 의도 영속화·RR 주석 전달을 구현한다. relocator의 두 사유별 양쪽 JobSet 정리 구현/릴리스와 종료 확인은 별도 의존성이다. 주석 PATCH 성공은 종료 요청 전달 성공이며 실제 Pod 종료 증거나 job.cancelled 성공을 뜻하지 않는다. 세대·UID가 다른 재생성 객체나 다른 RR의 실행을 지우면 안 된다.

## 사용자 중단 사건 입력

기존 job.lifecycle 소비에서 job.cancelled와 job.stopped를 durable inbox에 저장한다. 다음을 모두 확인할 때만 user_stop으로 연결한다.

- schema_version=1, source=job-watcher 또는 backend. source 문자열은 생산자 구분이고 인증 증명이 아니다. 현재 Kafka PLAINTEXT 신뢰 경계를 확대하지 않는다.
- payload.reason=user 또는 user_stop, 시간대가 있는 payload.requested_at, job_id·양의 정수 generation·실제 관리 JobSet UID(payload.jobset_uid). envelope/payload 신원 충돌은 거부한다.
- 현재 펜싱의 복구 ID·세대와 해당 복구 사건을 대조한다. 옛 실행이면 현재 등록 placement_generation/jobset_uid와 대조한다. 새 실행이면 new_jobset_uid와 payload.recovery_id가 현재 복구와 같아야 한다. 알려진 클러스터도 대조한다.
- job.stopped라는 이름이나 exit 75만으로 사용자 요청을 추측하지 않는다. reason 없는 stopped, fencing 사유, 신원 누락은 IGNORED/STALE로 남기고 취소하지 않는다.

현재 복구 레코드의 explicit_cancel_request에 사유·입력 ID·actor·대상 RR·from/to 세대를 조건부 기록한다. worker가 요청을 읽고 현재 권한을 다시 확인한 뒤 자율 복구를 중단(IGNORED/NONE)하고 RR에 취소 주석을 보낸다. API 실패는 5~300초 backoff로 재시도한다. 권한이 다른 복구로 바뀌면 전체 종료 요청을 더 보내지 않는다. 새 RR/세대 증가나 retry_count 초기화는 하지 않는다.

같은 사유의 재전달은 멱등이며, 기존 권한 상실 주석을 명시적인 전체 종료 사유로 승격할 수 있다. 명시적 전체 종료 주석을 권한 상실 사유로 다시 낮추지 않는다. 기존 HOLD 결과 outbox와 cancel_history에 변경 이력을 보존한다.

현재 RR 생성 전이라면 현재 복구 ID에 묶어 RR 등록을 기다린다. 복구가 아닌 일반 작업의 확인된 사용자 중단은 job# 항목에 user_stop_generation/jobset_uid/event_id를 기록해 동일 세대의 늦은 장애 사건이 학습을 다시 만들지 않게 한다. 수동 재시작의 새 세대는 이 이전 세대 표시로 차단하지 않는다.

## 운영자 명시 취소 / 사용자 요청 수동 전달

프로젝트 root(recovery-controller)에서 실행한다. 운영자의 AWS 신원과 복구/펜싱 테이블 조회·취소 의도 쓰기 권한을 사용한다. 토큰/DB 비밀번호를 추가하지 않는다.

```bash
python tools/request_recovery_cancel.py \
  --recovery-table <실제 복구 테이블> \
  --fencing-table devoops-prod-fencing --region us-east-2 \
  --recovery-id <현재 복구 사건 ID> --reason operator_cancel \
  --note '운영 종료 승인 번호 및 확인 근거'
```

사용자의 실제 중단 요청을 운영자가 확인해 대신 전달할 때만 --reason user_stop을 사용하고 note에 요청 참조를 적는다. STS caller ARN은 감사 정보이며, 실제 권한은 AWS IAM이 제한한다. 현재 소유한 복구와 기존 RR이 없으면 도구는 중단한다. 같은 RR에 이미 요청이 있으면 먼저 기록된 요청을 보존한다. 출력은 요청 등록이지 종료 완료가 아니다.

## observe

observe 전환은 기존 RR·세대·단계·마감을 보존하고 자율 복구를 더 진행하지 않는다. 모드 전환 자체로 observe_mode_cancel을 새로 만들거나 PATCH하지 않는다. 이전 버전에서 남긴 미전달 observe_mode_cancel도 자동 재시도하지 않는다. 이미 전달된 취소 주석/종료를 자동으로 되돌리지는 않으며 사람이 확인해야 한다. 과거 사유의 조회/분류 호환은 유지한다.

명시적인 사용자/운영자 취소 의도는 observe에서도 전달한다. 이는 모드 전환의 자동 조치가 아니라 별도로 승인된 중단 요청이다. execute로 돌아와도 기존 마감/재시도 횟수를 초기화하지 않는다.

## 프론트에서 끝까지 연결하기 위한 남은 조건

이번 확인 시 Backend internal/service/stop.go는 RECOVERING 작업 중단에 409 RECOVERING을 반환한다. Backend는 별도 job.cancelled Kafka 사건을 직접 발행하지 않고, 관리 JobSet에 stop-reason=user를 붙여 삭제한 뒤 job-watcher가 결과를 발행한다. 또한 job-watcher는 RR이 있는 삭제를 job.fenced로 우선 분류한다.

따라서 컨트롤러 입력 경로가 준비돼도 복구 중 프론트 버튼의 E2E가 완료됐다고 주장하면 안 된다. Backend/데이터 담당과 복구 중 중단 허용 및 위 계약의 명시적인 사용자 요청 전달을 연결해야 한다. 그전에는 운영 도구로 검증된 요청을 전달할 수 있다. 원본 reason 없는 stopped/fenced를 사용자 요청으로 바꿔 해석하지 않는다. 실제 양쪽 JobSet 정리, 이벤트 발행 및 프론트 CANCELLED는 relocator/생산자 연결 후 E2E 검증한다.
