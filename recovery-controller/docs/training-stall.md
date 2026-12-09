# 학습 멈춤 사건 수신과 안전한 재개 (GPU-284)

Monitoring #440 / `docs/classifier.md` 3.4절의 `stall`은 새 토픽이나 `job.failed`가 아니다.
컨트롤러는 기존 `gpu.fault` 구독으로 사건을 수신한다. `job.lifecycle`의 `job.failed`는 선행조건이 아니다.

## 입력 계약

```json
{
  "source": "pod",
  "category": "app",
  "suggested_action": "restart_in_place",
  "job_id": "abc",
  "generation": 1,
  "cluster": "eks-a",
  "node": null,
  "dedup_key": "eks-a/abc/g1|stall|2026-11-25T01:00:00Z",
  "raw": {"metric": "train_current_step", "exit_code": null}
}
```

실제 봉투에는 고유 `event_id`와 기존 fault 계약 필드가 필요하다. `fault.detected` 봉투의 payload 및 기존 직접 payload 수신 경로를 사용한다.
두 stall 표지(`dedup_key` 가운데 칸, `raw.metric`)가 맞으면 `routing_reason=training_stalled`로 기록한다.
이 표지는 **원인 기록용**이며 종료 증거가 아니다. 기존 `hold`/`refuse`/`none`, 수집기 이상, 신원·재시도 한도 검증을 우회하지 않는다.
90초의 무진행 판정은 분류기 책임이며 복구 실행은 `job.failed`를 300초 기다리지 않는다. 단, 기존 최종 결과 outbox는 뒤늦은 `job.failed` ID를 연결하기 위해 `job_failed_wait_seconds`(기본 300초) 동안 발행을 유예할 수 있다. 이 결과 발행 유예는 세대 증가·종료 요청·ACK·재개 실행을 막는 대기가 아니다.

## 실행 순서

1. 유효한 사건을 `RETRY_GROUP`으로 판단하고 기존 claim·세대 증가 경로를 실행한다. observe에서는 실행하지 않는다.
2. `restartInPlace` RR에는 옛 `jobRef`, 새 세대, 고정 종료 기한, 검증된 원본 JobSet과 **옛 세대 배치 노드**를 넣는다. 사건의 `node=null`을 임의 노드로 채우지 않는다. 배치 정보가 불완전하면 기존 HOLD 조건을 따른다.
3. relocator가 옛 관리 JobSet 삭제를 요청한다. 기존 trainer는 이 시점에 Running일 수 있다. 세대 증가·하트비트 단절·STOP 파일 생성·관리 객체 삭제만으로 종료를 확정하지 않는다.
4. 워커 종료 확인 등 기존 신뢰 경로로 옛 실행 종료 증거를 수집한다. 컨트롤러가 검증된 `OLD_RUN_STOPPED`를 조건부 저장한 **다음** `devoops/recovery-stop-recorded=true` ACK를 보낸다.
5. relocator의 신규 JobSet 신원 보고를 조건부 저장한 다음 복구 ID/세대/JobSet UID/RR UID에 묶인 두 번째 ACK를 보낸다. dispatcher는 이 ACK 전 워커 지명을 보류하는 기존 계약을 유지한다.
6. 같은 실행 신원의 승인본 복원·첫 완료 step 근거로 완료를 판단한다. `job.failed`가 끝까지 없어도 이 흐름을 진행할 수 있다.

종료 증거가 없으면 기다리고, 고정 `stop_wait_deadline`을 넘기면 HOLD한다. 기본 stop timeout은 900초이며 설정값을 따른다. 중복 수신·runner 재생성이 RR/세대/종료 기한을 새로 만들지 않는다. 잘못된 세대나 DB 저장 실패에서는 ACK를 보내지 않는다.

## 검증과 활성화

`tests/test_training_stall.py`는 실제 Kafka intake → Runner → Workflow → RelocationClient/RelocationInputs → RR status 검증/조건부 DB 기록 → 두 ACK의 연결을 fake 외부 API로 검증한다. 외부 서비스와 학습 프로세스는 실행하지 않으므로 EKS 통합 완료를 뜻하지 않는다.

이번 변경은 Monitoring/GitOps `ENABLED_SIGNALS`나 CI를 수정하지 않는다. 켜기 전 EKS 통신 버리기 1건으로 다음을 대조한다:

- 주입·알람·사건 발행 시각과 `stall` 표지, 단일 사건 ID.
- `job.failed` 없는 상태의 RR 생성, 기존 실행 종료 요청 및 워커 종료 증거.
- DB `OLD_RUN_STOPPED` → 첫 ACK → 신규 JobSet UID/DB 기록 → 두 번째 ACK 순서.
- 새 세대 승인본 복원·첫 완료 step·COMPLETED 및 중복 실행 없음.
- 종료 확인 불가 시 HOLD와 신규 실행 보류. 실환경 미실행 항목은 따로 기록한다.
