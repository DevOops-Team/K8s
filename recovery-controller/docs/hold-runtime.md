# HOLD control runtime (GPU-379)

Kafka 모드의 복구 컨트롤러 리더는 HOLD 상태 발행과 재검토 요청 수신을 항상 실행한다.
별도의 enable 스위치는 필요 없다. 이전 `hold_control.enabled: false`도 비활성화하지 않는다.
`recovery.state`는 기존 result_topic(recovery.action)에 발행하며,
recovery.evidence.request를 구독하고 결과는 recovery.evidence.result로 발행한다.

서명키가 없어도 상태 발행은 동작한다. 실행을 요청하는 재검토 명령은 기존과 같이
HOLD_COMMAND_SIGNING_KEY로 서명을 검증하고, execute 모드·상태 버전·작업 신원·세대가
일치해야 받아들인다. 이 변경은 VPN 자동 중단 정책 등 별도 실행 정책을 활성화하지 않는다.

운영 반영에는 이 코드의 이미지 배포가 필요하다. 데이터 DB 021/023 및 수집기 구독이
준비된 뒤 첫 recovery.state와 v_recovery_hold_state, v_recovery_hold_requests를 확인한다.
상태 내용 변경은 다음 스캔(기본 5초)에서 버전을 올려 발행한다. Kafka 발행 실패는
다음 스캔에서 재시도하며 성공 전에는 전달 완료로 기억하지 않는다. 재시작·리더 교체
시 기존 스냅샷도 처음 한 번 재발행하여 미전달 상태를 보정한다.

진행 중·HOLD·REVIEW·최종 확정 전 RECOVERED는 snapshot_seconds(기본 30초,
최대 60초)로 신선도를 갱신한다. Backend의 90초 기준을 유지할 수 있다.
IGNORED·STALE·REJECTED·OBSERVED·finalized=true RECOVERED는 변경 없으면
30초 재발행을 하지 않는다. resync_seconds(기본 900초, 300..86400초)마다 다시
발행하여 PostgreSQL 투영의 누락을 보정한다. 같은 내용의 재발행은 버전을 올리지 않는다.

이 최적화는 Kafka 발행량을 줄인다. 변경 감지·명령 처리를 위한 기존 5초 DynamoDB
스캔은 유지하며, DynamoDB 읽기 비용을 줄이거나 Streams를 도입하는 변경은 아니다.
전체 대조는 보존된 스냅샷의 재발행이며 삭제/TTL tombstone 동기화는 포함하지 않는다.

관리자 VPN 상태 재확인은 기존 결과 토픽도 구독한다. 요청·결과만으로 재개하지 않으며,
계약과 다른 파트 연결 범위는 [VPN 재확인](vpn-recheck.md)을 따른다.

## 배치 전 취소와 HOLD 순환 보완 (GPU-305 · GPU-349)

- 새 관리 JobSet이 생성됐지만 워커 배치 전이면 `job.cancelled`의 `cluster`가 비어 있을 수 있다. 현재 복구 ID, 새 JobSet UID, 원래 세대 + 1, 펜싱 표의 제출 단계, 미배치 상태가 모두 일치할 때만 기존 RR에 `user_stop`을 전달한다. 워커 이름이나 종료 증거를 추측하지 않는다.
- 새 사건과 진행 중인 복구를 먼저 처리하고, 배경 HOLD는 작업별로 순환한다. 한 작업에 사건이 많이 쌓여도 다른 작업이 계속 뒤로 밀리지 않도록 한다. 유효한 운영자 재검토 요청은 배경 HOLD 중 먼저 처리한다. 30초는 최소 재조회 간격이며 전체 HOLD 처리 완료 시간의 보장은 아니다.
- HOLD 재개 CAS에는 취소 요청, RR 취소, 재조회 종료 표시도 포함한다. 재평가 도중 들어온 취소를 오래된 HOLD 저장으로 덮어쓰지 않는다.

실환경 재현: `819201a5`의 새 세대 미배치 취소가 `cluster=null`로 발행되어 기존 코드에서 누락됐다. 수정 후 해당 신원 일치·불일치 및 동시 취소는 회귀 테스트로 검증했다. 운영 배포 후 RR 취소 전달은 별도 실환경 확인이 필요하다.
