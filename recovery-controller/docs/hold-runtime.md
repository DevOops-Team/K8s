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
현재 발행 간격은 기존 snapshot_seconds(기본 30초)를 유지한다.

관리자 VPN 상태 재확인은 기존 결과 토픽도 구독한다. 요청·결과만으로 재개하지 않으며,
계약과 다른 파트 연결 범위는 [VPN 재확인](vpn-recheck.md)을 따른다.
