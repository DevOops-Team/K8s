# VPN 사용자 화면 보호 스냅샷 (GPU-412)

`hold_control`의 기존 `recovery.state` payload에 선택 필드
`serviceInterruption: {kind: "vpn", blocked: boolean}`를 발행한다.
원본이 source=site, category=network, suggested_action=hold,
site_evidence.state=down/cause=management_path일 때만 생성한다.
일반 collector_unhealthy나 S3/init HOLD를 VPN으로 추측하지 않는다.

HOLD 및 CLAIMED/FENCED/REQUESTED/SUBMITTED/RESUMING 상태는 blocked=true다.
RECOVERED도 finalized=true 전에는 차단한다. IGNORED 등 종료 이력과 최종 완료는 false다.
finalized를 snapshot CAS 감시 필드에 포함해 해제 변경이 새 stateVersion으로 전달된다.

기존 Data collector는 전체 payload를 recovery_hold_state.snapshot JSONB에 보존한다.
Backend는 data.v_recovery_hold_state의 이 필드만 읽어 여러 사건을 집계하고,
Frontend는 메인을 제외한 일반 화면에 비해제형 안내 토스트·모달 오버레이를 표시한다.
관리자 역할은 화면 차단 예외이며 운영자 복구 기능은 계속 이용한다.

새 토픽·직접 Backend HTTP 호출·인증 키·Gitops 변경은 추가하지 않는다.
hold_control 활성화와 collector 상태 투영이 전제이며, 복컨→상태 투영→Backend→Frontend
순서로 반영하고 실제 VPN 장애/최종 복구 상태 전달을 별도 확인해야 한다.
