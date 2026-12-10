# 관리자 VPN 상태 재확인 (GPU-220 · GPU-365)

자동 정상화 감지는 유지한다. 이 요청은 **VPN 복구 완료를 승인하는 버튼이 아니라 실제 상태를 다시 조회하는 버튼**이다.
분류기 재시작 때 1시간보다 오래된 원본을 잊었거나 정상화 사건이 누락된 경우를 보완한다.
이 PR은 K8s 요청 검증·분류기 전달·결과 연결을 구현한다. Backend/화면과 분류기 수신기는 별도로 연결해야 한다.

```text
복컨 → recovery.state → 기존 PostgreSQL 상태 화면
                              ↓ 관리자: VPN 상태 재확인
Backend → 서명 요청 → 복컨: 현재 HOLD·취소·실행 권한 확인
                              ↓ 원본 사건을 포함한 조회 요청
분류기 ← recovery.vpn_recheck_requested
  ↓ VPN·AWS·수집 경로의 실제 현재 상태 조회
  ├─ 아직 단절 / 조회 실패 → 결과만 발행, HOLD 유지
  └─ 정상화 확인 → 원래 작업·옛 세대·원본 ID로 새 gpu.fault
                    ↓ 복컨: 요청 및 정상화 증거 검증
                    ├─ 중단하지 않은 과거 HOLD → 이력 종료, 학습 재시작 없음
                    └─ VPN으로 중단한 실행 → 기존 워커 준비·종료·재개 검사
```

## 메시지 계약

| 단계 | 토픽 / type | 주체 |
| --- | --- | --- |
| 서명된 운영자 요청 | recovery.evidence.request / recovery.evidence_recheck_requested | Backend → 복컨 |
| 검증 후 읽기 전용 조회 요청 | recovery.evidence.request / recovery.vpn_recheck_requested | 복컨 → 분류기 (수신기 추가 필요) |
| 조회 결과 | recovery.evidence.result / recovery.evidence_recheck_result | 분류기 → 복컨·Backend |
| 접수·소비·거부·만료 결과 | recovery.evidence.result / recovery.hold_recheck_result | 복컨 → Backend |
| 실제 정상화 증거 | gpu.fault / 기존 정상화 사건 | 분류기 → 복컨 |
| 현재 상태 | recovery.action / recovery.state | 복컨 → 기존 상태 projection |

새 토픽은 필요 없다. Kafka ACL을 사용하는 환경에서는 복컨 consumer에 기존 결과 토픽 읽기 권한이 필요하다.
source 문자열 검사는 생산자 인증을 대체하지 않는다. 기존 신뢰된 분류기 Kafka 생산 경로를 사용해야 한다.

### Backend → 복컨

기존 repair 명령의 HMAC-SHA256 계약을 그대로 사용하되 action을 recheck_vpn으로 보낸다.
서명 필드 순서는 `integrations/hold_control.py::receive`와 같다.
Backend는 DynamoDB에 접근하지 않고 기존 PostgreSQL projection의 상태 버전·원본 ID·HOLD 시각을 제출한다.

```json
{
  "schema_version": 1, "type": "recovery.evidence_recheck_requested",
  "source": "backend", "event_id": "hold-recheck-vpn-down-12345678-1234-1234-1234-123456789abc",
  "occurred_at": "2033-05-18T03:33:20Z",
  "job_id": "j1", "generation": 1, "cluster": "eks-a",
  "payload": {
    "request_id": "12345678-1234-1234-1234-123456789abc",
    "source_event_id": "vpn-down", "action": "recheck_vpn",
    "state_version": 1, "hold_recorded_at": 1999992800,
    "reason_code": "collector_unhealthy", "actor": "operator",
    "note": "VPN 복구 후 실제 상태 확인",
    "requested_at": 2000000000, "expires_at": 2000000900,
    "signature": "<기존 필드 순서의 HMAC-SHA256 hex>"
  }
}
```

management_path VPN HOLD이며 작업·세대·클러스터가 확실한 사건만 대상이다.
취소·완료, 진행 중 RR, 바뀐 실행 권한은 거절한다. UI는 snapshot.availableActions에
recheck_vpn이 있을 때만 버튼을 표시한다. 접수 시 vpnRecheck.pending=true로 중복 버튼을 숨기고,
결과 또는 15분 이내 요청 만료 후 다시 표시한다. 이 변화는 stateVersion에도 반영된다.
요청 자체로 HOLD 사유·세대·RR·재시도 횟수를 바꾸지 않는다.

### 복컨 → 분류기

검증 후 같은 요청 토픽에 type=recovery.vpn_recheck_requested, source=recovery-controller,
event_id=vpn-recheck/<request_id>로 전달한다. 키는 job_id, 봉투의 작업·세대·클러스터는 원본 값이다.

```json
{
  "action": "recheck_vpn",
  "request_id": "12345678-1234-1234-1234-123456789abc",
  "source_event_id": "vpn-down", "requested_at": 2000000000, "expires_at": 2000000900,
  "source_event": {
    "event_id": "vpn-down", "job_id": "j1", "generation": 1, "cluster": "eks-a",
    "source": "site", "category": "network", "suggested_action": "hold",
    "site_evidence": {"state": "down", "cause": "management_path"}
  }
}
```

source_event에는 원본 observed_at·aws_observed_at과 터널·인스턴스 수가 있으면 포함한다.
raw 로그·토큰·운영자 서명은 포함하지 않는다. 원본은 조회 범위의 기준이며 정상화 증거가 아니다.
분류기는 메모리에 원본이 없어도 이 범위로 실제 현재 상태를 조회해야 한다.
(source_event_id, request_id)로 중복 제거하며 만료된 요청은 재실행하지 않는다.
복컨은 보낼 메시지를 DB에 먼저 저장하므로 전송 확인 실패 시 같은 ID·본문으로 재전송한다.

### 분류기 결과와 정상화 사건

결과 봉투: schema_version=1, source=classifier, type=recovery.evidence_recheck_result,
event_id=hold-recheck-result/<source_event_id>/<request_id>, 원본 job_id/generation/cluster.
payload: request_id, source_event_id, action=recheck_vpn, result_code.

- published: 실제 정상화 gpu.fault 발행. new_event_id 필수.
- still_down: 아직 단절됨.
- lookup_failed: 조회 실패로 판정 불가.
- no_evidence: 정상화 근거 부족.
- execution_inactive / cancelled / superseded: 취소·완료·새 실행 확인.

new_event_id는 published에만 넣는다. 결과는 UI 요청을 consumed로 완료시킬 뿐,
HOLD를 종료하거나 재배치를 승인하지 않는다. 아직 단절·조회 실패면 HOLD를 유지한다.
복컨은 결과를 기존 recovery.hold_recheck_result로도 전달한다.
Backend는 두 결과 봉투를 request_id로 연결한다.

새 정상화 gpu.fault는 기존 site/none 형식과 신선한 site_evidence를 사용한다.
최상위 recheck_request_id와 source_event_id를 추가하고,
site_evidence.recovers_event_id는 같은 원본 ID로 보낸다.
작업·클러스터·옛 세대도 원본과 같다. 펜싱 세대가 2여도 사건은 원본 세대 1이며,
복컨은 현재 DB의 같은 복구·1→2 전환과 별도로 대조한다.

토픽 간 선후 관계를 가정하지 않는다. 정상화 사건이 결과보다 먼저 와도 유효한 요청과 현재 권한을 확인한다.
결과가 먼저 왔다면 new_event_id도 대조한다. 만료·신원 불일치·취소·권한 변경은 재개하지 않는다.
거절한 재조회 사건을 과거 이력 스캔으로 사용해 HOLD를 닫는 우회도 막는다.

## 연결과 시험

1. Backend: 기존 서명 요청에 recheck_vpn 허용, vpnRecheck 상태와 결과 표시.
2. Frontend: availableActions에 따라 ‘VPN 상태 재확인’ 버튼과 pending·실패·만료 결과 표시.
3. Monitoring: 새 전달 type 수신, 원본 기억 없이 실제 조회, 결과·정상화 사건의 요청 ID 연결.
4. 공통 시험: 자동 정상화, 1시간 이상 단절 후 분류기 재시작, 아직 단절, 조회 실패, 사용자 취소,
   결과/정상화 역순, 중복·만료, 원본 세대 1과 펜싱 세대 2를 확인.

이 PR은 VPN 자동 중단 정책 기본값·운영 Secret·GitOps 매니페스트를 변경하지 않는다.
K8s 테스트 통과만으로 관리자 버튼의 실환경 연결이 완료됐다고 처리하지 않는다.
