# 관리자 VPN 상태 재확인 (GPU-220 · GPU-365)

태림님 계약에 맞춰 **기존 요청 토픽·type을 그대로 쓰고 action만 recheck_vpn으로 구분**한다.
VPN 자동 정상화 감지는 유지한다. 버튼은 실제 상태 재조회 요청이며 복구 완료 승인·강제 재개가 아니다.

```text
관리자 버튼 → Backend의 기존 HOLD POST
                    ↓ recovery.evidence.request
             recovery.evidence_recheck_requested / recheck_vpn
                    ├─ 분류기: 실제 VPN·EKS·AWS 현재 상태 조회
                    └─ 복컨: 기존 서명·원본 VPN HOLD·버전·취소·실행 권한 검증
분류기 → recovery.evidence.result → 복컨: 요청 결과·UI snapshot 연결
분류기 → gpu.fault (site/none 정상화) → 복컨: 원본 연결 및 기존 종료·재개 검사
```

별도 recovery.vpn_recheck_requested 중계 type이나 두 번째 요청 메시지를 보내지 않는다.
Backend/Frontend는 기존 API와 PostgreSQL 상태 projection을 사용한다. Kafka/Data 코드는 바꾸지 않는다.
Kafka ACL 환경에서는 복컨의 기존 결과 토픽 읽기 권한을 확인한다.

## 요청

토픽 recovery.evidence.request, type recovery.evidence_recheck_requested, source backend.
키 job_id. 봉투 cluster/job_id/generation은 원본 VPN 사건의 값(옛 세대)이다.

```json
{
  "schema_version": 1, "type": "recovery.evidence_recheck_requested",
  "source": "backend", "event_id": "hold-recheck-vpn-down-12345678-1234-1234-1234-123456789abc",
  "occurred_at": "2033-05-18T03:33:20Z",
  "job_id": "j1", "generation": 1, "cluster": "eks-a",
  "payload": {
    "action": "recheck_vpn",
    "request_id": "12345678-1234-1234-1234-123456789abc",
    "source_event_id": "vpn-down", "expires_at": 2000000900,
    "requested_at": 2000000000, "state_version": 1,
    "hold_recorded_at": 1999992800, "reason_code": "collector_unhealthy",
    "actor": "operator", "note": "관리자 화면에서 VPN 현재 상태 재확인 요청",
    "signature": "<기존 HMAC-SHA256 hex>"
  }
}
```

기존 HMAC 필드 순서와 15분 만료를 유지한다. 분류기는 기존 범위 필드로 조회하며,
서명·HOLD 버전·원본 VPN 여부·현재 실행 권한은 복컨이 검증한다.
분류기가 원본을 기억하거나 복컨의 별도 전달 메시지를 기다릴 필요는 없다.
두 consumer의 처리 순서는 보장하지 않는다. 조회를 실행하는 것 자체는 학습 재개 권한이 아니다.

## 정상화 gpu.fault

source=site, category=site, suggested_action=none, collector_healthy=true.
job_id/generation/cluster는 요청의 원본 값이며 event_id는 새 값이다.
site_evidence는 state=recovered, recovers_event_id=원본 사건 ID, job_running,
관측 시각·AWS 관측 시각·터널·인스턴스 값을 담는다.

분류기는 EKS 최근 1분 표본 3개 이상, AWS 근거 60초 이내, 터널 1개 이상 UP과 정상 인스턴스가 있을 때만 발행한다.
이 실조회는 분류기 담당이다. 복컨은 원본이 실제 site/network/hold·management_path인지,
작업·옛 세대·클러스터·recovers_event_id·증거 신선도가 맞는지 기존 경로에서 검증한다.

recheck_request_id/source_event_id 추가 태그는 필수가 아니다. 태그가 없으면 기존 자동 정상화와 같은 검증을 거친다.
선택 태그가 있으면 인증된 요청과도 대조한다. 요청이 먼저 처리되지 않았다면 잠시 재조회하고,
만료·잘못된 신원은 재개에 사용하지 않는다. 거절된 선택 태그 사건을 이력 스캔으로 우회 적용하지 않는다.

분류기가 취소나 새 세대를 놓치더라도 복컨은 현재 취소·종료·실제 새 배치·펜싱 권한을 재검사한다.
중단하지 않은 과거 HOLD는 이력만 종료한다. VPN 때문에 중단한 실행은 워커 준비·옛 실행 종료·두 ACK·복원 검사를 이어간다.

## 결과

토픽 recovery.evidence.result, type recovery.evidence_recheck_result, source classifier.
event_id=hold-recheck-result/<source_event_id>/<request_id>.
봉투의 작업·옛 세대·클러스터는 요청과 같고 payload는 request_id/source_event_id/action/result_code다.

| result_code | 의미 | 추가 필드 |
| --- | --- | --- |
| published | 정상화 사건 발행, 학습 복구 완료 아님 | new_event_id 필수 |
| still_down | 조회했지만 아직 정상 아님 | 없음 |
| lookup_failed | 조회 실패, 정상화 판정 안 함 | 없음 |
| execution_inactive | 취소됐거나 더 새 세대 있음 | 없음 |

같은 (source_event_id, request_id)는 한 번만 처리한다. still_down/lookup_failed 뒤에는 새 UUID로 다시 요청한다.
만료 요청은 분류기가 결과 없이 버려도 복컨이 15분 만료를 반영하여 pending을 해제한다.

결과가 요청 수신·인증·접수보다 먼저 도착하면 복컨은 좁은 결과 inbox에 영속 보관한다.
해당 서명 요청이 검증·접수된 뒤에만 UI 결과로 연결한다. 다른 작업·세대·클러스터나 상충 결과는 거절한다.
결과와 실제 정상화 사건의 도착 순서도 가정하지 않는다. 결과만으로 HOLD·세대·실행 권한을 바꾸지 않는다.

## PostgreSQL·화면

snapshot.availableActions의 recheck_vpn만 활성화하며 vpnRecheck.pending 동안 중복 버튼을 잠근다.
Data 023 요청 뷰는 기존 두 action만 다루므로 Backend는 기존 상태 snapshot JSON의 vpnRecheck를 읽는다.
접수 전 거절도 이 snapshot에 표시하되, 다른 pending 요청은 덮어쓰지 않는다.

## 정상화 전 생명주기 사건

VPN 정책은 단절 중 펜싱 세대만 올리고 RR·새 JobSet 제출을 하지 않는다.
정상화 수신 → 워커 실제 연결·안정 구간 확인 이후에야 기존 복구를 재개하고 RR을 제출한다.
따라서 **이 VPN 경로가 정상화 전에 새 세대 job.submitted/job.resumed를 발행하는 경로는 없다.**
옛 실행의 job.fenced는 발생할 수 있다. 수동 제출·다른 복구·사용자 취소로 실제 새 실행이 확인되면 기존 VPN 복구로 덮어쓰지 않는다.

운영 E2E는 원본 기억이 없는 분류기 재시작, 결과 선도착, 정상화 선도착, 아직 단절, 조회 실패,
취소, 새 배치, 만료, 원본 세대1/펜싱 세대2를 함께 확인한다. 정책 기본값·Secret·GitOps는 변경하지 않는다.
