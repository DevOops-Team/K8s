# GPU-219 스팟 예고의 작업 식별과 HOLD

## 분류기와 복구 컨트롤러의 경계

분류기가 노드의 학습 작업을 조회한다. 컨트롤러는 전달받은 작업·세대만 검증하고,
노드 이름으로 다른 작업 등록 기록을 뒤져 복구 대상을 추측하지 않는다.

| 분류기 조회 결과 | 분류기 동작 | 컨트롤러 동작 |
|---|---|---|
| 정상 조회에서 작업·세대 식별 | job_id/generation을 포함한 gpu.fault | 기존 펜싱·배치 검증 후 QUARANTINE_AND_RETRY → moveToSpare |
| 정상 조회에서 작업 0개 | 복구 사건 미발행 | 입력 자체가 없으므로 HOLD·세대 변경·RR 없음 |
| timeout/권한 오류/수집 근거 부족 | job_id 없이 gpu.fault 발행 | HOLD / job_identity_unresolved |
| 작업은 있지만 실행 세대 미확인 | generation 없이 발행 | HOLD / job_identity_unresolved |
| 작업·세대는 있지만 대상 노드 없음 | 불완전한 사건 | HOLD / node_identity_unresolved |

확인한 Monitoring의 enrich._cluster_jobs는 조회 실패를 None, 정상 빈 결과를 빈 tuple로 구분한다.
빈 결과일 때 kube-state-metrics의 신호 시각 직전 수집 상태도 확인한다. pipeline._node_lost는
스팟/노드 소실의 정상 빈 결과를 미발행한다. 현재 복수 작업이 잡혀 하나로 특정하지 못할 때도
job_id 없는 한 건을 보낸다. 작업별 fan-out이 구현됐다고 가정하지 않는다.
이는 현재 분류기의 관측 계약이며 완전한 실제 종료 증거나 모든 관측 지연에 대한 보장은 아니다.

## 이번 컨트롤러 변경

이전에는 미식별 사건이 HOLD여도 action에 QUARANTINE_AND_RETRY가 남을 수 있었다.
이제 source=spot 또는 legacy spot_interruption 입력은 작업/세대가 없으면 판단 단계부터
명확히 action=HOLD, reason=job_identity_unresolved로 결정한다. 식별된 사건도 노드가 없으면
node_identity_unresolved/HOLD로 보존하며 노드 필드 누락 때문에 소비 파티션을 막지 않는다.

- execute: inbox 저장 → Kafka offset commit → HOLD. fencing/owner/retry_count/승인본/노드/JobSet 변경 없음.
- observe: OBSERVED + action=HOLD + 동일 사유만 기록한다.
- 명시적 none/refuse 및 unknown cluster의 기존 판단을 바꾸지 않는다.
- HOLD 결과는 recovery.held로 내며 reason_code도 job_identity_unresolved다.
- 같은 사건 재수신/폴링으로 새 복구를 만들지 않는다. 기존 HOLD를 자동 해제하거나 다른 job_id로 채우지 않는다.
- 작업·세대·노드가 식별되면 기존 moveToSpare·종료 증거·배치/승인본 검증을 그대로 따른다.

## 적용과 검증

이 변경은 K8s 복구 컨트롤러 로직·테스트·문서만 수정한다. Monitoring 1.58.0의 빈 노드 사건
억제 로직이나 GitOps 설정, EKS 노드 수 보충은 변경하지 않는다. 스팟 노드 용량 보충은
클러스터/노드 관리 담당이며 새 학습 JobSet 생성과는 별개다.

회귀 시험은 미식별 사건의 Kafka 저장/커밋/HOLD/outbox, fencing/배치 조회·claim·RR 미호출,
중복 사건, legacy 입력, 정상 작업의 moveToSpare, observe 이유 보존을 검증한다.
실제 FIS의 학습 중 노드 회수 → 승인본 복원·첫 step 확인은 노드 용량 확보 후 공동 시험한다.
