# 잠금 충돌 사건의 종료 결과 (GPU-349)

잠금만으로 중복이라고 단정하지 않는다. 펜싱 recovery_id/from/to 세대·진행 단계와
해당 복구 기록의 작업·클러스터·옛 세대·확정된 전체 그룹 액션을 확인한다.
RETRY_GROUP / QUARANTINE_AND_RETRY / FENCE_AND_EVACUATE가 같은 옛 학습 그룹을
처리 중이면 Pod UID·노드·원인·dedup_key가 달라도 IGNORED / existing_recovery_linked로
종료하고 related_event_id를 남긴다. 실제 펜싱 세대가 이미 옛 세대+1이어도 그룹 연결을
먼저 판단한다. 새 세대 사건, 다른 작업·클러스터, 알려진 다른 JobSet UID는 그룹에
연결하지 않는다. 기존 복구가 종료되었거나 범위가 확인되지 않으면 더 낮은 세대는
STALE / execution_generation_superseded, 관계가 모호한 현재 세대는 HOLD를 유지한다.

그룹 범위를 확인하지 못해도 기존의 정확한 동일 장애 증거 비교는 유지한다.
취소·정리 전용/중단 대기 복구를 전체 그룹 재개로 추정하지 않는다. 이번 사건이 이미
자신의 RR 또는 중단 절차를 보유한 경우 이 경로로 종료하지 않는다. 새 사건은 노드별
입력 준비 전에 그룹 포함 여부를 확인하므로 불필요한 노드별 HOLD/새 claim을 피한다.

기존 잠금 HOLD도 보류 재평가 주기에 확인한다. 원래 이벤트와 미발행 HOLD 결과를
보존하고 새 result_sequence로 종료 결과를 발행한다. 잠금·세대·ACK·RR을 수정하거나
학습을 새로 제출하지 않는다. 스냅샷 reasonCode 및 relatedEventId도 발행한다.
Backend는 동일 source_event_id·jobId의 확인된 종료 스냅샷을 과거 HOLD 행에 별도 현재
상태로 붙인다. Frontend는 종료된 건을 ‘보류’ 결과 필터에서 제외한다. 스냅샷 미반영이나
관계를 확인하지 못한 사건은 보류에서 계속 보인다.

반영 순서: 복컨·수집기 투영 → Backend → Frontend. 새 migration·이력 삭제 없음.
운영 배포·실환경 전환은 별도 확인한다.
