# 잠금 충돌 사건의 종료 결과 (GPU-349)

잠금만으로 중복이라고 단정하지 않는다. 현재 펜싱 세대가 더 크고 이번 사건이 복구
권한을 소유하지 않으면 STALE / execution_generation_superseded로 종료한다.
같은 세대의 권한 보유 복구가 진행 중이고 작업·클러스터·세대·장애 신원이 일치하며
동일 dedup_key 또는 동일 Pod 실패 증거가 있을 때만 IGNORED / existing_recovery_linked로
종료하고 related_event_id를 남긴다. 다른 노드·새 Pod·다른 원인·모호한 잠금·끊어진 참조는
HOLD 유지한다. 기존 RR 또는 중단 절차가 있는 건은 이 경로로 종료하지 않는다.

기존 잠금 HOLD도 보류 재평가 주기에 확인한다. 원래 이벤트와 미발행 HOLD 결과를
보존하고 새 result_sequence로 종료 결과를 발행한다. 잠금·세대·ACK·RR을 수정하거나
학습을 새로 제출하지 않는다. 스냅샷 reasonCode 및 relatedEventId도 발행한다.
Backend는 동일 source_event_id·jobId의 확인된 종료 스냅샷을 과거 HOLD 행에 별도 현재
상태로 붙인다. Frontend는 종료된 건을 ‘보류’ 결과 필터에서 제외한다. 스냅샷 미반영이나
관계를 확인하지 못한 사건은 보류에서 계속 보인다.

반영 순서: 복컨·수집기 투영 → Backend → Frontend. 새 migration·이력 삭제 없음.
운영 배포·실환경 전환은 별도 확인한다.
