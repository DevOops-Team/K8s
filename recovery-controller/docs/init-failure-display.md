# init 대표 사유와 상세 표시 (GPU-349)

같은 실행으로 검증된 비일시 ckpt-init 오류가 있으면 분류기/초기화 사건의 도착 순서와
관계없이 대표 HOLD의 reason을 ckpt-init 판정으로, hold_reason_code를
init_non_transient_failure로 저장한다. 최초 사건 ID·원본 event·HOLD 시각·이력은 유지한다.
분류기 선도착인 경우 이전 사유는 previous_hold_reason에도 남긴다. 추가 HOLD 알림을
만들지 않는다. 기존에 검증된 related_init_failure가 남아 있는 classifier HOLD도 상태
스캔에서 CAS로 보정한다. 이미 재개·일반 RR·운영자 재검토가 진행 중인 건은 덮어쓰지 않는다. init 정리 요청만
진행 중인 HOLD는 원인 정규화가 가능하며 정리/ACK 상태는 바꾸지 않는다.

init detail은 transient와 허용된 error_code만 저장하고 원문 error·URL·자격증명·실수형
SDK 상세는 저장/발행하지 않는다. download_failed의 AccessDenied/403, 인증 오류,
객체 없음, 연결 실패를 구분한다. 설정/세대/소유권/작업 등록/다운로드 감시 사유도 보존된
init_reason으로 표시한다. initFailureCode는 상태 스냅샷의 표시 정보이며 실행 정책을
변경하지 않는다. 새 error_code는 사업 이벤트 digest에서 제외해 업그레이드 후 같은
Kafka 사건 재수신이 충돌하지 않게 한다.

기존 기록에 error 정보가 이미 버려져 있으면 S3 403으로 복원·추측하지 않는다.
이 경우 비일시 실패/상세 원인 미확인으로 표시한다. 새 Kafka 수신은 세부 코드가 남는다.
정책은 여전히 원래 exit_code·transient·실행 신원 검사에 따른다. 일시 다운로드 오류를
권한 오류로 바꾸거나 모든 init 오류를 비일시 오류로 만들지 않는다.

반영 순서: 복컨 → 상태 수집 → Backend → Frontend. 새 DB migration은 필요 없다.
