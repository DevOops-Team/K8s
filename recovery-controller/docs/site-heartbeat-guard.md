# Site 대피 전 독립 하트비트 확인 (GPU-366)

분류기는 VPN 단절과 EKS 장애를 같은 site/fence_evacuate로 보낸다.
컨트롤러는 VPN을 직접 감지한다고 가정하지 않는다. Prometheus 캐시 대신
VPN을 거치지 않는 DynamoDB 펜싱 항목을 ConsistentRead로 조회한다.

| 현재 실행의 확인 결과 | 세대 증가 전 처리 |
|---|---|
| generation·owner가 사건과 일치하고 heartbeat_at이 유효 기간 이내 | site_heartbeat_alive HOLD. 기존 학습 유지, RR 미생성 |
| 같은 실행의 유효한 UTC heartbeat_at이 유효 기간 초과 | 기존 대피 정책·재시도 한도·종료 증거·ACK 절차 진행 |
| 누락·잘못된 시각·미래 시각·owner 불일치·조회 실패 | site_heartbeat_unknown HOLD. 장애나 종료로 단정하지 않음 |

기본 유효 기간은 300초다. 선택 설정
`site_guard: {"heartbeat_timeout_seconds": 300}`으로 300..3600초를 지정한다.
이는 이번 변경의 보수적인 초기 정책값이며, 모니터링의 지표 소실 2분과 다른 기준이다.
주기와 실제 VPN 단절 시험 결과를 보고 운영 담당자와 조정한다. 설정 생략 시에도
확인은 활성화된다. 분류기·스키마·GitOps 설정 변경은 필요하지 않다.

최초 CLAIMED 잠금 전과 세대 증가 전에 모두 확인하고, 읽은 heartbeat_at과 owner를
조건부 쓰기에도 포함한다. 그사이 사이드카가 갱신하면 쓰기가 거부되고 다시 조회한다.
이미 세대가 증가한 같은 복구는 옛 하트비트로 다시 차단하지 않는다.

이 두 HOLD는 기존 저우선순위 HOLD 재확인 대상이다. 새 Kafka 사건 없이도 같은
복구를 재평가하며, 정상 하트비트가 계속 오면 계속 HOLD한다. 조회 실패는 백오프한다.
기존 세대 변경·명시 중단·다른 복구 권한이 확인되면 임의로 재개하지 않는다.

heartbeat_at은 사이드카 생존·펜싱 신원의 근거이며 trainer의 step 증가나 S3 저장 성공을
증명하지 않는다. 만료도 실제 종료 증거가 아니다. OLD_RUN_STOPPED 검증과 두 ACK는
그대로 필요하다. VPN 상태 수집·EC2 상태 조회를 새로 추가하지 않는다.

배포 후 VPN만 차단했을 때 세대·owner·retry_count가 유지되는지, 실제 워커 장애에서
하트비트 만료 뒤 대피가 시작되고 유효한 종료 증거 이후에만 새 실행이 생기는지 확인한다.
