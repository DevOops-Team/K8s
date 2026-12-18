"""다른 파트와 맞물리는 이름들. 이름을 바꿀 때는 이 파일만 고친다.

근거: JobSet 템플릿 합의안(11/05 확정), 체크포인트 규약(11/05 확정), K8s 아키텍처(11/05 네임스페이스).
"""
import os

# --- Kueue / JobSet API
KUEUE_GROUP, KUEUE_VERSION = "kueue.x-k8s.io", "v1beta2"
JOBSET_GROUP, JOBSET_VERSION = "jobset.x-k8s.io", "v1alpha2"
KUEUE_NS = os.getenv("KUEUE_NAMESPACE", "kueue-system")   # Kueue가 도는 곳 = MultiKueue kubeconfig Secret 위치
LABEL_QUEUE = "kueue.x-k8s.io/queue-name"
LABEL_PRIORITY = "kueue.x-k8s.io/priority-class"
GPU = "nvidia.com/gpu"

# --- 재배치 요청 CRD (장애복구 파트가 쓰고 재배치 실행기가 읽음)
RR_GROUP, RR_VERSION, RR_PLURAL = "scheduling.devoops.site", "v1alpha1", "relocationrequests"

# --- 잡(JobSet)에 붙이는 어노테이션: 디스패처가 읽음
ANN_TARGET = "devoops/target-cluster"        # 이 클러스터로만
ANN_PREFERRED = "devoops/recovery-source-cluster"  # 복구 원래 클러스터 우선, 부족하면 다른 곳 (ADR-38)
ANN_EXCLUDE = "devoops/exclude-clusters"     # 쉼표 구분, 이 클러스터들은 빼고
ANN_MANUAL = "devoops/manual-dispatch"       # "true"면 디스패처가 손대지 않음 (실습용 수동 지명)

# --- 디스패처가 Workload에 남기는 기록
ANN_NOMINATED_AT = "devoops/nominated-at"    # 지명 시각 (epoch 초)
ANN_TRIED = "devoops/tried-clusters"         # 지명했지만 못 들어간 클러스터
ANN_RESERVED = "devoops/reserved-cluster"    # 들어갈 워커가 없어서 찜해 둔 클러스터 (지명하면 지움)
# 실제 배치 기록 (JSON). 학습 Pod가 전부 Running일 때만 쓰고 지우지 않는다 -> 장애 직전 배치가 남음.
# Backend 복구 조회 API가 읽는다 (GPU-268, scheduling/dispatcher/PLACEMENT.md)
ANN_PLACEMENT = "devoops/placement"
ANN_HELD_FOR = "devoops/held-for"            # 쿼터 차례를 지키는 Workload의 namespace/name (ADR-41)
ANN_HELD_AT = "devoops/held-at"
ANN_HELD_UID = "devoops/held-for-uid"        # 같은 이름으로 재생성된 잡과 구별
ANN_QUOTA_BYPASSES = "devoops/quota-bypasses"  # 대기 시작 시각·새치기 UID 목록 (기준 N개에서 멈춤)

# --- 잡 라벨 (백엔드가 최초 제출 때 붙임. 세대 = 같은 학습의 몇 번째 실행인지, 원본은 DynamoDB)
LABEL_JOB_ID = "devoops/job-id"
LABEL_GENERATION = "devoops/generation"
LABEL_FF_TEST = "devoops/ff-test"             # 장애 판단 기준 시험 이름 (ADR-55)
ANN_RECOVERY_ID = "devoops/recovery-id"      # 재제출본에만. = 재배치 요청 spec.requestId = 펜싱 기록 recovery_id
ANN_TRACEPARENT = "devoops/traceparent"     # W3C 추적 문맥. RR(복구 컨트롤러가 씀)·재제출 JobSet·Pod template(relocator가 씀, GPU-324)

# --- 재배치 요청에 붙이는 어노테이션: 요청을 만든 쪽(복구 컨트롤러·사람)이 씀
ANN_STOP_CONFIRMED = "devoops/old-execution-stopped"   # "true" = 옛 실행이 멈춘 걸 다른 방법으로 확인함
# 복구 컨트롤러 -> relocator 제어 신호 (ADR-50). spec은 만든 뒤 못 바꾸므로 이 셋만 주석으로 받는다.
# RR 수정은 입장 정책으로 복구 컨트롤러(와 관리자)만 할 수 있다
ANN_STOP_RECORDED = "devoops/recovery-stop-recorded"   # "true" = 컨트롤러가 펜싱 표에 OLD_RUN_STOPPED를 기록함 -> 재제출해도 됨
ANN_CANCEL = "devoops/recovery-cancel"                 # 값 = 이유. 권한 잃음·이미 끝난 복구 -> 만든 JobSet 철회
# 아래 이유면 새 세대만이 아니라 옛·새 JobSet을 모두 정리한다 (GPU-305). 그 밖의 값은 새 세대만 철회
CANCEL_USER_STOP = "user_stop"              # 사용자가 학습을 중단함
CANCEL_OPERATOR = "operator_cancel"         # 운영자가 이 복구를 명시적으로 취소함
CANCEL_ALL_GENERATIONS = {CANCEL_USER_STOP: "학습 중단", CANCEL_OPERATOR: "운영자 취소"}
# 값 = JSON. 컨트롤러가 펜싱 표 self_fence_*를 읽고 확인한 옛 세대 Pod 전원 종료 기록 (ADR-49, GPU-255).
# 워커 API에 닿지 않을 때만, SELF_FENCE_EVIDENCE=on일 때만 relocator가 그 워커의 종료 증거로 쓴다
ANN_SELF_FENCE = "devoops/self-fence-verified"
# 값 = JSON(정규화). 컨트롤러가 서명 승인·EC2 상태로 옛 세대 전체 실행 종료와 재생성 차단을 검증하고
# 펜싱 표에 고정한 증거 (GPU-304). 워커에 옛 객체가 남아 있거나 Held여도 relocator는 이것을 종료 증거로 쓰고,
# 값을 그대로 status.recoveryProgress.oldRunStopEvidence에 옮긴다 (컨트롤러가 완전 일치를 대조, GPU-297)
ANN_STOP_VERIFIED = "devoops/old-run-stop-verified"
# 값 = JSON(정규화). 평소 경로: 컨트롤러가 워커 API로 옛 JobSet·Workload·Pod 소멸을 확인한 증거 (GPU-318).
# relocator는 WaitingForStop·마감 전에만, 현재 RR·세대·워커 합집합과 맞을 때 그대로 oldRunStopEvidence에 옮긴다
ANN_WORKER_STOP = "devoops/worker-stop-verified"
WORKER_STOP_SOURCE = "recovery-controller-worker-api"

# --- 펜싱 / 노드
LABEL_FENCED = "devoops/fenced"              # MultiKueueCluster에 "true" -> 새 잡 안 보냄
# 디스패처가 fenced를 보고 루프를 끝까지 돈 뒤 남기는 그 루프의 시작 시각 (RFC3339 UTC, 초 단위 버림).
# 라벨 붙인 시각 T보다 크면(>) 옛 정보로 돌던 루프는 끝났다는 뜻 (EKS OFF 절차, GPU-125)
ANN_FENCED_ACK = "devoops/fenced-ack"
# 펜싱을 붙인 쪽 (GPU-277). "eks-off" = eks_gate fence, "relocator" = 장애복구 격리. 쉼표로 나열한 집합 (common/fence.py).
# 겹치면 덮어쓰지 않고 더한다 (GPU-341). 디스패처는 적힌 쪽 모두의 조건이 맞아야 푼다. 없으면 사람이 푼다
ANN_FENCED_BY = "devoops/fenced-by"
FENCED_BY_EKS_OFF, FENCED_BY_RELOCATOR = "eks-off", "relocator"
# EKS OFF 펜싱을 처음 본 루프의 워커 식별값 (워커 ClusterQueue UID). EKS를 다시 만들면 값이 바뀐다 -> 자동 해제 조건
ANN_FENCED_WORKER = "devoops/fenced-worker-id"
# relocator 펜싱 회차 (GPU-341). relocator가 라벨을 붙일 때 남기고, 라벨을 지울 때 같이 지운다
ANN_FENCED_AT = "devoops/fenced-at"              # 이번 회차 펜싱을 처음 붙인 시각 (RFC3339 UTC)
ANN_FENCED_REQUESTS = "devoops/fenced-requests"  # 이번 회차에 이 클러스터를 펜싱한 재배치 요청 "<ns>/<이름>:<UID>" 쉼표 구분
# 디스패처가 펜싱을 자동으로 푼 마지막 기록 (JSON: 시각·붙인 쪽·요청·조건 충족 시작 시각). 지우지 않는다
ANN_AUTO_UNFENCED = "devoops/last-auto-unfence"
# 라벨과 함께 지우는 펜싱 표시
FENCE_MARKS = (ANN_FENCED_BY, ANN_FENCED_WORKER, ANN_FENCED_AT, ANN_FENCED_REQUESTS)
TAINT_FAULTY = "devoops/faulty"              # 고장 노드 taint (NoSchedule)
# relocator가 노드를 격리(cordon + TAINT_FAULTY)할 때 같이 남기는 기록 (GPU-341). 스케줄러가 읽는 값이 아니라 주석으로 둔다.
# 이미 기록이 있는 노드(먼저 격리한 요청이 있음)는 덮어쓰지 않는다. 격리를 풀 때 셋 다 같이 지운다
ANN_FAULTY_REASON = "devoops/faulty-reason"  # 격리 원인 = RR spec.reason 그대로 (hardware·straggler 등). 없으면 "unknown"
ANN_FAULTY_AT = "devoops/faulty-at"          # 격리한 시각 (RFC3339 UTC)
ANN_FAULTY_BY = "devoops/faulty-by"          # 격리한 재배치 요청 "<네임스페이스>/<이름>"
# 격리한 노드의 검사·복귀 (GPU-341, relocator/node_return.py). 격리를 풀 때 위 셋과 같이 지운다
ANN_FAULTY_CHECK = "devoops/faulty-check"    # 이 격리 건의 검사 결과: "slow" 또는 "error". 통과면 격리를 풀므로 남지 않는다
ANN_FAULTY_REPLACE = "devoops/faulty-replace"  # 교체 대상 표시. 값 = 이유 ("hardware"·"slow"·"error"·"recurrence")
ANN_FAULTY_CHECK_ATTEMPTS = "devoops/faulty-check-attempts"  # 이 격리 건에서 오류로 끝난 검사 횟수. 정해진 횟수에 닿으면 교체
# 검사를 통과해 격리를 푼 시각. 풀 때 남기고 지우지 않는다. 이 노드가 또 straggler로 격리되면 검사 없이 교체한다.
# 인스턴스가 바뀌면 노드 객체가 새로 생겨 같이 사라진다
ANN_FAULTY_RETURNED_AT = "devoops/faulty-returned-at"
# relocator가 그 노드의 인스턴스를 종료한 시각 (NODE_REPLACE_ENABLED=on일 때만). 노드그룹이 새 인스턴스를 채운다
ANN_FAULTY_REPLACED_AT = "devoops/faulty-replaced-at"
# 검사 Job에 남기는 격리 건 표시 (노드 이름·UID. 격리한 요청·시각은 ANN_FAULTY_BY·ANN_FAULTY_AT을 그대로 쓴다)
ANN_CHECK_NODE = "devoops/check-node"
ANN_CHECK_NODE_UID = "devoops/check-node-uid"
ANN_CHECK_ATTEMPT = "devoops/check-attempt"   # 몇 번째 검사인지 (1부터)
GPU_NODE_SELECTOR = os.getenv("GPU_NODE_SELECTOR", "devoops/gpu=true")   # GPU 노드 라벨 (11/05 아키텍처 v5, 11/10 정본 확정)
TAINT_SPARE = "devoops/spare"   # 예비 GPU 노드 taint (값 true, NoSchedule). 같은 키의 라벨도 붙음. 복구 잡만 toleration을 가짐
PLACEHOLDER_PRIORITY_CLASS = "spare-placeholder"   # 예비 노드 자리 표시 Pod

# --- 큐 / 우선순위
NAMESPACE = os.getenv("JOB_NAMESPACE", "training")
RECOVERY_QUEUE = os.getenv("RECOVERY_QUEUE", "queue-recovery")
PRIORITY_TRAINING = "training"
PRIORITY_RECOVERY = "recovery"
RECOVERY_PRIORITY_VALUE = 1000

# 두 번째 ACK: 펜싱 NEW_RUN_SUBMITTED 기록 성공 후 RR에 남긴 실행 신원 JSON
ANN_SUBMISSION_RECORDED = 'devoops/recovery-submission-recorded'
ANN_RECOVERY_REQUEST = 'devoops/recovery-request'

# 복구 거절 표시: 복구 컨트롤러가 관리 클러스터의 그 세대 JobSet에 남긴다 (GPU-380, recovery-controller/docs/rejected-jobset.md).
# 재시작 허가가 아니라 "이 실행은 복구하지 않는다"는 알림. 디스패처는 실패한 잡 자리 지키기를 바로 푸는 데만 쓴다
ANN_RECOVERY_STATE = "devoops/recovery-state"            # "REJECTED"만 쓰인다
ANN_RECOVERY_EVENT_ID = "devoops/recovery-event-id"      # 원본 사건 ID
ANN_RECOVERY_GENERATION = "devoops/recovery-generation"  # 거절한 실행 세대 (10진 문자열). JobSet 이름의 세대와 같아야 한다
ANN_RECOVERY_REASON = "devoops/recovery-reason"          # 거절 사유 (최대 1024자)
RECOVERY_REJECTED = "REJECTED"
