# GPU-318 평상시 워커 종료 증거

복구 컨트롤러가 워커 API에서 옛 실행의 JobSet·Workload·Pod 소멸을 확인한다. relocator는 관리 JobSet 삭제, 노드 격리, 새 JobSet 제출을 맡는다. 이 계약은 자기 펜싱과 서명된 수동·EC2 증거 경로에 영향을 주지 않는다.

## RelocationRequest 계약

1. relocator는 옛 복사본이 갔을 가능성이 있는 워커를 `status.sourceCluster`와 `status.seenClusters`에 보존한다. 관리 Workload를 정리하고 옛 실행이 다시 지명되지 않도록 한 다음, 워커 조회를 시작할 수 있게 `status.phase=WaitingForStop`을 표시한다. 새 수신부는 이 상태를 지연 없이 표시한다.
2. 복구 컨트롤러는 두 목록의 합집합에 있는 워커 전체를 읽는다. JobSet은 해당 이름의 404, Workload는 옛 JobSet 소유 객체 없음, Pod는 `jobset.sigs.k8s.io/jobset-name` 라벨 결과 없음이 필요하다. 조회 타임아웃·권한 오류·불완전한 응답은 증거를 생산하지 않는다. 강제로 API 객체를 삭제하는 절차에 대한 증거로 사용하지 않는다.
3. 복구 컨트롤러가 RR `resourceVersion`으로 보호된 PATCH로 **`devoops/worker-stop-verified`** 에 아래 형태의 JSON 문자열을 기록한다. 새 RR 또는 다른 실행 세대에 재사용할 수 없다.

```json
{
  "schemaVersion": 1,
  "source": "recovery-controller-worker-api",
  "kind": "automatic",
  "requestId": "fault-1",
  "requestUid": "rr-uid",
  "jobId": "j1",
  "generation": 2,
  "toGeneration": 3,
  "namespace": "training",
  "jobset_name": "job-j1-g0002",
  "clusters": ["eks-a", "eks-b"],
  "confirmed_at": "2026-11-30T03:00:00+00:00",
  "checks": [
    {"cluster": "eks-a", "kind": "automatic", "detail": "JobSet, Workload and Pod absent"},
    {"cluster": "eks-b", "kind": "automatic", "detail": "JobSet, Workload and Pod absent"}
  ]
}
```

4. relocator는 현재 RR UID·요청 ID·옛 JobSet·옛/새 세대·현재 워커 합집합을 대조하고, 모든 워커에 검사가 하나씩 있어야 수용한다. 워커 목록이 바뀌면 새 증거를 기다린다. 종료 마감 전 `WaitingForStop`에서만 수용하고 `Held`를 이 주석으로 해제하지 않는다. 수용한 객체는 수정 없이 `status.recoveryProgress.oldRunStopEvidence`에 담고 `OLD_RUN_STOPPED`를 보고한다.
5. 복구 컨트롤러는 status 객체와 RR 주석을 대조해 펜싱 표에 `OLD_RUN_STOPPED`를 조건부 기록한 뒤 기존 `devoops/recovery-stop-recorded: "true"`로 ACK한다. relocator는 ACK 뒤 새 JobSet을 제출한다.

### HOLD-027: 마감 전에 기록됐지만 늦게 읽은 종료 결과

컨트롤러의 status 조회가 늦어져 공통 stop deadline으로 HOLD한 경우, relocator가 **마감 전에** 수용·기록한 종료 결과는 동일 요청에서 다시 확인할 수 있다. RR은 `Executing`이어야 하고, `recoveryProgress.phase=OLD_RUN_STOPPED`, 주석과 일치하는 `confirmed_at`, `stoppedAt`이 모두 기존 deadline 전에 있어야 한다. 현재 워커 합집합의 JobSet·Workload·Pod 부재를 TLS/API로 다시 확인하고 조회 전후 펜싱 권한과 Secret 버전도 같을 때만 기존 stop barrier를 기록한다. 요청 ID·세대·재시도 횟수·공통 deadline은 유지한다.

이는 늦은 최초 종료 증거를 허용하는 경로가 아니다. `Held` RR, 마감 뒤에 기록한 `stoppedAt`, 누락·불완전한 워커 응답, 남은 실행, 권한 변경은 계속 HOLD한다. 기존 VPN처럼 RR 자체가 Held인 경우의 서명된 종료 증거 요구는 그대로다.

## 활성화 및 전환

`worker_stop_input` 기본값은 비활성이다. 활성화는 execute 모드와 `relocation_status_input`을 필요로 한다. 각 워커에서 `training`의 `jobsets/get`, `workloads/list`, `pods/list`만 허용하는 자격 증명을 발급하고 토큰·CA를 컨트롤러에 파일로 마운트한다. 토큰 값은 JSON 설정에 저장하지 않는다.

```json
{
  "worker_stop_input": {
    "enabled": true,
    "workers": {
      "eks-a": {
        "server": "https://worker-api.example.invalid",
        "ca_file": "/var/run/worker-stop/eks-a/ca.crt",
        "token_file": "/var/run/worker-stop/eks-a/token"
      }
    }
  }
}
```

배포 전에 관리 클러스터 입장 정책에서 신규 어노테이션의 작성 권한을 복구 컨트롤러로 제한하고, 워커 재지명이 중단된 뒤에만 수신부가 `WaitingForStop`에 진입하는지 확인한다. 실제 대상 워커를 모두 등록한다. 기존 relocator 조회는 새 수신부와 읽기 권한을 배포하고 전체 경로를 EKS에서 확인한 뒤 제거한다.

## GPU-342 실행 중 Secret 갱신

WorkerAPI는 각 요청에서 기존 token_file과 ca_file이 속한 같은 Kubernetes Secret volume의 server·CA·token을 다시 읽는다. 정적 config.json의 server는 시작 설정 호환용이며 실행 중 접속 주소의 원본은 마운트된 server 파일이다. 현재 GitOps의 /var/run/worker-stop/eks-{a,b,c}/{server,ca.crt,token} 구조를 그대로 사용하므로 manifest 변경은 필요 없다.

Kubernetes AtomicWriter의 ..data 링크를 한 버전으로 고정해 읽는다. Secret volume 전체 마운트가 필요하며 subPath·서로 다른 디렉터리·일반 파일 복사 방식은 허용하지 않는다. 누락·형식 오류·CA 검증 실패·갱신 중인 파일은 이전 주소로 대체하지 않고 조회 실패로 처리한다. TLS를 비활성화하거나 redirect/proxy로 토큰을 전달하지 않는다.

요청 도중 및 JobSet/Workload/Pod 전체 종료 검사 사이에 자격 증명 버전이 바뀌면 그 회차 종료 증거를 폐기한다. 다음 reconcile에서 새 버전으로 전체 검사를 다시 한다. 토큰/CA/주소를 갱신하는 작업, VSO refresh, kubelet Secret volume 반영 시간은 기존 경로를 따른다. 즉시 반영을 보장하지 않는다.

새 이미지의 최초 배포는 필요하다. 배포 후 Secret 갱신에는 별도 컨트롤러 롤링이 필요 없다. config.json을 읽는 진단 명령에는 시작 때 server가 남아 있을 수 있으므로 실제 마운트 server와 구분한다. 마감·HOLD·기존 ACK·DB 권한·세대·retry_count 정책은 변경하지 않는다. 이미 Held/HOLD인 요청의 자동 해제를 추가하는 변경이 아니다. EKS 재생성 시 새 API 응답만으로 삭제된 클러스터의 EC2 실행까지 종료됐다고 확대 해석하지 않는다.
