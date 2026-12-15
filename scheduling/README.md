# 스케줄링

관리 클러스터에서 도는 컨트롤러 2개와 운영·시험 도구다. 규칙과 이유는 Confluence
[스케줄링 정책](https://devoops-team.atlassian.net/wiki/spaces/GPUF/pages/22282258),
값·순서는 [스케줄링 구현 정본](https://devoops-team.atlassian.net/wiki/spaces/GPUF/pages/22478869)을 본다.

| 폴더 | 하는 일 |
|---|---|
| [dispatcher/](dispatcher/README.md) | 쿼터를 받은 잡을 넣을 워커 EKS를 고른다. 찜, 자리 지키기, 쿼터 예약, 펜싱 자동 해제도 맡는다 |
| [relocator/](relocator/README.md) | 복구 컨트롤러가 만든 RelocationRequest대로 격리하고, 옛 잡을 내리고, 다시 제출한다 |
| [common/](common/) | 공통 모듈: [keys.py](common/keys.py)(다른 파트와 맞물리는 이름은 여기만), [kube.py](common/kube.py), [leader.py](common/leader.py), [recovery_render.py](common/recovery_render.py), [fence.py](common/fence.py), [submission_ack.py](common/submission_ack.py), [otlp.py](common/otlp.py) |
| [ops/](ops/README.md) | EKS OFF/ON 때 쓰는 펜싱·확인 도구 |
| [submitter/](submitter/README.md) | 시험 부하용 잡 투입기 |
| [e2e/](e2e/README.md) | kind/KWOK e2e |

## 공통 동작

- 두 컨트롤러 모두 폴링 루프다. N초마다 전체를 다시 읽고, 상태는 쿠버네티스 객체에만 둔다. 재시작해도 이어서 동작한다.
- HA: 레플리카 3개를 `platform-worker=true` 노드에 하나씩 둔다. Lease `platform/scheduling-<이름>`으로 리더 하나만 일한다.

## 빌드·테스트

저장소 루트에서 실행한다. 빌드 컨텍스트는 `scheduling/`이다.

```bash
docker build -f scheduling/dispatcher/Dockerfile -t scheduling-dispatcher:dev scheduling
docker build -f scheduling/relocator/Dockerfile -t scheduling-relocator:dev scheduling

python -m pip install -r scheduling/common/requirements.txt
export PYTHONPATH="$PWD/scheduling/common:$PWD/scheduling/dispatcher:$PWD/scheduling/relocator"
python -m unittest discover -s scheduling/common -p 'test_*.py'
python -m unittest discover -s scheduling/dispatcher -p 'test_*.py'
python -m unittest discover -s scheduling/relocator -p 'test_*.py'
```

## CI·배포

- [ci.yml](../.github/workflows/ci.yml): PR에서는 `scheduling/common/`이나 자기 폴더가 바뀐 이미지만 테스트하고 빌드한다. 이미지는 push하지 않는다.
- 버전은 develop → main PR의 `## 릴리스 노트`로 정한다(ADR-40). 머지되면 `X.Y.Z`·`X.Y`·`main`·`sha-<7자리>` 태그로
  `ghcr.io/devoops-team/{dispatcher,relocator}`에 push한다. 배포 봇이 Gitops overlay에 `X.Y.Z@digest`를 반영한다.
- 운영 매니페스트(Deployment·RBAC·CRD·ValidatingAdmissionPolicy)는 Gitops `onprem/controllers/{dispatcher,relocator,scheduling-common}`에 있다.

## 공통 환경 변수

| 변수 | 기본 | 뜻 |
|---|---|---|
| `INTERVAL_SECONDS` | 5 | 루프 주기 |
| `LEASE_SECONDS` / `RENEW_SECONDS` | 15 / 5 | 리더가 이 시간 동안 갱신하지 않으면 다른 레플리카가 가져간다 / 갱신 주기 |
| `LEADER_ELECTION` | 1 | 0이면 리더 선출을 끈다 |
| `CONTROLLER_NAMESPACE` | platform | Lease 네임스페이스 |
| `TRACING_ENABLED` / `TRACING_ENDPOINT` | on / `http://172.30.0.35:4318/v1/traces` | `devoops/traceparent`가 있는 RR·재제출 JobSet만 span을 보낸다. 값이 틀리면 추적만 끄고 시작한다 |
| `TRACING_TIMEOUT_SECONDS` / `TRACING_QUEUE_SIZE` | 2 / 128 | span 전송 시간 제한 / 큐 크기 |
| `JOB_NAMESPACE` / `RECOVERY_QUEUE` | training / queue-recovery | 학습 잡 네임스페이스 / 복구 잡 LocalQueue |
| `KUEUE_NAMESPACE` | kueue-system | MultiKueue Secret·relocator kubeconfig가 있는 곳 |
| `GPU_NODE_SELECTOR` | `devoops/gpu=true` | GPU 노드 라벨 |
| `KUBE_CONTEXT` / `WORKER_CONTEXTS` | (없음) | 클러스터 밖에서 실행할 때 관리 context / `이름=context,...` 형식의 워커 context |
| `LOG_LEVEL` | INFO | |

## 아직 없는 것

- 노드 하나에 GPU가 여러 장일 때의 배치. 지금은 노드당 GPU 1장이라 남은 GPU 수만 센다.
- 재배치가 실패했을 때 되돌리기.
