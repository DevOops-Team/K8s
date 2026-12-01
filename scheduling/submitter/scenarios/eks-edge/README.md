# EKS 엣지 시험 시나리오

Confluence 「EKS 계획」(테스트 폴더) v7의 시나리오를 투입기 형식으로 옮긴 파일이다. 기대 결과와 판정 기준은 계획 문서에 있고, 실행 결과는 「EKS 기록」에 남긴다.

형식: `제출 시각(초), GPU 수, step 수, 방식, 실행 시간(초)` (`#` 뒤는 주석). 기준 구성은 워커 2개 × 학습 GPU 4 + 예비 1, 관리 쿼터 Heavy 6 · Light 2 · Recovery 4다.

| 파일 | 보는 것 |
| --- | --- |
| `s1.csv` | 큐 라우팅, 빈 패킹, Light 차용, 포화, 5장 거부 |
| `s2.csv` | Heavy 순서(StrictFIFO), 3장 라우팅 |
| `s3.csv` · `s3-b.csv` | 찜, 찜한 곳보다 다른 곳이 먼저 빌 때 |
| `s5.csv` | 작은 잡이 계속 올 때 큰 잡 |
| `s6.csv` | 쿼터 예약: Light 2장 잡이 3번 밀리면 뒤 대기 잡 보류 |
| `r1.csv` | 포화 중 연속 Pod 장애: 자리 지키기, 복구 몫 빌리기, 쿼터 예약 |
| `r2.csv` | 포화 중 노드 소실: 예비 먼저 |
| `r3.csv` | 학습 노드와 예비 노드가 같이 고장: 다른 클러스터로 |
| `r4.csv` | 학습 노드 2대 동시 고장: 오래 자리가 없을 때 선점 없이 기다리기 |
| `r5.csv` | 포화 중 클러스터 장애: 복구 잡 여러 개 |
| `r6.csv` | 지명받은 워커가 잡을 받지 못할 때 |

S4는 S3로 대신해 파일이 없다.

## 돌릴 때

- S1~S6은 `--speed 0.5`, R1~R6은 `--speed 1`로 돌린다. R은 흐름 F가 대기열만 채우면 되므로 정확한 간격이 필요 없다. stop_at의 끝나는 시각 배율도 같은 값으로 맞춘다.
- `r1`~`r5`는 자리 잡기 줄로 학습 8장을 채운 뒤 흐름 F(90~630초, 1~4장 15개)가 대기열을 계속 채운다. 자리 잡기 잡은 실행 시간을 길게 두고, 자리를 비워야 하는 잡(주석에 "사람이 /stop")은 계획 문서의 상태가 보이면 사람이 끊는다.
- 장애 주입은 CSV에 없다. 자리 잡기 잡이 계획한 워커에서 Running이고 쿼터를 기다리는 학습 잡이 2개 이상이면 바로 넣는다. `r6`은 제출 전에 W1 학습 ClusterQueue를 Hold로 멈춘다.
- 파일의 step 수는 100이다. EKS 백엔드 경로는 실행 시간 칸을 학습에 넘기지 않으므로, 실제로는 step을 100,000으로 크게 주고 끝나는 시각에 백엔드 `POST /api/jobs/<id>/stop`으로 끝낸다.

```bash
python submit.py scenarios/eks-edge/s6.csv --dataset smollm2-wikitext2:2 --no-kafka --no-wait --speed 0.5
python submit.py scenarios/eks-edge/r1.csv --dataset smollm2-wikitext2:2 --no-kafka --no-wait --speed 1
```
