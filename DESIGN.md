# Kafka Quest 설계

> 가상 게임 스튜디오의 온콜 데이터 엔지니어가 되어, 장애가 섞인 실시간 이벤트를 받아 내며 Kafka와 현업 스트리밍 스택을 익히는 학습 게임.
> 기준일: 2026-12. 버전과 기능 상태는 [기술 기준](#기술-기준-2026-12)에 근거와 함께 적는다.

---

## 1. 원칙

1. **책 + 현업.** 『카프카 핵심 가이드』(2판, 2021)의 장 순서를 뼈대로 쓰되, 책 이후 바뀐 것(KRaft, 새 컨슈머 그룹 프로토콜, Share Group, 레이크하우스 연동, 스키마 진화)을 각 레벨의 **🆕 2026 레이어**로 얹는다. 책과 달라진 내용은 **📕→🆕 달라진 점**으로 명시한다.
2. **채점은 장부로.** 생성기가 브로커에 확인받은 모든 레코드를 ledger에 남기고, 채점기(referee)는 학습자의 결과(토픽, DB, Iceberg 테이블)를 ledger와 대조해 유실·중복·오염을 정확히 센다. 감으로 채점하지 않는다.
3. **장애는 다이얼로.** 데이터 장애(중복, 지연 도착, 핫 키, 포이즌 필, 스키마 변경)는 생성기 다이얼이, 인프라 장애(브로커 kill, 네트워크 지연·단절)는 퀘스트 러너가 일으킨다.
4. **언어는 학습자 자유.** 생성기·채점기·퀘스트 러너는 Go로 만든 블랙박스다. 학습자 코드는 Go / Python / Java 스타터 중 골라 쓴다. Share Group처럼 Java 클라이언트만 완전한 기능은 해당 레벨에 명시한다.
5. **필요한 것만 띄운다.** Codespaces 한 대에서 모든 구성 요소를 동시에 띄우지 않는다. Act별 매니페스트 묶음으로 나눈다.

---

## 2. 전체 구조

```
 ① 원천 (loggen이 흉내 내는 게임 회사의 운영 시스템)
 ┌──────────────────────────────────────────────────────────────────────┐
 │ 게임 서버 ──────────────── 이벤트 직접 produce ─────────────┐          │
 │ (login, match, purchase)                                   │          │
 │                                                            │          │
 │ 운영 DB: PostgreSQL `studio` ── WAL ── Debezium ── CDC ────┤          │
 │ (players, items, orders + outbox)      (Act 3 학습자가 구성)│          │
 └──────────────────────────────────────────────────────────┼──────────┘
                                                            ▼
 ② 전달                         Kafka 4.x (3 brokers) + Schema Registry
                                game.events · studio.public.players · ...
                                                            │
 ③ 처리 (학습자 영역)             컨슈머 / Flink SQL / Connect Sink
                                                            │
 ④ 결과 (학습자가 만든 출력)                                   ▼
        결과 토픽 · PostgreSQL `analytics` · Iceberg (Lakekeeper + MinIO)
                                                            │
 ⑤ 채점     ledger(①이 실제로 만든 것) ──▶ referee ◀────────┘
                                             │
                                  점수 · 배지 (results/*.json)

 quest-runner: ①의 다이얼 조작, ②③의 브로커·커넥터·TaskManager kill, 네트워크 장애
```

- **원천이 둘이다.** 앱이 Kafka에 직접 쓰는 이벤트(게임 서버)와, 운영 DB의 변경을 CDC로 꺼내는 데이터(DB → Kafka). 현업 파이프라인의 입구는 대부분 이 두 가지다.
- **DB는 두 역할로 분리한다.** `studio`는 원천(운영 DB, CDC 대상), `analytics`는 학습자 결과(싱크). 같은 PostgreSQL 인스턴스의 다른 데이터베이스로 둔다.
- **ledger도 둘이다.** 이벤트는 브로커 ack 기준으로, DB 변경은 loggen이 커밋한 트랜잭션 기준으로 기록한다. referee는 둘 다 대조한다.

---

## 3. 게임 디자인

### 세계관

학습자는 가상 게임 스튜디오 "Partition Studio"의 데이터 엔지니어로 입사한다. Act가 올라갈수록 트래픽이 커지고, 장애가 거칠어지고, 맡는 범위가 넓어진다(신입 온콜 → 데이터 계약 담당 → 레이크하우스 → 실시간 대시보드 → 플랫폼 오너).

### 퀘스트 유형

| 유형 | 설명 | 예 |
|---|---|---|
| 🟢 튜토리얼 | 따라 하면 끝나는 실습 | 토픽 만들고 1,000건 읽기 |
| 🔵 미션 | 목표만 주고 방법은 학습자가 정함 | 이벤트 나이트 트래픽을 유실 0으로 적재 |
| 💀 보스전 | 진행 중에 장애가 주입되고 타이머가 돈다 | 리더 브로커가 죽는 동안 결제 이벤트 지키기 |
| 🧠 퀴즈 | 책과 문서 내용 확인 (면접형) | `acks=all`이면 유실이 없나? |
| 🗺️ 탐험 | 직접 만들지 않고 비교·조사 후 정리 | Tableflow vs Iceberg Topics vs Connect Sink |

### 점수

퀘스트마다 SLO를 정의하고 referee가 측정한다.

- **정확성**: 유실 건수, 중복 건수, 포이즌 필 오염 건수 (ledger 대조)
- **지연**: 컨슈머 랙(시간 기준), 이벤트 발생 → 결과 반영 p95
- **복구**: 장애 주입 후 SLO 회복까지 걸린 시간
- **감점**: 힌트 사용, 재시도 횟수
- **보너스**: 포스트모템 작성, 결정 기록(ADR) 작성

### 진행 상태

v1은 로컬 파일(`results/*.json`)과 CLI(`quest status`)로 관리한다. 리더보드와 공유 진행도는 Arena(4절) 단계에서 붙인다.

---

## 4. 실행 환경

### 단계 1: GitHub Codespaces (지금)

- 저장소의 `.devcontainer/`로 환경을 정의한다. Go, kubectl, docker-in-docker, k3d. AI 기능은 기본으로 끈다
- 권장 머신: **4코어 / 16GB** (`hostRequirements`). Act 3 이후 구성 요소가 많아지기 때문
- **실행 환경은 k3s 하나뿐이다.** k3d로 k3s를 띄우고 Strimzi Operator가 Kafka를 운영한다. Codespaces, GitHub Actions, Linux 로컬 모두 같은 `make up`
  - k3d는 `--network host`로 띄운다. Docker 포트 프록시는 브로커가 부팅 중일 때도 연결을 받았다가 끊는데, Kafka 클라이언트는 이를 TLS/SASL 설정 오류로 보고 재시도하지 않는다. 그래서 정답 코드도 보스전에서 유실이 났다(실측). host network에서는 쿠버네티스처럼 "연결 거부"가 되어 정상적으로 재시도된다
  - 장애 주입은 브로커 Pod 강제 삭제. Strimzi가 다시 띄운다
  - 퀘스트 실행 전 probe 토픽으로 `acks=all` 응답 속도를 확인한다. 직전 보스전에서 재시작된 브로커가 느린 팔로워로 남아 다음 퀘스트의 p99를 10초까지 올린 일이 있었다(실측)
- **Mac 로컬은 개발 전용이다.** RAM 8GB Mac의 Docker VM(2GB)으로는 Strimzi 클러스터를 못 띄운다. 로컬에서는 Go 코드와 `loggen -sink stdout`만 돌린다
- **레벨 검증은 CI가 한다.** `.github/workflows/levels.yml`이 실제 클러스터에서 레벨을 플레이한다. 시작 코드는 실패해야 하고, `solutions` 브랜치의 참고 구현은 통과해야 한다. 기대 결과는 `solutions/<level>/expect.txt`
- Act별로 추가할 구성 요소

| Act | 추가 구성 요소 |
|---|---|
| 1 | Kafka 3 nodes (Strimzi, KRaft, dual-role) |
| 2 | + Schema Registry |
| 3 | + MinIO, Lakekeeper(Iceberg REST 카탈로그), Kafka Connect(Iceberg Sink, Debezium, Strimzi `KafkaConnect`), PostgreSQL |
| 4 | + Flink (Flink Kubernetes Operator) |
| 5 | + Prometheus, Grafana, Strimzi 업그레이드·보안 실습 |

#### Codespaces 사양 검토 (2026-12 확인)

| 항목 | 값 | 설계에 주는 영향 |
|---|---|---|
| 머신 | 2 ~ 32코어. 4코어 = 16GB RAM (공식 API 문서) | 기본 4코어. 최종 레이드만 8코어 권장 |
| 디스크 | 4코어 기준 32GB 또는 64GB (문서와 사용자 보고가 다름) | 첫 Codespace에서 `df -h`로 확인. 이미지 합계를 15GB 이하로 관리 |
| 무료 사용량 (개인) | Free: 월 120 코어시간 + 15GB-월 스토리지 / Pro: 180 + 20GB-월 | 4코어면 월 30시간. **읽기는 Codespace 밖에서** 하도록 가이드를 GitHub Pages로 분리 |
| 수명 | 유휴 30분(5분~4시간 조정) 후 정지, 최대 12시간, 정지 후 기본 30일 보존 | 장시간 실험은 시간 압축(짧은 `retention.ms`, `segment.ms`). 데이터는 볼륨에 두어 재시작 후에도 유지 |
| Docker | docker-in-docker devcontainer feature 사용 가능 | k3d로 k3s 실행 (GitHub Actions에서 검증 완료) |
| Kubernetes | k3d / kind를 docker-in-docker 위에서 띄운 사례 다수 (kind는 IPv6 네트워크 이슈 보고) | Strimzi 퀘스트는 선택, 8코어 + k3d |
| 외부 서비스 | Tableflow, MSK 등은 별도 계정 필요 | 🗺️ 탐험 퀘스트로만 |

#### Act별 예상 메모리 (추정, 실측 후 갱신)

JVM 힙을 제한한 값 기준. VS Code 서버와 학습자 코드 약 1~2GB 별도.

| 구성 | 누적 예상 | 4코어/16GB |
|---|---|---|
| `core` (브로커 3대 각 약 1GB, Kafka UI, Toxiproxy) | 약 4GB | 여유 |
| + `contract` (Schema Registry) | 약 4.5GB | 여유 |
| + `lake`, `cdc` (Connect 약 1.5GB, MinIO, Lakekeeper, PostgreSQL) | 약 7GB | 가능 |
| + `stream` (Flink JM 1GB + TM 2GB) | 약 10GB | 빠듯함, 안 쓰는 구성 요소는 내린다 |
| 전부 + `ops` | 약 11~12GB | 최종 레이드는 8코어/32GB 권장 |

**주의**: L17 "디스크가 모자라" 보스전은 Codespace 디스크 자체를 채우면 환경이 망가진다. 브로커 데이터 디렉터리에 크기가 제한된 볼륨(tmpfs 등)을 따로 붙여서 진행한다.

### 단계 2: Arena (나중)

- K8s(Strimzi) 위에서 학습자별 namespace를 TTL과 함께 생성
- 리더보드, 공유 진행도, 웹 UI
- 단계 1의 loggen / referee / quest-runner를 그대로 컨테이너로 재사용 (그래서 지금부터 환경에 묶이지 않게 만든다)

---

## 5. 로그 생성기 (loggen)

### 현재 (v0, 완료)

- 플레이어 상태 머신 시뮬레이션: 접속 → 로비 → 매치 시작/종료, 구매 → 로그아웃
- seed 기반 결정적 생성 (같은 seed + 같은 다이얼 변경 순서 → 같은 이벤트 순서)
- 다이얼: `rate`, `duplicate_ratio`, `late_ratio` / `late_max_delay_ms`, `hot_key_ratio`, `poison_ratio`, `schema_version`, `paused`
- HTTP 제어 API: `GET/PATCH /dials`, `GET /stats`
- ledger: ack된 레코드마다 `event_id, key, event_type, event_time, kind, partition, offset, value_hash`
- 싱크: Kafka(franz-go, idempotent + acks=all), stdout, null
- 직렬화: JSON만

### 로드맵

| 버전 | 추가 기능 | 여는 레벨 |
|---|---|---|
| v1 | Avro / Protobuf + Schema Registry (Confluent wire format), 스키마 v1 → v2(호환) → v3(비호환) 전환 다이얼, 이벤트 타입별 토픽 분리 옵션 | Act 2 |
| v2 | 마스터 데이터(플레이어 등급, 아이템 가격)를 PostgreSQL에 쓰고 갱신·삭제 → CDC 원천 | Act 3 |
| v3 | 시간대 트래픽 곡선, 이벤트 나이트 버스트 시나리오, 다중 인스턴스 실행(처리량 확장) | Act 4 ~ 5 |
| v4 | 이상 행동 플레이어(봇, 결제 어뷰징) 주입 → 탐지 퀘스트용 | Act 4 |

### 스키마 진화 시나리오 (v1에서 구현)

| 버전 | 변경 | 호환성 | 퀘스트에서의 역할 |
|---|---|---|---|
| v1 | 기본 이벤트 | — | 시작 |
| v2 | `platform` 필드 추가 (기본값 있음) | BACKWARD 호환 | 컨슈머가 중단 없이 받아야 함, Iceberg에 새 컬럼으로 반영 |
| v3 | `amount`(정수 원화) → `price { amount_micros, currency }` | 비호환 | Registry가 등록을 거부하는지, 학습자가 새 토픽 + 이중 쓰기 또는 변환 계층으로 이전하는지 |

---

## 6. 채점기 (referee)

- 입력: ledger + 퀘스트 정의(무엇을 어디서 확인할지)
- 확인 대상별 어댑터
  - Kafka 토픽: 결과 토픽을 처음부터 읽어 `event_id`별 횟수 집계, 컨슈머 그룹 커밋 오프셋과 랙
  - PostgreSQL: 쿼리 결과
  - Iceberg: DuckDB로 Lakekeeper 카탈로그에 붙어 조회
- 출력: `results/<quest>.json` (점수, 유실·중복 목록 샘플, 측정 지연)
- 속도보다 정확성이 우선이다. 다만 수백만 건 ledger를 몇 초 안에 대조해야 하므로 Go로 만든다

---

## 7. 학습 경험: AI 없이 직접 짜면서 이해하기

### 목표

학습자가 핵심 아이디어를 **자기 말로 설명**하고, 실습 코드를 **AI 없이 직접** 작성한다. 근거는 학습 과학의 생성 효과(직접 만들어 낸 답이 더 오래 남는다)와 인출 연습(떠올리는 과정이 학습이다)이다. 코드를 받아 붙여 넣으면 퀘스트는 깨도 리밸런스가 왜 일어나는지는 남지 않는다.

### 세 가지 화면

| 화면 | 역할 | 형태 |
|---|---|---|
| **가이드** | 개념, 그림, 왜 이렇게 / 다른 선택지, 힌트 | 저장소 `docs/`의 Markdown → GitHub Pages 문서 사이트. Codespace 안에서는 Markdown 미리보기로도 같은 내용 |
| **코드** | 학습자가 직접 채우는 스캐폴드 | `levels/LNN-*/` 아래 언어별 스타터 |
| **`quest` CLI** | 지금 할 일, 검사, 힌트, 진행도 | 터미널. `quest status`, `quest check`, `quest hint`, `quest start <boss>` |

가이드를 Codespace 밖(GitHub Pages)에 두는 이유: 책과 가이드를 읽는 시간에는 무료 코어시간을 쓰지 않게 하려고.

### 레벨 하나의 흐름

1. **읽기**: 📖 책의 해당 장 + 가이드의 핵심 개념 (1~2쪽, 그림 위주)
2. **예측**: 실험 전에 결과를 `notes/LNN.md`에 먼저 적는다. 예: "`acks=1`에서 리더를 죽이면 몇 건이 사라질까?" `quest check`는 예측이 비어 있으면 실험을 시작하지 않는다
3. **관찰**: 🟢 튜토리얼 실험을 돌리고 예측과 비교
4. **구현**: 🔵 미션 스캐폴드의 `TODO`를 채운다
5. **검증**: `quest check`가 단위 테스트 + referee로 채점
6. **보스전**: 💀 장애가 주입되는 동안 지킨다
7. **회고**: 🧠 퀴즈에 자기 말로 답하고, 보스전이면 ADR이나 포스트모템을 쓴다

### 스캐폴드를 점점 걷어 낸다

| 단계 | 주는 것 | 학습자가 쓰는 것 |
|---|---|---|
| Act 1 | 동작하는 뼈대, 함수 시그니처, 테스트. 핵심 함수 본문만 `TODO` | 함수 본문 |
| Act 2 ~ 3 | 인터페이스와 수용 테스트 | 구조와 구현 |
| Act 4 ~ 5 | 요구 사항과 SLO만 | 전부 |

`TODO`에는 답 대신 개념 질문을 단다.

```go
// L3-1 at-least-once 컨슈머
// 개념: 오프셋 커밋은 "여기까지 처리했다"는 약속이다.
// 질문: 처리하기 전에 커밋하면 어떤 장애에서 무엇을 잃는가?
func (c *Consumer) apply(ctx context.Context, ev Event) error {
	// TODO(L3-1): 같은 이벤트가 두 번 와도 결과가 한 번만 반영되게 저장하라.
	return ErrNotImplemented
}
```

### 힌트 사다리

막히면 `quest hint`로 한 단계씩 연다. 단계가 올라갈수록 점수가 깎인다.

1. **개념 힌트**: 무엇을 생각해야 하는지 ("커밋 시점과 처리 시점의 순서를 그려 보자")
2. **문서 힌트**: 공식 문서, KIP, 클라이언트 API 문서의 해당 위치 링크. AI 대신 원문을 읽는 연습
3. **의사코드 힌트**: 구조만 보여 주고 코드는 주지 않는다

정답 코드는 `main` 브랜치에 두지 않는다. 퀘스트를 통과하면 `solutions` 브랜치의 참고 구현과 비교하는 회고 단계가 열린다.

### AI 끄기

- devcontainer의 VS Code 설정에 `"chat.disableAIFeatures": true`를 넣고 Copilot 확장은 설치하지 않는다
- 학습자가 다시 켤 수 있으므로 강제가 아니라 **선언**이다. `quest`가 시작할 때 "이번 회차는 AI 없이"를 선택하게 하고 결과에 배지로 남긴다
- 설정 이름과 동작은 VS Code 버전에 따라 바뀔 수 있어 devcontainer 버전을 고정하고 확인한다

### "왜 이렇게? / 다른 선택지"

모든 레벨 가이드에 이 상자를 둔다. 정답 하나를 외우는 대신 트레이드오프를 비교하게 한다.

> **예: L3 "처리 후 수동 커밋"**
> - **왜**: 장애가 나도 유실 없이 다시 처리할 수 있다 (대신 중복이 생기므로 멱등 저장이 필요하다)
> - **다른 선택지**: 자동 커밋(간단하지만 유실 가능) / 트랜잭션(Kafka → Kafka만 정확히 한 번) / 외부 저장소에 오프셋을 결과와 함께 저장(DB → 원자적, 대신 직접 관리)
> - **현업에서는**: 대부분 at-least-once + 멱등 싱크

프로젝트 자체의 결정도 같은 형식으로 `docs/decisions/`에 남겨 학습자가 읽을 수 있게 한다 (8절).

---

## 8. 결정 기록

| 결정 | 선택 | 다른 선택지와 버린 이유 |
|---|---|---|
| 실행 환경 | GitHub Codespaces | 로컬 Docker(설치·OS 차이로 첫 실습 전에 이탈) / Gitpod·Coder 등 CDE(GitHub 저장소와의 연결이 Codespaces가 가장 짧음) / Killercoda·iximiuz Labs·Instruqt 같은 인터랙티브 랩 플랫폼(가이드와 환경이 붙어 있어 좋지만 플랫폼 종속, 장시간·다중 컨테이너 실습에 제약) / 관리형 Kafka(브로커를 죽여 볼 수 없음) |
| 가이드 | `docs/` Markdown → GitHub Pages + `quest` CLI | 저장소 Markdown만(진행도·검사 없음) / VS Code 확장·CodeTour(만드는 비용 큼, 웹에서 못 읽음) / 노트북(Kafka 장기 실행 프로세스와 안 맞음) |
| 도구 언어 | Go | Python(학습자가 읽기 쉽지만 처리량 퀘스트에서 생성기가 병목이 될 수 있음) / Java(Kafka 생태계 표준이지만 단일 바이너리 배포가 번거로움) |
| 실습 방식 | 스캐폴드 점진 제거 + 힌트 사다리, AI 끄기 | 빈 저장소에서 시작(초반 이탈) / 완성 코드 읽기 위주(이해한 착각) / AI 허용(퀘스트는 깨도 개념이 남지 않음) |

---

## 기술 기준 (2026-12)

| 영역 | 선택 | 근거 / 메모 |
|---|---|---|
| Kafka | Apache Kafka 4.3.2 on Strimzi 1.3.1 (KRaft 전용) | 최신은 4.4.0(2026-10-22)이지만 Strimzi 안정판은 4.3.2까지 지원. 4.4.0은 Strimzi 1.4.0(현재 RC)부터. 정식 출시 후 올리고, 그 업그레이드를 Act 5 퀘스트로 쓴다 |
| 컨슈머 그룹 | 새 프로토콜(KIP-848, `group.protocol=consumer`)이 기본 학습 대상, 책의 classic 프로토콜은 비교용 | 4.0 GA |
| 큐 방식 소비 | Share Group (KIP-932) | 4.2에서 production-ready, 4.4에서 Share Group DLQ(KIP-1191). 완전한 지원은 Java 클라이언트, Python은 preview, 트랜잭션 연동은 미지원 |
| 오브젝트 스토리지 | Tiered Storage(KIP-405)는 실습, Diskless(KIP-1150)는 탐험 퀘스트 | KIP-1150은 2026-03 채택, 구현 KIP(1163/1164)는 논의 중이라 정식 Kafka에는 없음 |
| 스키마 | Confluent Schema Registry, Avro 우선 + Protobuf | Avro가 Iceberg 매핑이 가장 깔끔. Protobuf는 unsigned 정수, 기본값 처리에 주의 |
| 레이크하우스 | Apache Iceberg (v2 테이블 기본, v3 `variant`는 심화) + Lakekeeper(REST 카탈로그) + MinIO | Lakekeeper는 가볍고 DuckDB 연결 문서가 있음. 대안: Apache Polaris |
| Kafka → Iceberg | Kafka Connect Iceberg Sink (Apache Iceberg 프로젝트) | 오픈소스, 스키마 진화 지원. 컴팩션과 스냅샷 만료는 직접 운영 |
| 비교 대상 | Confluent Tableflow, Redpanda Iceberg Topics, Flink | 탐험 퀘스트에서 비교 |
| 스트림 처리 | Apache Flink 2.3 (Flink SQL 위주) | Iceberg 1.12가 Flink 2.2/2.3 지원 |
| CDC | Debezium (PostgreSQL) | |
| 조회 | DuckDB (Iceberg REST 카탈로그 attach) | 확장 기능이 experimental이라 버전 고정 |
| 생성기·채점기 클라이언트 | franz-go | 순수 Go, idempotent producer 기본, 트랜잭션·Schema Registry(`pkg/sr`) 지원 |

### 출처

- Kafka 4.4.0: https://kafka.apache.org/blog/2026/10/22/apache-kafka-4.4.0-release-announcement/
- Kafka 4.2 / Share Group: https://kafka.apache.org/42/getting-started/upgrade/ , https://www.confluent.io/blog/apache-kafka-4-2-release/
- KIP-1150: https://aiven.io/blog/kip-1150-accepted-and-the-road-ahead
- Kafka → Iceberg 경로 비교: https://rmoff.net/2025/08/18/kafka-to-iceberg-exploring-the-options/ , https://amdatalakehouse.substack.com/p/the-state-of-streaming-to-apache
- 스키마와 레이크하우스: https://datalakehousehub.com/blog/schema-registries-and-event-schemas/ , https://iceberg.apache.org/spec/
- Flink / Iceberg: https://iceberg.apache.org/releases/
- DuckDB Iceberg 카탈로그: https://duckdb.org/docs/current/core_extensions/iceberg/iceberg_rest_catalogs
- Codespaces 머신과 과금: https://docs.github.com/en/rest/codespaces/machines , https://docs.github.com/billing/managing-billing-for-github-codespaces/about-billing-for-github-codespaces
- Codespaces 수명: https://docs.github.com/codespaces/about-codespaces/understanding-the-codespace-lifecycle
- Codespaces 최소 사양: https://docs.github.com/en/codespaces/setting-up-your-project-for-codespaces/configuring-dev-containers/setting-a-minimum-specification-for-codespace-machines
- VS Code AI 설정: https://code.visualstudio.com/docs/agents/reference/ai-settings
