# 설계

> 가상 게임 스튜디오의 온콜 데이터 엔지니어가 되어, 장애가 주입되는 동안 실시간 이벤트를 정확하게 지키며 Kafka와 현업 스트리밍 스택을 익히는 학습 게임.
> 기준일 2026-12. 버전과 기능 상태는 [기술 기준](#2026-12)에 근거와 함께 적는다.
> English: [Design](../design.md)

## 1. 원칙

1. **책 + 현업.** 『카프카 핵심 가이드』(2판, 2021)의 장 순서를 뼈대로 쓰고, 책 이후 바뀐 것(KRaft, 새 컨슈머 그룹 프로토콜, Share Group, 레이크하우스 연동, 스키마 진화)을 레벨마다 **"What changed since the book"** 절로 얹는다.
2. **채점은 장부로.** 데이터를 만드는 쪽이 만든 것을 정확히 기록하고(ledger), 채점기(referee)가 학습자의 결과(토픽, DB, 이후 Iceberg 테이블)와 대조해 유실·중복·오염을 정확히 센다. 학습자 프로그램의 로그를 포함해 누구도 감으로 채점하지 않는다.
3. **장애는 설명하지 않고 주입한다.** 데이터 장애(중복, 지연 도착, 핫 키, 포이즌 메시지, 스키마 변경)는 생성기 다이얼이, 인프라 장애(브로커 크래시·정지, 컨슈머 인스턴스 크래시·정지)는 `quest`가 일으킨다.
4. **코드는 학습자가 AI 없이 쓴다.** 답 대신 질문을 단 `TODO`가 있는 시작 코드, 개념과 공식 문서를 가리키는 힌트, 별도 브랜치에 둔 참고 구현.
5. **실행 환경은 하나.** 모든 퀘스트는 같은 쿠버네티스 실습 환경(k3s + Strimzi)에서 돈다. Codespaces, CI, Linux 머신 모두 동일하다.

## 2. 전체 구조

```
 ① 원천 (loggen과 quest의 게임 서버가 흉내 내는 것)
    게임 서버 ────────────────── 이벤트 produce ──────────────┐
    운영 DB (PostgreSQL) ── CDC (Debezium, Act 3) ─────────────┤
                                                              ▼
 ② 전달               k3s 위의 Kafka 4.x (Strimzi, KRaft 노드 3대)
                                                              │
 ③ 처리               학습자의 프로듀서 / 컨슈머 / 프로세서,
                      커넥터 설정(Act 3), Flink SQL(Act 4),
                      클러스터 리소스: 규칙, 사용자, 재분배(Act 5)
                                                              │
 ④ 결과               토픽 · PostgreSQL · Iceberg 테이블 · 알림
                                                              │
 ⑤ 채점     ledger(①이 실제로 만든 것) ─▶ referee ◀───────────┘
                                             │
                          SLI vs SLO → 점수 (record/)

 quest: 학습자 프로그램을 실행(하나 또는 여러 인스턴스)하고, 장애를 주입하고,
        복구를 기다린 뒤 referee로 채점하고, 진행도를 저장한다.
```

- **원천은 두 종류다.** 앱이 Kafka에 직접 쓰는 이벤트(게임 서버)와, 운영 DB의 변경을 꺼내는 CDC(DB → Kafka). 현업 파이프라인의 입구는 대부분 이 둘 중 하나다.
- **DB는 두 역할을 한다.** CDC의 원천(Act 3)과, 컨슈머 퀘스트가 결과를 쓰는 싱크.

## 3. 게임 디자인

### 세계관

학습자는 **Partition Studio**에 데이터 엔지니어로 입사한다. Act가 올라갈수록 트래픽이 커지고, 장애가 거칠어지고, 맡는 범위가 넓어진다. 신입 온콜 → 데이터 계약 담당 → 레이크하우스 → 실시간 대시보드 → 플랫폼 오너.

### 퀘스트 유형

| 유형 | 설명 | 예 |
|---|---|---|
| 🟢 튜토리얼 | 도구로 직접 살펴보기. 노트로 채점 | 컨슈머가 늘 때 파티션 할당 관찰 |
| 🔵 미션 | 목표와 SLO만 주고 방법은 학습자가 정함 | 대시보드가 모든 구매를 한 번씩만 세게 하기 |
| 💀 보스전 | 장애가 주입되는 미션 | 컨슈머 Pod이 죽는 동안 SLA 지키기 |
| 🧠 퀴즈 | 면접형 질문에 자기 말로 답하기 | `acks=all`이면 절대 유실이 없나? |
| 🗺️ 탐험 | 직접 만들지 않고 비교·조사 (이후 Act) | Tableflow vs Iceberg Topics vs Connect Sink |

### 채점 방식

레벨마다 **SLA**(세계관 속 다른 팀과의 약속)가 있고, 퀘스트마다 referee가 재는 SLI에 대한 **SLO**가 있다. [SLA, SLO, SLI](../slo.md) 참고.

| 퀘스트 종류 | 학습자가 내는 것 | quest가 하는 일 | referee가 재는 것 |
|---|---|---|---|
| producer | 이벤트를 보내는 프로그램 | 한 번 실행, 브로커 크래시 주입 | 유실, 중복, 지연 (ledger vs 토픽) |
| consumer | 그룹으로 N개 실행되는 프로그램 | 트래픽 생성, 인스턴스 크래시·재시작·정지 | PostgreSQL의 빠진 반영·중복 반영, 랙, 따라잡는 시간 |
| processor | 한 토픽을 읽어 다른 토픽에 쓰는 프로그램 | consumer와 같음 | 출력 토픽의 유실·중복 (`read_committed`로 읽음) |
| traffic | 학습자가 설정한 토픽 | 브로커를 정지시키며 `acks=all`로 생산 | 확인받은 레코드 중 사라진 것 |
| inspection | 만들거나 고친 토픽, 또는 찾아낸 답 | 데이터를 준비하고 검사 | 토픽 구성과 설정, 데이터 보존, 답의 정확성 |

점수: 만점과 하한(점수의 4분의 1) 사이의 점수를 힌트들이 나눠 깎는다. 가중치는 0.7에서 1.3까지 늘어나서(뒤 힌트일수록 많이 알려 준다) 힌트를 다 열면 하한이 남는다. 최고 점수 유지.

## 4. 실행 환경

### 단계 1: GitHub Codespaces (지금)

- `.devcontainer/`: Go, kubectl, docker-in-docker, k3d. VS Code의 AI 기능은 기본으로 끈다.
- 머신: **4코어 / 16GB** (`hostRequirements`).
- **실행 환경은 k3s 하나.** k3d가 k3s를 띄우고, Strimzi Operator가 Kafka를 운영하고, PostgreSQL이 함께 돈다. Codespaces, GitHub Actions, Linux에서 모두 같은 `make up`.
- **Mac 로컬은 개발 전용.** RAM 8GB Mac의 Docker VM으로는 클러스터를 못 띄운다. 로컬에서는 Go 코드와 `loggen -sink stdout`만 돌리고, 플레이는 Codespaces에서 한다.
- **기록은 학습자의 것.** `quest check`는 로컬에서 채점하고, 결과는 `record/`에 남는다(퀘스트별 최고 결과 + check·힌트·서약을 모두 쌓는 history). git에서 제외되어 원본 저장소에는 절대 섞이지 않고, `quest save`로 일부러 커밋해 학습자가 자기 fork에 push한다. 캐시(빌드, 실행 로그, 백업)는 `.quest/`에 남는다.
- **레벨 검증은 CI가 한다.** `.github/workflows/levels.yml`이 실제 클러스터에서 레벨을 플레이한다. 시작 코드는 실패해야 하고, `solutions` 브랜치의 참고 구현은 통과해야 한다(`solutions/<level>/expect.txt`). 변경이 영향을 줄 수 있는 레벨만 플레이한다. `levels/<L>/`이 바뀌면 레벨 L을 플레이하고, 문서(레벨 가이드 포함)나 단위 테스트만 바뀌면 플레이하지 않는다. 한 Act만 쓰는 코드(`actN/` 디렉터리나 `actN_*` 파일)가 바뀌면 그 Act의 레벨만, 그 밖의 공유되는 것(Go 코드, 클러스터, 스크립트)이 바뀌면 모든 레벨을 플레이한다. PR에 다시 push하면 직전 push의 실행이 통과한 경우 그 뒤에 바뀐 것만 플레이하고, PR에서 이미 통과한 트리 그대로인 squash 머지는 다시 플레이하지 않는다(`scripts/ci-plan.sh`). 한 잡에서 25분 넘게 걸리는 레벨은 퀘스트별로 나누고(`scripts/ci-shards.txt`), 이미지와 아티팩트는 우리와 무관하게 바뀌므로 매주 한 번 전부 플레이한다. `solutions`는 항상 `main`과 맞는다. 레벨과 참고 구현을 함께 바꾸는 PR은 참고 구현을 `solutions-pr/<브랜치>`에 push하고, CI는 그 PR에서만 이를 쓴다. PR이 머지되면 `solutions`로 합쳐진다.

| Act | 추가 구성 요소 |
|---|---|
| 1 | Kafka (브로커 3대, 전용 KRaft 컨트롤러 1대), PostgreSQL |
| 2 | Confluent Schema Registry |
| 3 | RustFS, Lakekeeper (Iceberg REST 카탈로그), Kafka Connect (Iceberg Sink, Debezium), 퀘스트 하나에만 쓰는 Spark |
| 4 | Flink 2.3 세션 클러스터와 SQL Gateway (일반 Deployment. Kubernetes operator는 Helm과 cert-manager가 필요한데 Codespace에 없다) |
| 5 | Prometheus, Grafana, Strimzi 업그레이드와 보안 |

Kafka와 PostgreSQL은 항상 돈다. Act 1 이후에 추가되는 것은 필요한 레벨에서만 띄운다. 레벨이 `level.yaml`에 적어 두면(`needs: [schema-registry]`) `quest`가 실행 전에 `scripts/cluster.sh start <구성 요소>`로 띄운다(직접 띄우려면 `make schema-registry`). 레벨에 필요 없는데 떠 있는 구성 요소는 `quest`가 알려 주고, `make stop c=<구성 요소>`로 내린다. Act 1은 16 GB Codespace 중 약 7 GiB를 쓴다(추정: Kafka 약 3.8 GiB, Strimzi, PostgreSQL, k3s, VS Code). Schema Registry는 약 0.5 GiB를 더한다. Act 3에서 Connect, RustFS, Lakekeeper가 붙기 전에 실제 Codespace에서 `kubectl top`으로 잰다(10절).

### 장애를 공정하게 만들기

모두 CI가 정답 코드와 틀린 코드로 레벨을 플레이하다 찾아낸 문제다. 하나라도 놓쳤다면 정답이 떨어지거나 오답이 통과했다.

| 문제 | 일어난 일 | 해결 |
|---|---|---|
| Docker 포트 프록시 | 부팅 중인 브로커로 가는 연결을 받았다가 끊어, 클라이언트가 TLS/SASL 설정 오류로 보고 재시도를 멈춤. 정답 프로듀서가 유실 | k3d `--network host`: 죽은 브로커는 실제 클러스터처럼 연결을 거부 |
| Pod 삭제는 크래시가 아님 | SIGTERM 덕분에 Kafka가 0.5초 만에 리더십을 넘겨, 틀린 프로듀서 설정이 운 좋게 통과 | 크래시 = 브로커 JVM을 SIGKILL하고 죽은 것을 확인한 뒤 Pod 교체 (반복 크래시의 CrashLoopBackOff 회피) |
| 재시작한 브로커는 처음에 느림 | 메타데이터를 따라잡는 중인 브로커가 새 토픽의 리더가 되어 다음 퀘스트 p99가 6~10초 | 매 퀘스트 전에 probe 토픽을 새로 만들어(모든 브로커가 리더를 맡게) `acks=all`이 빨라질 때까지 대기. 토픽 생성 후 모든 복제본이 디스크에 생길 때까지 대기 |
| 동시 스키마 생성 | 여러 인스턴스가 동시에 `CREATE TABLE IF NOT EXISTS`를 하면 PostgreSQL이 실패 | `studio.EnsureSchema`가 advisory lock으로 직렬화 |
| 트랜잭션 마커 | 트랜잭션 토픽의 마지막 오프셋은 마커라서, 그것을 기다리는 리더가 영원히 대기 | 끝 오프셋에 닿거나 몇 초간 새 레코드가 없으면 멈춤 |
| dual-role 노드 | 브로커 3대 중 2대를 얼리면 KRaft 컨트롤러 3대 중 2대도 얼어 메타데이터 쿼럼이 멈춤. ISR 변경도 리더 선출도 없으니 약한 복제 설정도 유실이 나지 않음 | 보스전이 건드리지 않는 전용 컨트롤러 1대 + 브로커 전용 노드 3대 |

### Codespaces 제약 (2026-12 확인)

| 항목 | 값 | 설계에 주는 영향 |
|---|---|---|
| 머신 | 2~32코어. 4코어 = 16GB RAM | 기본 4코어 |
| 무료 사용량 (개인) | Free: 월 120 코어시간 + 15GB-월 스토리지 / Pro: 180 + 20 | 4코어면 월 약 30시간. 그래서 가이드는 Codespace 밖에 공개 |
| 수명 | 유휴 30분(5분~4시간)이면 정지, 최대 12시간, 정지 후 30일 보존 | `make up`이 기존 클러스터를 다시 시작 |
| 외부 서비스 | Tableflow, MSK 등은 별도 계정 필요 | 탐험 퀘스트로만 |

### 단계 2: Arena (나중)

공용 쿠버네티스에 학습자별 namespace를 TTL과 함께 만들고, 리더보드와 웹 UI를 붙인다. `quest`, `loggen`, referee는 그대로 재사용한다.

## 5. 이벤트 원천

- **`java/studio`**: 학습자 프로그램이 import하는 라이브러리(Java, 9절). `GameServer.events()`는 quest의 게임 서버가 프로듀서의 stdin으로 넘기는 이벤트를 읽는다(ledger는 quest가 남긴다). `GameEvent`, `Database`(`open`, `ensureSchema`), `Schemas`, `Fraud`(이벤트마다 약 1ms 비용인 `fraudCheck`, 일부 이벤트에서 일시적으로 실패하는 `checkFraud`)는 컨슈머 퀘스트용.
- **`loggen`**: 튜토리얼과 이후 Act용 독립 생성기. seed 기반 플레이어 상태 머신(접속 → 로비 → 매치 → 구매 → 로그아웃), HTTP로 바꾸는 다이얼(`rate`, `duplicate_ratio`, `late_ratio`, `hot_key_ratio`, `poison_ratio`, `schema_version`, `paused`), 확인받은 레코드의 ledger. `-format avro`는 Confluent wire format으로 쓰고, 스키마 버전마다 처음 쓸 때 `<토픽>-value`에 등록한다(`internal/act2/schema`, 스키마는 `internal/act2/schema/avsc/`).

| 버전 | 추가 | 대상 |
|---|---|---|
| v1 | Avro + Schema Registry. 스키마 v1 → v2(호환) → v3(비호환). 포이즌 레코드(깨진 magic byte, 없는 schema ID, 불가능한 값) | Act 2 |
| v2 | 플레이어·아이템 마스터 데이터를 PostgreSQL에 쓰고 갱신·삭제 (CDC 원천) | Act 3 |
| v3 | 시간대 트래픽 곡선, 버스트, 생성기 다중 실행 | Act 4~5 |
| v4 | 탐지할 봇과 결제 어뷰징 | Act 4 |

## 6. 채점기 (referee)

- **토픽 검사:** 토픽을 처음부터(`read_committed`) 읽어 ledger와 대조. 유실, 중복, 파싱 불가, 지연 백분위. 지연 SLO가 실패하면 파티션·리더별 지연도 보여 준다.
- **반영 검사:** 토픽의 이벤트(각 `event_id`는 한 번)로 플레이어별 기대값을 계산해 PostgreSQL과 대조.
- **검사형:** 토픽 구성, 설정, under-replicated 파티션, 노트에 쓴 답.
- **랙:** 커밋 오프셋과 끝 오프셋을 1초마다 비교.

## 7. 학습 경험: 직접 써 보며 이해하기

### 목표

학습자가 핵심 아이디어를 **자기 말로 설명**하고, 코드를 **AI 없이 직접** 쓴다. 근거는 생성 효과(스스로 만든 답이 오래 남는다)와 인출 연습(떠올리는 과정이 학습이다). 붙여 넣은 코드로도 퀘스트는 통과하지만, 리밸런스가 왜 일어나는지는 남지 않는다.

### 화면은 셋, 작업은 하나에서

| 화면 | 역할 | 언제 |
|---|---|---|
| **퀘스트 페이지** ([예시](../quests/L3-2.md)), 짧은 버전은 `quest show` | 퀘스트 하나: 통과 기준, 번호로 된 할 일, 그다음에 그림과 명령어와 배경 | 퀘스트마다 |
| **코드** | `levels/<level>/`의 시작 코드. `TODO`는 위치를 표시하고 질문을 던진다 | 구현할 때 |
| **가이드** (이 사이트) | 개념, "Why this way? / Other options", 책 이후 바뀐 것, 공식 문서 | 퀘스트 페이지가 링크할 때 한 절씩 |

사실 하나는 한 곳에만 둔다. 퀘스트 페이지와 `quest show`는 `quest check`가 쓰는 파일(트래픽, SLO, `TODO` 위치)과 가이드(그림, 명령어)에서 만들어지므로 서로 어긋날 수 없고, 단계와 `TODO`와 가이드 제목이 맞는지는 테스트가 확인한다. 모든 페이지는 *You pass when*, *Do this*, *Details*, *Stuck?* 네 부분을 같은 순서로 갖는다. 기준은 쉬운 문장으로 먼저 쓰고 SLI를 뒤에 붙인다.

**여러 주체 중 누가 먼저인지**에 따라 결과가 달라지는 곳(경합, 리밸런스, 커밋과 크래시, 비동기 처리)은 글만으로 따라가기 어렵다. 그런 곳에는 가이드에 그림을 둔다. 주체마다 한 줄, 시간은 왼쪽에서 오른쪽, 번호는 아래 목록이 설명하고, 잘못되는 지점은 빨간색이다. 무엇이 어디에 있는지, 어느 길로 가는지가 핵심인 곳(파티션, 가용 영역, 스키마, 파일)에는 장소나 경우마다 한 줄을 쓰는 구조 그림을 둔다. 그림은 문제를 보여 주고, 퀘스트의 정답은 보여 주지 않는다. (2026-12 이전에는 가이드, `quest show`, `TODO`가 과제를 나눠 설명해서 학습자가 셋을 모두 열어 두어야 했다.)

통과하지 못하면 `quest`가 끝나지 않은 단계와 코드 위치를 알려 준다. 보스전에서는 놓친 SLO와 그 이유만 보여 준다. 원인을 찾는 일이 곧 연습이기 때문이다.

가이드를 Codespace 밖에 두어 읽는 시간에는 무료 코어시간을 쓰지 않게 한다.

### 레벨 하나의 흐름

1. **읽기**: 책의 해당 장, 그리고 퀘스트 페이지가 링크하는 가이드 절
2. **예측**: 레벨의 `NOTES.md`에 예상을 쓴다. 쓰기 전에는 `quest check`가 실행되지 않는다
3. **관찰**: 튜토리얼
4. **구현**: `TODO`에서 시작해 한 단계씩
5. **검증**: `quest check`가 SLO로 채점
6. **보스전**: 장애가 있는 상태에서 같은 일
7. **회고**: 퀴즈와 회고 노트

### 스캐폴드를 점점 걷어 낸다

| 단계 | 주는 것 | 학습자가 쓰는 것 |
|---|---|---|
| Act 1 | `TODO`가 있는 동작하는 뼈대 | 빠진 부분 |
| Act 2~3 | 인터페이스와 수용 기준 | 구조와 구현 |
| Act 4~5 | 요구 사항과 SLO | 전부 |

### 힌트 사다리

`quest hint`가 한 단계씩 연다(단계마다 감점): **개념**(무엇을 생각할지) → **문서**(공식 문서, KIP, 클라이언트 API의 위치) → **의사코드**(구조만, 코드는 없음) 또는 여러 설계가 가능한 곳에서는 각각의 비용을 함께 적은 **아이디어** 여러 개 → **계약**. 스타터의 자유도가 큰 곳에 두는 마지막 힌트로, 어떤 설계든 지켜야 할 조건과 과제에 필요한 언어 기능을 알려 준다. 막힌 곳이 Kafka인지 Java인지 학습자가 구분할 수 있게 한다. 참고 구현은 `solutions` 브랜치에 있고 통과한 뒤 비교한다. 힌트와 해설은 `level.yaml`이 아니라 `spoilers/<level>.yaml`에 두고 `.vscode/settings.json`으로 폴더를 숨긴다. 레벨 파일을 열다가 우연히 읽는 일을 막기 위해서다. 잠금장치는 아니며(터미널에서는 보인다), 인코딩하지 않은 평문이라 변경 내용을 그대로 검토할 수 있다.

### AI 끄기

devcontainer가 `chat.disableAIFeatures`를 켜고 Copilot을 설치하지 않는다. 학습자가 다시 켤 수 있으므로 강제가 아니라 **선언**이다. `quest pledge`가 "AI 없이" 배지로 남긴다.

## 8. 결정 기록

| 결정 | 선택 | 다른 선택지와 버린 이유 |
|---|---|---|
| 실행 환경 | GitHub Codespaces | 로컬 Docker(설치·OS 차이로 첫 퀘스트 전에 이탈, 작은 노트북엔 무거움) / Gitpod, Coder(저장소와의 거리는 Codespaces가 가장 짧음) / Killercoda, iximiuz Labs, Instruqt(가이드와 환경이 붙어 있지만 플랫폼 종속, 장시간 다중 컨테이너 실습 제약) / 관리형 Kafka(브로커를 죽여 볼 수 없음) |
| 클러스터 | k3s (k3d) + Strimzi | Docker Compose(포트 프록시 때문에 장애가 불공정, 운영 방식과도 다름) / kind(비슷하지만 k3d가 더 가벼움) |
| 가이드 | `docs/` Markdown을 MkDocs Material로 공개 + `quest` CLI | 저장소 Markdown만(진행도·검사 없음) / VS Code 확장·CodeTour(만드는 비용 큼, 웹에서 못 읽음) / 노트북(장시간 실행되는 Kafka 프로세스와 안 맞음) |
| 도구 언어 | Go (franz-go) | Python(읽기 쉽지만 생성기가 병목이 될 수 있음) / Java(생태계 표준이지만 단일 바이너리 배포가 번거로움) |
| 학습자 언어 | Java (2026-12부터, 9절) | Go(Act 1~2를 이것으로 만들었다. 바이너리 하나에 빠르지만, 책의 Java 설정을 옮겨 써야 하고 한 클라이언트의 버릇을 배운다) / 둘 다(레벨마다 시작 코드와 CI 변형이 두 벌) / 필요한 곳만 Java(레벨마다 언어가 바뀐다) |
| Schema Registry | Confluent Schema Registry | Apicurio Registry 3(Apache 2.0, PostgreSQL 저장 가능. 하지만 호환성 규칙 같은 기본값이 가이드가 가르치는 API와 다름) / Karapace(Apache 2.0, 가장 가볍지만 생태계가 가장 작음). 셋 다 학습자가 쓰는 Confluent REST API와 wire format을 구현하므로, 바꿔도 레벨은 그대로 |
| 객체 저장소 (Act 3) | RustFS | MinIO(2025-10부터 커뮤니티판 유지 중단) / Garage(더 가볍지만 AGPL이고 S3 API가 작음) / SeaweedFS(랩에 비해 구성 요소가 많음). 10절 참고 |
| 컨슈머 채점 저장소 | PostgreSQL | 출력 토픽(멱등 싱크라는 교훈이 사라짐) / SQLite(프로세스 간 공유 불가) |
| 실습 방식 | 스캐폴드 점진 제거, 힌트 사다리, AI 끄기 | 빈 저장소(초반 이탈) / 완성 코드 읽기(이해한 착각) / AI 허용(퀘스트는 통과해도 개념이 남지 않음) |

## 9. 학습자 코드는 Java (2026-12 결정)

Act 1과 2는 Go 시작 코드로 만들었다. 누군가 플레이하기 전에, 학습자가 쓰는 코드는 Java로 옮기고 도구는 Go로 둔다.

### 이유

- **책과 현업이 JVM이다.** 『카프카 핵심 가이드』의 예제는 Java이고, 설정 이름(`acks`, `enable.idempotence`, `isolation.level`)도 Java 클라이언트 기준이다. Go로 하면 학습자가 설정마다 다른 클라이언트의 옵션으로 옮겨야 한다.
- **Kafka를 배워야지, 한 클라이언트의 버릇을 배우면 안 된다.** L5는 franz-go가 트랜잭션 ID를 늦게 등록하는 문제를 가르쳤다. Java는 `initTransactions()`가 시작할 때 처리한다. Go 클라이언트는 좋은 도구지만, 학습에는 돌아가는 길이다.
- **뒤쪽 Act는 어차피 JVM이다.** Kafka Connect 플러그인(Act 3), Kafka Streams와 Flink(Act 4)가 Java다. L1부터 마지막 레이드까지 언어 하나로 간다.
- **지금이 가장 싸다.** 작은 프로그램 8개에 학습자는 아직 없다. Go로 Act를 하나 더 만들 때마다 비용이 커진다.

"필요한 곳만 Java"가 아니라 모든 레벨을 Java로 한다. 레벨마다 언어가 바뀌면 학습자가 익힐 환경과 클라이언트 API가 두 벌이 되고, 거의 모든 레벨에 배울 만한 Java 고유 API(프로듀서 설정, 트랜잭션, serializer, share consumer)가 있다.

### Go로 남는 것

`quest`, `loggen`, 시뮬레이터, ledger, referee. 학습자가 고칠 일이 없고, 바이너리 하나라 Codespaces와 CI가 가볍다. 게임 서버도 Go에 두어서 시뮬레이션과 ledger가 하나뿐이다.

### Java 프로그램을 붙이는 방법

| 항목 | 선택 |
|---|---|
| JDK | 25 (LTS), Temurin, dev container의 Java feature |
| 빌드 | Gradle(저장소에 wrapper). 멀티 프로젝트 빌드 하나: 레벨 프로그램마다 하위 프로젝트(`levels/<레벨>/<프로그램>/build.gradle.kts`), 공용 라이브러리 `java/studio` |
| 클라이언트 | 브로커에 맞춘 `kafka-clients`(지금 4.4.0), L6~L8에는 Confluent `kafka-avro-serializer`, PostgreSQL JDBC |
| 실행 | `quest`가 프로그램을 `./gradlew installDist`로 빌드하고 `build/install/<프로그램>/bin/<프로그램>`을 지금과 같은 플래그(`-brokers`, `-topic`, `-group`, `-instance`, ...)로 실행 |
| 프로듀서 퀘스트 | Go 게임 서버가 별도 프로세스로 돌면서 이벤트를 프로그램의 **stdin**에 `key<TAB>json` 한 줄씩 쓰고 ledger를 남긴다. 프로그램은 읽은 것을 보내고 stdin이 닫히면 끝난다. Java에 시뮬레이션을 따로 둘 필요가 없다 |
| Java용 `studio` | 작다: 실습 환경 주소(`DSN`, `REGISTRY_URL`), `fraudCheck` / `checkFraud`(실패할 이벤트를 Go와 똑같이 고르고, 공용 테스트 벡터로 확인), advisory lock을 쓰는 `ensureSchema`, `internal/act2/schema/avsc/`에서 읽는 `gameEventSchema(v)`(스키마는 한 벌), JSON `GameEvent` record |
| Avro | reader 스키마를 명시한 `GenericRecord`(Confluent deserializer가 받을 수 있다). 모든 버전 이름이 `studio.GameEvent`라 생성 클래스는 충돌한다 |
| Share Group | `KafkaShareConsumer`와 명시적 확인(`ACCEPT`, `RELEASE`, `REJECT`) |
| 메모리 | 인스턴스마다 `-Xmx128m`과 작은 GC(약 200 MB). L8-3의 인스턴스 12개가 16 GB Codespace 중 약 2.4 GB |
| CI | `actions/setup-java`(Temurin 25)와 Gradle 캐시. 레벨 매트릭스와 `solutions/<레벨>/expect.txt`는 그대로, 변형만 Java로 |

### 전환 순서

단계마다 PR 하나, 레벨 변경과 똑같이 CI로 검증한다(시작 코드는 실패, 정답과 오답 변형은 `expect.txt`대로):

1. 이 설계.
2. 기반: Gradle 빌드, `java/studio`, dev container, CI, `quest`의 Java 빌드와 실행, stdin 게임 서버. **L2**를 옮겨 프로듀서 경로를 처음부터 끝까지 증명한다.
3. L3, 이어서 L5, L6, L7, L8: 시작 코드, 정답, 오답 변형, 힌트, 가이드의 코드 조각을 Java로. 레벨을 옮길 때 그 레벨의 Go 시작 코드와 정답은 지우고, `pkg/studio`는 마지막 레벨과 함께 지운다. (2026-12 완료: 모든 레벨이 Java이고 `pkg/studio`는 삭제했다.)

Go로 찾은 교훈은 Java에서 다시 확인한다. 사라지는 것(L5의 느린 트랜잭션 시작), 남는 것(L3의 deadlock 재시도, L6의 스키마 캐시), 새로 생기는 것도 있을 수 있다.

## 10. Act 3: 레이크하우스 (2026-12 결정)

Act 3은 Kafka 데이터를 Apache Iceberg에 적재한다. 레벨 계획은 [레벨 맵](curriculum.md)에 있고, 이 절은 랩 구성과 그 이유를 기록한다.

### 랩 구성

| 구성 요소 | 선택 | 이유 |
|---|---|---|
| 객체 저장소 | RustFS (Apache 2.0) | MinIO는 2025-10에 커뮤니티 이미지 배포를 멈추고 2026-04에 저장소를 archive했다. RustFS가 가장 가까운 대체재다. 단일 바이너리, 같은 포트의 S3 API와 콘솔, 2026년부터 1.0. Garage는 더 가볍지만 AGPL이고 Act 5의 tiered storage에 필요할 수 있는 S3 API 일부가 없다. SeaweedFS는 랩에 비해 구성 요소가 많다 |
| Iceberg 카탈로그 | Lakekeeper (REST 카탈로그, Rust) | 작고 Apache 2.0이며 상태를 랩의 PostgreSQL에 둔다. 대안은 Apache Polaris |
| Kafka Connect | Strimzi `KafkaConnect` 워커 하나. Iceberg Sink(`org.apache.iceberg:iceberg-kafka-connect` 1.12)와 PostgreSQL용 Debezium | Iceberg는 커넥터 런타임 zip을 아직 배포하지 않지만 커넥터 jar는 Maven Central에 있다. 이미지는 Dockerfile로 빌드해 `k3d image import`로 넣으므로 랩과 CI 모두 레지스트리가 필요 없다. 만들면서 알게 된 두 가지: Parquet 테이블이라도 플러그인에 `iceberg-orc`가 있어야 한다(없으면 Iceberg가 generic writer를 하나도 등록하지 못해 모든 커밋이 빈다). 컨트롤 토픽 컨슈머에는 `iceberg.kafka.group.protocol=consumer`가 필요하다(`poll(0)`로 폴링하는 classic 컨슈머는 그룹 합류를 끝내지 못한다) 브로커는 4.4.0이지만 워커는 Kafka 4.3.2에 머문다. Kafka 4.4가 `AppInfoParser`를 `...utils.internals`로 옮겨서, Iceberg Sink 1.12.0이 4.4 워커에서 `NoClassDefFoundError`로 죽는다(2026-12-18). |
| 학습자 조회 | REST 카탈로그에 붙인 DuckDB CLI(2.0, iceberg 확장). `make duckdb`, `scripts/lake.sql` | 학습자가 실행할 때만 돈다. Lakekeeper는 클라이언트에 클러스터 안 엔드포인트 `http://rustfs:9000`을 주므로, Codespace의 도구는 자기 키로 `localhost:30900`에서 파일을 읽는다(`ACCESS_DELEGATION_MODE 'none'`) |
| 컴팩션 | 둘 다: Iceberg core API로 학습자가 짜는 Java 잡(`expireSnapshots`, `rewriteManifests`, `newRewrite`로 데이터 컴팩션), 그다음 Spark(`rewrite_data_files`)로 같은 일 | 한 번 직접 짜 보면 매니페스트, 스냅샷, 커밋 충돌을 이해한다. 이어서 Spark를 돌리면 현업에서 쓰는 도구와 그 비용이 보인다 |
| CDC → Iceberg | L11은 append-only 변경 로그 테이블과 "최신 행" 뷰, equality delete로 하는 upsert는 Act 4 | 변경 로그는 튼튼한 bronze 패턴이다. Apache Iceberg Sink 1.12에는 upsert 모드가 없어서(L11을 만들며 확인) upsert는 이를 직접 지원하는 Flink와 함께 다룬다 |
| 채점 | Go referee가 iceberg-go(v0.8: REST 카탈로그, Arrow로 스캔)로 카탈로그를 통해 테이블을 읽어 ledger나 원천 DB와 비교 | Act 1, 2처럼 referee에 JVM이 없다 |

### 메모리

Act 1이 약 7 GiB, Schema Registry가 0.5 GiB를 쓴다. Act 3은 Connect(약 1.5 GiB), RustFS(약 0.25 GiB), Lakekeeper(약 0.15 GiB)를 `needs:`로만 띄워 16 GB Codespace 중 약 9.5 GiB가 된다. Spark(약 2 GiB)는 L10의 비교 퀘스트 동안만 돌고 끝나면 내려간다. 첫 Act 3 레벨이 들어갈 때 실제 Codespace에서 `kubectl top`으로 잰다.

### 작업 순서

1. 랩: RustFS, Lakekeeper, Connect 이미지와 `KafkaConnect`, dev container의 DuckDB, `needs:` 항목(`lakehouse`, `connect`), `kill_connect` / `pause_connector` / `resume_connector` 카오스. lab 워크플로가 처음부터 끝까지 스모크 테스트한다(`scripts/lab-smoke.sh`)
2. referee: iceberg-go로 테이블 읽기와 ledger 비교
3. L9, L10, L11을 PR 하나씩, Act 2 레벨처럼 검증

## 11. Act 4, 5와 레이드: 랩 구성 (2026-12 구축)

각 구성 요소는 레벨의 `needs:`(`flink`, `monitoring`, `security`, `cruise-control`, `tiered-storage`, `dr`)로만 뜨고, 같은 이름의 `make` 타깃이 있다. 아래 발견 대부분은 랩 전체가 실제로 도는 유일한 곳인 CI 실행에서 나왔다.

| 구성 요소 | 선택 | 알게 된 것 |
|---|---|---|
| Flink (Act 4) | Flink 2.3 세션 클러스터. JobManager와 SQL Gateway가 한 Pod(NodePort 30881, 30883), TaskManager 하나. 이미지(`k8s/flink`)에 Kafka 커넥터, Iceberg 런타임, S3 플러그인을 넣었다. 설정은 `FLINK_PROPERTIES`로 | 체크포인트는 RustFS에 둔다. Iceberg upsert에는 기본 키와 `write.upsert.enabled`가 필요하고, 커밋은 체크포인트 때만 일어난다. JSON `TIMESTAMP_LTZ`는 `Z`가 붙은 ISO-8601이어야 한다. `result`는 예약어다. `ROW_NUMBER() … ORDER BY window_time = 1`이면 중복 제거 결과가 append-only로 남는다. JobManager는 약 900 MiB가 필요하다 |
| 모니터링 (L15) | Strimzi Extra Metrics(2026-12-24까지는 Kafka Exporter)와 그 Service, Prometheus, Grafana. quest가 학습자 규칙을 넣고 다시 읽힌다 | Strimzi는 Extra Metrics에 Service를 만들지 않는다(PodMonitor를 전제한다). 지표는 10~20초 늦어서, 장애는 50초 동안 일으키고 감지는 60초까지 허용한다. `broker_down`은 장애 내내 브로커를 얼린다(SIGSTOP). 죽인 브로커는 몇 초 만에 다시 떠서, 아무도 알아채기 전에 돌아올 때가 있다. Extra Metrics는 기본값으로 30초마다 수집하고 응답 없는 브로커를 60초 기다린다. 수집에 성공할 때까지 마지막 숫자를 계속 내보낸다. 둘 다 5초로 했을 때는 L20-4에서 멈춘 브로커가 멈춘 프로듀서처럼 보였고, 랩은 2초로 줄였다 |
| 보안 (L16) | JSON 패치(`k8s/security-patch.json`)로 SCRAM 리스너(NodePort 30096~30099, 내부 9095), simple 인가, User Operator를 추가한다. 평문 리스너는 quest와 나머지 랩을 위해 `ANONYMOUS` super user로 열어 둔다 | 쿼터는 브로커마다 적용된다. 그래서 클러스터 전체 예산은 쿼터 × 그 클라이언트의 파티션 리더가 있는 브로커 수다. 백필은 Kafka의 Java perf 프로듀서로 돌린다. franz-go는 스로틀을 세 배까지 넘겼고, 기본 압축 때문에 반복 바이트가 쿼터에 잡히지 않았다 |
| Cruise Control (L17) | Strimzi `cruiseControl`. 15초마다 샘플링해 30초 구간에 담고(CC의 `metadata.max.age.ms`와 브로커의 `cruise.control.metrics.reporter.metrics.reporting.interval.ms`는 10초), `min.valid.partition.ratio`는 0.5. 브로커 4번은 풀의 노드 ID와 NodePort(30089)를 받는다 | Cruise Control은 메타데이터 갱신 주기나 브로커의 보고 주기(기본 55초, 60초. 처음 랩은 60초 구간을 썼다)보다 짧은 샘플링을 거부한다. 구간은 두 샘플의 시각이 벌어질 수 있는 20초(10초마다 보고되는 지표를 15초마다 샘플링)보다도 길어야 한다. 15초 구간에서는 시작 시점의 3분의 1에서 구간이 하나 걸러 계속 비어 유효한 구간이 생기지 않았다(2026-12-24 CI에서 55분 동안 제안이 없었다). 새 브로커는 자기 메타데이터 갱신과 Strimzi의 capacity 파일 갱신이 끝나야 알기 때문에, quest가 그때까지 제안을 새로 요청한다. Strimzi는 참인 조건을 모두 보고한다(`NotReady Warning`). `KafkaRebalance`를 지워도 실행은 멈추지 않아서 quest가 먼저 멈춘다. 이동 한 번에 약 5분(제안 2~3분, 완료 약 2분)이라 L17이 가장 느리다. CI에서 약 30분이었고, 15초 샘플링(2026-12-18)으로 job이 21.6분에서 17.5분이 됐다. 이동 한 번에 남은 시간은 약 60초의 실행(대부분 CC가 자기 샘플 토픽 `strimzi.cruisecontrol.*`(각 32 파티션)을 5초마다 5개씩 옮기는 것)과, 그 뒤 Strimzi가 `KafkaRebalance`를 Ready로 표시하기까지 약 50초다. |
| Tiered storage (L18) | Strimzi Kafka 이미지에 Aiven tiered storage 1.2.1(`core`, `s3`)을 넣은 이미지(`k8s/kafka-tiered`), RustFS 버킷 `tiered`, 10초마다 보존 확인, 5초마다 복사 | 닫힌 세그먼트만 옮겨지므로 랩은 시간으로 세그먼트를 굴린다(`segment.ms`). quest는 ListOffsets `earliest-local`(`-4`, KIP-1005)로 로컬 비율을 채점한다 |
| DR (L19) | 두 번째 Strimzi 클러스터 `dr`. dual-role 노드 하나, ephemeral 저장소, localhost:30192(`k8s/dr.yaml`). 학습자의 `KafkaMirrorMaker2`가 그 옆에서 돈다 | 갓 뜬 DR 클러스터에는 `__consumer_offsets`가 없어서 그룹을 지우면 `COORDINATOR_NOT_AVAILABLE`이 온다. 종료 중인 MirrorMaker 2 Pod가 토픽을 다시 만들어서, quest는 Pod가 사라진 뒤 토픽을 초기화한다. identity 명명과 체크포인트 오프셋 동기화로 로컬에서 페일오버했을 때 재처리도 건너뜀도 없었다 L19-6(액티브-액티브): 기본 정책만으로는 studio가 멈췄을 때 studio로 가는 미러의 태스크가 재시작하며 레코드 5건을 두 번 복사했다. 정답은 exactly-once source(KIP-618)를 켠다. |
| 존 (L4-5, 2026-12-18 추가) | Apache Kafka 4.4.0 노드 세 개(StatefulSet, KRaft 역할 겸용, emptyDir)를 zone-a/b/c에 하나씩, localhost:30292(`k8s/zones.yaml`). 학습자의 `broker.properties`는 ConfigMap으로 들어가고, 파일이 바뀌면 세 노드를 모두 다시 띄운다. `needs:`가 아니라 `zones` 실행이 직접 띄운다(L4의 다른 퀘스트는 쓰지 않으므로). `make zones`로도 띄울 수 있다 | Strimzi는 설정에서 `broker.rack`을 금지하고 랙을 Kubernetes 노드 라벨에서 읽는데, 랩의 k3d는 노드가 하나(host networking이라 더 늘릴 수 없음)라서 Strimzi로는 브로커를 서로 다른 존에 둘 수 없다. 힙 256 MB는 초당 3,000 이벤트에서 메모리가 부족했고 320 MB면 된다. 로컬에서 브로커 설정 없이 `client.rack`만 두면 읽은 바이트의 66%가 다른 존에서 왔고, `client.rack` 없이 브로커 설정만 67%, 참고 구현은 0% |
| 레이드 (L20) | 새 랩 구성 요소 없음. L5, L8, L14, L15의 코드를 Schema Registry, Flink, 모니터링과 함께 다시 돌린다 | 정답 변형은 그 레벨들의 정답을 복사해 온다(`setup.sh`). L20-2의 브로커 크래시가 live-ops의 그룹 코디네이터까지 데려가면 커밋이 약 18초 멈춘다 L20-3의 최악 알림 지연 36~41초는 브로커 크래시 때문이다. 2026-12-18 실행에서 가장 늦은 알림의 치터는 t+33.9초에 탐지 가능해졌고, 브로커는 t+40초에 죽었고, 알림은 t+73.9초에 왔다. 이벤트 시간 윈도는 가장 느린 파티션을 기다리고, 죽은 브로커의 파티션이 약 30초 멈춘다(연결을 닫지 않고 사라진 브로커에 대한 컨슈머의 `request.timeout.ms` 30초로 추정). 여기에 슬라이드 5초와 watermark 2초가 더해진다. |

## 기술 기준 (2026-12)

| 영역 | 선택 | 메모 |
|---|---|---|
| Kafka | Apache Kafka 4.4.0 on Strimzi 1.4.0, KRaft 전용 | 2026-12-18에 Strimzi 1.4.0(2026-12-14)이 4.4.0을 지원하면서 4.3.2 on Strimzi 1.3.1에서 올렸다. Strimzi 1.4가 Kafka Exporter를 deprecated해서 L15는 `spec.extraMetrics`로 옮겼다. 이 업그레이드는 나중에 퀘스트로 만들 수 있다 |
| 컨슈머 그룹 | 새 프로토콜(KIP-848)을 기존 프로토콜과 함께 다룸 | 4.0 GA. franz-go는 `kgo.ServerSideBalancer()` |
| 큐 방식 소비 | Share Group (KIP-932) | 4.2에서 production-ready, 4.4에서 Share Group DLQ(KIP-1191). franz-go는 v1.21부터 Share Group 소비 지원, 트랜잭션은 아직 미지원 |
| 오브젝트 스토리지 | Tiered Storage(KIP-405)는 L18에서 실습(RustFS 위에 Aiven remote storage manager 1.2.1, S3), Diskless(KIP-1150)는 탐험 | KIP-1150은 2026-03 채택, 구현 KIP는 논의 중 |
| 스키마 | Confluent Schema Registry(Confluent Community License). 레벨은 Avro, Protobuf와 JSON Schema는 튜토리얼에서 비교 | Avro가 Iceberg 매핑이 가장 깔끔. 학습자 코드는 Confluent `kafka-avro-serializer`, 도구는 franz-go `pkg/sr` + `hamba/avro` |
| 레이크하우스 | Apache Iceberg 1.12(v2 테이블, v3 `variant`는 심화) + Lakekeeper 0.15 + RustFS 1.0 | 대안 카탈로그: Apache Polaris. MinIO 커뮤니티판은 archive됨 |
| Kafka → Iceberg | Kafka Connect Iceberg Sink (Apache Iceberg 프로젝트, Maven Central의 `iceberg-kafka-connect` 1.12) | 런타임 zip은 아직 배포되지 않음(apache/iceberg#14986). Confluent Tableflow, Redpanda Iceberg Topics, Flink와 비교 |
| 테이블 유지보수 | Iceberg Java core API(학습자 잡)와 Spark `rewrite_data_files` | PyIceberg 0.12에는 데이터 컴팩션이 아직 없음 |
| 스트림 처리 | Apache Flink 2.3, Flink SQL 위주 | Iceberg 1.12가 Flink 2.2, 2.3 지원 |
| CDC | Debezium (PostgreSQL) | PostgreSQL은 이미 `wal_level=logical`로 실행 중 |
| 모니터링 | Strimzi Extra Metrics, Prometheus 3.17, Grafana 13.3 | Prometheus Operator 없이 일반 Deployment. 규칙은 `/-/reload`로 다시 읽는다 |
| 보안 | SASL/SCRAM-SHA-512, simple 인가, 쿼터를 Strimzi `KafkaUser`로 | mTLS와 OAuth/OIDC는 L16 탐험에서 비교 |
| 재분배 | Strimzi `KafkaRebalance`를 통한 Cruise Control | 모드 `full`, `add-brokers`, `remove-brokers` |
| 미러링 | Strimzi `KafkaMirrorMaker2`를 통한 MirrorMaker 2(`v1`: `target`과 `mirrors`) | 클러스터 링킹과 스트레치 클러스터는 L19 탐험에서 비교 |
| 조회 | Iceberg REST 카탈로그에 붙인 DuckDB | 확장이 experimental이라 버전 고정 |
| 도구의 클라이언트 | franz-go | 순수 Go, 기본 멱등, 트랜잭션, Schema Registry(`pkg/sr`), Share Group |
| 학습자 코드 | Java 25 (LTS), Gradle, `kafka-clients` 4.4.0, Confluent `kafka-avro-serializer` | `kafka-clients`는 브로커를 따른다 |

### 출처

영어판 [Sources](../design.md#sources)와 같다.
