# 레벨 맵

> 구조와 채점 방식은 [설계](design.md), 채점 기준은 [SLA, SLO, SLI](../slo.md). 이 문서는 레벨별로 무엇을 배우고 어떤 퀘스트를 깨는지 정리한다.
> English: [Level map](../curriculum.md)
> 각 레벨은 **📖 책**(『카프카 핵심 가이드』 2판)을 읽고, **🆕 2026**(책 이후 현업 방식)을 더해, 퀘스트로 확인하는 순서로 진행한다.

퀘스트 기호: 🟢 튜토리얼 · 🔵 미션 · 💀 보스전 · 🧠 퀴즈 · 🗺️ 탐험

---

## Act 1. 신입 온콜: Kafka 핵심 ✅ 플레이 가능

레벨 가이드는 영어로 되어 있다.

| 레벨 | 📖 책 | 배우는 것 | 보스전 |
|---|---|---|---|
| [L1 First Events](../levels/L1-first-events.md) | 1~2장 | 토픽, 파티션, 오프셋, 키, KRaft | (없음: 명령줄 도구로 플레이어의 이벤트 위치 찾기) |
| [L2 Event Night](../levels/L2-event-night.md) | 3장 | 프로듀서 버퍼, acks, 멱등성, 전달 타임아웃, 배치 | 트래픽 도중 파티션 리더 크래시 |
| [L3 The Dashboard Lies](../levels/L3-the-dashboard-lies.md) | 4장 | 컨슈머 그룹, 파티션 단위 병렬 처리, 멱등 쓰기, 커밋 시점, static membership. *추가 예정:* 키가 있는 토픽에 파티션 추가, KIP-848 그룹 프로토콜 | 피크 시간에 컨슈머 Pod 크래시와 재시작 |
| [L4 The Payment Topic](../levels/L4-the-payment-topic.md) | 6~7장 | 복제, ISR, high watermark, `min.insync.replicas`, unclean election, 재할당 | 결제가 흐르는 동안 브로커 두 대가 멈추고, 이어서 마지막 ISR 브로커가 크래시 |
| [L5 Exactly Once](../levels/L5-exactly-once.md) | 8장 | 트랜잭션, consume-transform-produce, `read_committed`, 좀비 펜싱 | 프로세서가 멈췄다가 좀비로 깨어남 |

### L3 추가 예정

컨슈머 그룹 하나로 부족해지는 순간 개발자가 바로 마주치는 두 가지:

- **파티션을 늘려 주세요** 🔵: 트래픽이 두 배가 됐는데 파티션이 6개라 컨슈머도 6개가 한계다. `game.events`에 파티션을 추가하면 플레이어가 새 파티션으로 옮겨지는데, 예전 이벤트는 아직 옛 파티션에 남아 있다. 그래서 플레이어의 마지막 상태(온라인, 오프라인, 현재 매치)가 순서가 뒤바뀐 채 반영된다. 플레이어별 순서를 깨지 않고 늘려야 한다. 쓰기를 순서에 안전하게 만들거나(저장된 것보다 새 이벤트만 반영), 다 비운 뒤 새 토픽으로 전환한다. 잘못된 플레이어 상태 수와 랙으로 채점
- **새 그룹 프로토콜** 🗺️: L3 크래시 보스전을 classic 프로토콜과 KIP-848(`group.protocol=consumer`)로 각각 다시 돌려, 파티션이 주인 없이 비는 시간을 비교한다. 그 차이가 언제 중요한지 정리

## Act 2. 데이터 계약: 스키마 진화

> 책은 Avro와 Schema Registry를 짧게만 다룬다. 이 Act는 현업에서 가장 자주 사고가 나는 지점을 다룬다.

### L6. 계약서를 쓰다 · Schema Registry

- **🆕 2026**: Avro / Protobuf / JSON Schema 비교, Confluent wire format(magic byte + schema ID), subject 이름 전략, 호환성 모드(BACKWARD / FORWARD / FULL, TRANSITIVE)
- **다이얼**: `schema_version` 1 → 2
- **퀘스트**
  - 🟢 JSON 컨슈머를 Avro 컨슈머로 바꾼다
  - 🔵 생성기가 v2(필드 추가)로 바뀌어도 컨슈머가 멈추지 않는다
  - 🧠 컨슈머를 먼저 배포해야 하는 모드와 프로듀서를 먼저 배포해야 하는 모드

### L7. 계약 위반 · 비호환 변경과 CI

- **다이얼**: `schema_version` → 3 (`amount` → `price { amount_micros, currency }`)
- **퀘스트**
  - 💀 다른 팀이 비호환 스키마를 배포하려 한다. Registry의 호환성 모드로 막는다
  - 🔵 스키마 호환성 검사를 CI(GitHub Actions)에 넣어 머지 전에 막는다
  - 🔵 v3로 꼭 가야 한다. 새 토픽 + 이중 쓰기, 또는 변환 계층(upcaster) 중 하나로 무중단 이전하고 결정 이유를 ADR로 쓴다

### L8. 포이즌 필 · 에러 처리와 DLQ

- **🆕 2026**: 재시도 토픽 + DLQ 패턴, Share Group(KIP-932, 4.2 GA)과 Share Group DLQ(KIP-1191, 4.4). 순서가 필요 없는 작업형 처리는 Share Group으로
- **다이얼**: `poison_ratio`
- **퀘스트**
  - 💀 포이즌 필 한 건이 파티션 전체를 멈춘다. 재현한 뒤 재시도 토픽 + DLQ로 고친다. 결과에 오염 0건, DLQ에 포이즌 전부
  - 🔵 (Java) 같은 문제를 Share Group으로 풀고, 컨슈머 그룹 방식과 순서·처리량·재처리를 비교한다
  - 🧠 Share Group을 쓰면 안 되는 경우는?

---

## Act 3. 레이크하우스로: Kafka → Iceberg

> 책 9장(데이터 파이프라인, Kafka Connect)을 현재 방식으로 확장한다. 2026년 현업에서 스트리밍 데이터가 도착하는 곳은 대부분 레이크하우스 테이블이다.

### L9. 토픽을 테이블로 · 📖 9장 + Iceberg

- **🆕 2026**: Iceberg 테이블 구조(메타데이터, 매니페스트, 스냅샷), REST 카탈로그(Lakekeeper), Kafka Connect Iceberg Sink, hidden partitioning(`day(event_time)`)
- **퀘스트**
  - 🟢 Iceberg Sink로 `game.events`를 Iceberg 테이블에 적재하고 DuckDB로 조회
  - 🔵 ledger와 Iceberg 테이블의 건수·합계 일치 (Connect 워커 재시작 포함)
  - 🔵 스키마 v2가 들어오면 Iceberg에 새 컬럼이 자동으로 생기게 한다
  - 🧠 Kafka 오프셋과 Iceberg 커밋은 어떻게 맞물려 중복 없이 적재되나

### L10. 작은 파일 지옥 · 테이블 운영

- **🆕 2026**: 커밋 주기와 작은 파일, 컴팩션, 스냅샷 만료, 지연 도착 데이터가 과거 파티션에 쓰이는 문제, Iceberg v3 `variant`로 아직 정해지지 않은 payload 받기
- **다이얼**: `late_ratio`, `rate` 상승
- **퀘스트**
  - 💀 하루 치 적재 뒤 파일이 수만 개가 됐고 조회가 느리다. 컴팩션과 스냅샷 만료를 Airflow 또는 cron으로 운영한다
  - 🔵 반영 지연(이벤트 발생 → 조회 가능)과 파일 수 사이의 트레이드오프를 측정해 표로
  - 🗺️ 같은 일을 Confluent Tableflow, Redpanda Iceberg Topics, Flink로 하면 무엇이 달라지나 (운영 부담, 지연, 백필, 종속성)

### L11. 운영 DB를 따라가라 · CDC

- **🆕 2026**: Debezium, PostgreSQL 논리 복제, 스냅샷, tombstone, Outbox Event Router, Iceberg upsert(equality delete)
- **생성기**: v2부터 플레이어 등급·아이템 가격을 PostgreSQL에 쓰고 갱신·삭제
- **퀘스트**
  - 🔵 PostgreSQL → Debezium → Kafka → Iceberg. 원천 테이블과 Iceberg 테이블 상태 일치 (삭제 포함)
  - 💀 커넥터를 오래 멈춰 replication slot 때문에 원천 DB 디스크가 차오른다. 감지하고 복구한다
  - 🔵 원천에 컬럼이 추가된다. 다운스트림이 깨지지 않게 한다

---

## Act 4. 실시간 대시보드: 스트림 처리

### L12. 시간은 하나가 아니다 · 📖 14장 + Flink SQL

- **🆕 2026**: Flink 2.x, Flink SQL 윈도우 TVF, watermark, Kafka 소스, `upsert-kafka`, changelog 모드
- **📕→🆕 달라진 점**: 책 14장은 Kafka Streams 중심. 이 레벨은 Flink SQL로 하고, Kafka Streams는 🧠 비교로만 다룬다
- **다이얼**: `late_ratio`, `late_max_delay_ms`
- **퀘스트**
  - 🔵 서버별 1분 동시 접속자와 매출 (배치로 다시 집계한 값과 오차 기준 내)
  - 🔵 세션 윈도우로 플레이 시간 분포
  - 💀 지연 도착 이벤트가 늘어난다. watermark와 허용 지연을 조정해 정확도와 반영 지연 사이에서 균형을 잡는다

### L13. 상태를 지켜라 · Flink 운영

- **🆕 2026**: 체크포인트 / 세이브포인트, Kafka 싱크 exactly-once(2PC), 백프레셔, 병렬도와 파티션, Flink → Iceberg
- **퀘스트**
  - 💀 TaskManager kill → 체크포인트 복구 후 결과 중복 0
  - 💀 싱크가 느려져 백프레셔가 생긴다. 병목 연산자를 찾아 해결
  - 🔵 세이브포인트로 잡을 업그레이드(로직 변경 + 병렬도 변경)
  - 🔵 CDC 차원 테이블과 temporal join으로 매출에 유저 등급 붙이기

### L14. 이상한 플레이어 · 실시간 탐지

- **생성기**: v4의 봇, 결제 어뷰징 플레이어 주입
- **퀘스트**
  - 🔵 짧은 시간 대량 구매, 비정상 승률 패턴을 Flink SQL로 탐지해 알림 토픽으로 (정탐률과 오탐률로 채점)
  - 🗺️ Apache Fluss 같은 스트리밍 스토리지가 레이크하우스 앞단에서 무엇을 해결하려 하나

---

## Act 5. 플랫폼 오너: 운영 · 📖 10~13장

### L15. 보이게 하라 · 📖 13장 모니터링

- **🆕 2026**: KIP-714(클라이언트 메트릭을 브로커로), 시간 기준 랙, 4.4의 group-coordinator 메트릭 변경
- **퀘스트**
  - 🔵 Prometheus + Grafana 대시보드와 알림 규칙. 퀘스트 러너가 일으키는 장애 5종을 알림이 모두 잡아야 통과
  - 🧠 랙 알림 기준을 "메시지 수"로 잡으면 생기는 문제

### L16. 이웃을 지켜라 · 📖 11장 보안

- **퀘스트**
  - 🔵 팀별 SASL/SCRAM 계정, ACL, 쿼터 구성
  - 💀 한 팀의 대량 백필이 다른 팀 지연을 올린다. 쿼터로 격리

### L17. 브로커를 늘려라 · 📖 12장 관리 + Strimzi Cruise Control

- **🆕 2026**: Strimzi `KafkaRebalance`(Cruise Control), 복제 throttle, 선호 리더 선출, 브로커 동적 설정
- **퀘스트**
  - 🔵 트래픽이 세 배가 되어 브로커 4번을 추가한다. 새 브로커는 빈 채로 들어오므로 Cruise Control로 부하를 옮긴다
  - 💀 재분배는 프로듀서가 p99 SLO를 지키는 동안 끝나야 한다. throttle이 없으면 네트워크가 포화되고, 너무 낮으면 끝나지 않는다. 끝나면 리더 쏠림을 선호 리더 선출로 해소
  - 🧠 재시작 없이 바꿀 수 있는 브로커 설정과 없는 설정

### L18. 디스크가 모자라 · 📖 12장 관리 + 오브젝트 스토리지

- **🆕 2026**: Tiered Storage(KIP-405)와 4.4의 delayed upload(KIP-1241), Diskless(KIP-1150, 채택됐지만 정식 Kafka에는 아직 없음), WarpStream / AutoMQ / Aiven Inkless
- **퀘스트**
  - 💀 브로커 디스크가 차오른다. 보존 정책과 Tiered Storage(MinIO)로 해결
  - 🗺️ 우리 트래픽 기준으로 "로컬 디스크 + 복제" vs "Tiered" vs "Diskless" 비용과 지연 비교표

### L19. 리전이 사라졌다 · 📖 10장 미러링

- **퀘스트**
  - 🔵 MirrorMaker 2로 DR 클러스터 구성, 오프셋 동기화
  - 💀 원본 클러스터 전체 다운 → 컨슈머를 DR로 넘기고 유실·중복을 측정

---

## 최종 레이드: Partition Studio 실시간 플랫폼

지금까지 만든 것을 하나의 플랫폼으로 묶는다. 퀘스트 러너가 30분 동안 장애를 무작위로 섞어 넣고, 끝나면 referee가 전체 SLO를 채점한다.

- 게임 이벤트(Avro, 스키마 진화 포함) + CDC → Kafka → Flink(실시간 KPI, 탐지) → Iceberg + 알림
- 장애: 브로커 kill, 스키마 변경, 포이즌 필, 지연 도착, 핫 키, 커넥터 장애, TaskManager kill
- 통과 기준: 유실 0, 중복 0, 대시보드 반영 p95 목표 이내, 모든 장애를 알림이 감지
- 산출물: 아키텍처 문서, ADR, 포스트모템

---

## 진행 순서와 생성기 버전

| Act | 필요한 생성기 | 추가 구성 요소 |
|---|---|---|
| 1 | v0 (완료) | Kafka, PostgreSQL |
| 2 | v1: Avro / Protobuf + Schema Registry, 스키마 v1~v3 | Schema Registry |
| 3 | v2: PostgreSQL 마스터 데이터 | MinIO, Lakekeeper, Kafka Connect |
| 4 | v3 트래픽 곡선, v4 이상 행동 | Flink |
| 5 | v3 | Prometheus, Grafana, Cruise Control (Strimzi), 브로커 1대 추가 |
