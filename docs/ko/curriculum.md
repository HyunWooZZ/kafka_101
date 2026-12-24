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
| [L3 The Dashboard Lies](../levels/L3-the-dashboard-lies.md) | 4장 | 컨슈머 그룹, 파티션 단위 병렬 처리, 멱등 쓰기, 커밋 시점, static membership, 키가 있는 토픽에 파티션 추가, KIP-848 그룹 프로토콜 | 피크 시간에 컨슈머 Pod 크래시와 재시작 |
| [L4 The Payment Topic](../levels/L4-the-payment-topic.md) | 6~7장 | 복제, ISR, high watermark, `min.insync.replicas`, unclean election, 재할당, 존과 follower fetching | 결제가 흐르는 동안 브로커 두 대가 멈추고, 이어서 마지막 ISR 브로커가 크래시 |
| [L5 Exactly Once](../levels/L5-exactly-once.md) | 8장 | 트랜잭션, consume-transform-produce, `read_committed`, 좀비 펜싱 | 프로세서가 멈췄다가 좀비로 깨어남 |

### L4-5, L4-6: 세 개의 존

존(availability zone) 세 곳에 Kafka 노드를 하나씩 둔 작은 클러스터를 따로 띄운다(`k8s/zones.yaml`). Strimzi는 랙을 Kubernetes 노드에서 읽는데 랩은 노드가 하나라서 Apache Kafka 이미지를 쓴다.

- **내 존에서 읽기** 🔵: zone-a에 있는 라이브옵스 대시보드는 리더에서 읽는데, 리더의 3분의 2가 다른 존에 있고 존 간 트래픽은 과금된다. 브로커에 `broker.rack`과 랙 인식 replica selector를, 컨슈머에 `client.rack`을 설정한다(follower fetching, KIP-392). `quest`가 컨슈머를 직접 돌리며 어느 브로커가 몇 바이트를 줬는지 센다. 존을 넘은 읽기 비율(10% 이하)과 유실 이벤트로 채점
- **존, 랙, 그리고 청구서** 🗺️: 브로커가 존보다 많을 때의 랙 인식 레플리카 배치, 세 존과 두 존에 걸친 KRaft 쿼럼 비교, follower fetching으로도 줄지 않는 존 간 트래픽

### L2-5: 바쁜 키 하나

- **가장 바쁜 파티션** 🔵: 플레이어 세 명이 이벤트의 80%를 만든다. 키가 플레이어 ID이면 무엇을 늘려도 파티션 하나가 계속 뜨겁다. 매치의 순서를 지키는 가장 작은 키를 고른다. 가장 바쁜 파티션의 비중과, 이벤트가 갈라지거나 순서가 뒤집힌 매치 수로 채점한다

### L3-4, L3-5: 컨슈머 그룹 하나를 넘어서

컨슈머 그룹 하나로 부족해지는 순간 개발자가 바로 마주치는 두 가지:

- **파티션을 늘려 주세요** 🔵: 트래픽이 두 배가 됐는데 파티션이 6개라 컨슈머도 6개가 한계다. `game.events`에 파티션을 추가하면 플레이어가 새 파티션으로 옮겨지는데, 예전 이벤트는 아직 옛 파티션에 남아 있다. 그래서 플레이어의 마지막 상태(온라인, 오프라인, 현재 매치)가 순서가 뒤바뀐 채 반영된다. 플레이어별 순서를 깨지 않고 늘려야 한다. 쓰기를 순서에 안전하게 만들거나(저장된 것보다 새 이벤트만 반영), 다 비운 뒤 새 토픽으로 전환한다. 잘못된 플레이어 상태 수와 랙으로 채점
- **새 그룹 프로토콜** 🗺️: L3 크래시 보스전을 classic 프로토콜과 KIP-848(`group.protocol=consumer`)로 각각 다시 돌려, 파티션이 주인 없이 비는 시간을 비교한다. 그 차이가 언제 중요한지 정리
- **끝나지 않는 리포트** 🔵 (L3-7): 레코드 하나에 20ms가 걸리고 poll 한 번에 500개가 오는데 `max.poll.interval.ms`는 6초라, 모든 멤버가 커밋하기 전에 쫓겨난다. 한 인스턴스는 호출이 영영 돌아오지 않으므로 간격만 늘려서는 끝나지 않는다. 정확한 집계와 제시간 완료로 채점한다

## Act 2. 데이터 계약: 스키마 진화 ✅ 플레이 가능

> 책은 Avro와 Schema Registry를 짧게만 다룬다. 이 Act는 현업에서 가장 자주 사고가 나는 지점을 다룬다.

이야기: 재무팀과 분석팀이 `game.events`에 의존하게 됐는데, 계약 없는 JSON이 계속 그들을 깨뜨린다. 학습자는 스튜디오의 데이터 계약 담당자가 된다. 이 Act의 SLA는 *스키마가 바뀌어도 다운스트림 팀은 멈추지 않고, 깨진 레코드는 결과에 섞이지 않는다*이다.

| 레벨 | 📖 책 | 배우는 것 | 보스전 |
|---|---|---|---|
| [L6 Signing the Contract](../levels/L6-signing-the-contract.md) | 3장 (직렬화) | Avro, Confluent wire format, subject, reader/writer 스키마, 스키마 ID 캐시 | 스트림 도중 스키마가 바뀌고 Schema Registry가 죽는다 |
| [L7 Contract Breach](../levels/L7-contract-breach.md) | 3장 + 현업 | 호환성 모드와 배포 순서, transitive 검사, CI 검사, 비호환 스키마로 이전 | 다른 팀이 스키마 변경 일곱 건을 배포한다. 해로운 것만 정확히 막는다 |
| [L8 Poison Pill](../levels/L8-poison-pill.md) | 4장 + KIP-932 | 재시도 토픽과 DLQ, 일시 오류와 영구 오류 구분, Share Group | 피크 시간에 포이즌 레코드와 일시 오류 |

레벨은 **Avro**로 진행한다(Act 3에서 Iceberg로 가장 깔끔하게 매핑된다). Protobuf와 JSON Schema는 L6 튜토리얼에서 비교만 한다. Act 1은 JSON 그대로 둔다.

### L6. 계약서를 쓰다 · Schema Registry

- 🟢 **바이트를 읽어라**: `curl`로 스키마를 등록하고 이벤트 하나를 보낸 뒤 바이트를 읽는다. magic byte `0`, 4바이트 schema ID, Avro 본문 순서다. 같은 이벤트를 Protobuf와 JSON Schema로도 인코딩해 크기와 진화 규칙을 비교한다
- 🔵 **Avro로 보내라**: shipper를 Confluent `KafkaAvroSerializer`로 Avro 전환한다. subject는 TopicNameStrategy(`game.events-value`). L2처럼 채점하고 `undecodable_records = 0`을 더한다
- 💀 **경기 도중 계약이 바뀐다**: 생성기가 스키마 v1에서 v2(default가 있는 `platform` 필드 추가)로 바뀌는 동시에 `quest`가 Schema Registry 파드를 죽인다. 컨슈머는 따라잡아야 하고, `platform`이 있으면 저장해야 한다. 스키마를 ID로 캐시하고, v1 레코드를 v2 reader 스키마로 해석해야만 통과한다
- 🧠 BACKWARD, FORWARD, FULL에서 각각 컨슈머와 프로듀서 중 누가 먼저 배포하나? TRANSITIVE 모드는 왜 있나?

### L7. 계약 위반 · 비호환 변경과 CI

- 💀 **다른 팀의 릴리스**: `quest`가 다른 팀을 연기하며 스키마 변경 일곱 건을 차례로 등록하려 한다. 함정이 두 개 있다. 기본값 BACKWARD는 `amount` 삭제를 받아 주는데, 그러면 아직 재배포하지 않은 재무팀 컨슈머가 깨진다. 또 단계별로는 호환되지만 v1과는 호환되지 않는 체인이 있고, 토픽에는 v1 레코드가 아직 남아 있다. 안전한 변경만 정확히 받아 주는 호환성 모드를 골라야 하며, 어떤 등록이 성공했는지로 채점한다
- 🔵 **머지 전에 잡아라**: `schemas/*.avsc`를 Registry(`/compatibility`)로 검사해 깨지는 변경이면 0이 아닌 코드로 끝나는 검사를 만든다. `quest`가 제안 스키마들을 넣고 종료 코드를 채점한다. 포크에서 돌리는 GitHub Actions 예시를 함께 준다
- 🔵 **그래도 v3로 가야 한다**: `amount`가 `price { amount_micros, currency }`로 바뀐다. `game.events`(v2)를 `game.events.v3`로 정확히 한 번 옮기는 업캐스터를 L5의 트랜잭션을 재사용해 만들고, 결정(새 토픽인지 제자리 변경인지, 전환 계획)을 NOTES에 ADR로 쓴다. 유실, 중복, 잘못 변환된 레코드 수로 채점

### L8. 포이즌 필 · 에러 처리와 DLQ

생성기의 `poison_ratio` 다이얼이 세 종류의 포이즌을 내고, 모두 ledger에 기록된다. magic byte가 깨진 것, 존재하지 않는 schema ID, 스키마는 맞지만 값이 불가능한 것(음수 금액)이다.

- 🟢 **레코드 하나가 파티션을 멈춘다**: 시작 코드 컨슈머를 돌리고, 다른 파티션은 멀쩡한데 한 파티션의 랙만 쌓이는 것을 본다(`max_partition_stall_seconds`)
- 💀 **줄을 멈추지 마라**: 이제 `FraudCheck`가 가끔 일시적으로 실패한다. 일시 오류는 재시도 토픽으로 다시 시도하고, 영구 오류는 에러를 헤더에 담아 DLQ로 보낸다. SLO: 결과에 포이즌 0건, DLQ가 ledger의 포이즌과 정확히 일치(누락 0, 과잉 0), 일시 오류는 결국 모두 반영, 멈춘 파티션 없음
- 🗺️ **로그 대신 큐**: 같은 일을 Share Group(KIP-932, `KafkaShareConsumer`)으로 돌린다. 파티션 6개에 컨슈머 12개, 레코드 단위 확인(accept, release, reject), 직접 짠 재시도 코드 대신 전달 횟수 제한. L3의 프로토콜 비교처럼 처리량, 순서, 포이즌 처리를 컨슈머 그룹과 나란히 비교한다.
- 🔵 **DLQ는 브로커에게** (L8-5): Share Group의 dead letter를 브로커가 직접 쓴다(KIP-1191). 포이즌이 온 그대로 남도록 그룹 설정, 토픽 설정, 토픽 이름을 맞춘다
- 🧠 Share Group을 쓰면 안 되는 경우는? (힌트: L3의 플레이어 상태)

### Act 2가 실습 환경에 더하는 것

- **Confluent Schema Registry**: 스키마를 `_schemas` 토픽에 저장한다. 그래서 브로커 장애가 Registry 장애로도 이어질 수 있다. 학습자는 Confluent REST API와 wire format만 쓰며, Apicurio와 Karapace도 같은 것을 구현한다
- **레벨별 구성 요소**: `level.yaml`에 `needs: [schema-registry]`를 두고, `quest`는 레벨에 필요한 것만 띄운다. Act 3, 4에서 Connect, RustFS, Flink가 붙어도 16 GB Codespace 예산 안에 머물게 하는 장치다
- **생성기 v1**: Avro 인코딩, 스키마 버전 1~3, 세 종류의 포이즌
- **referee**: Registry로 디코딩하고, DLQ를 ledger의 포이즌과 비교하고, 어떤 스키마 등록이 성공했는지 채점한다
- **카오스**: `kill_registry`

---

## Act 3. 레이크하우스로: Kafka → Iceberg ✅ 플레이 가능

> 책 9장(데이터 파이프라인, Kafka Connect)을 현재 방식으로 확장한다. 2026년 현업에서 스트리밍 데이터가 도착하는 곳은 대부분 레이크하우스 테이블이다.

스토리: 분석팀은 더 이상 토픽을 읽고 싶어 하지 않는다. 테이블을 원한다. 학습자는 스튜디오의 Iceberg 수집 담당이 된다. Act SLA: *토픽의 모든 이벤트는 5분 안에 테이블에 정확히 한 번 보이고, 운영 DB의 변경은 하나도 놓치지 않는다.*

| 레벨 | 책 | 배우는 것 | 보스전 |
|---|---|---|---|
| L9 토픽을 테이블로 | 9장 | Iceberg 구조(메타데이터, 매니페스트, 스냅샷), REST 카탈로그, Kafka Connect Iceberg Sink와 exactly-once 커밋, hidden partitioning, 새 컬럼으로 이어지는 스키마 진화 | 스키마가 바뀌는 중에 Connect 워커가 커밋 도중 죽는다 |
| L10 작은 파일 지옥 | 2026 실무 | 커밋 주기와 파일 수, 컴팩션(직접 짠 Java 잡과 Spark), 스냅샷 만료, 과거 파티션에 늦게 도착하는 데이터 | 작은 파일 수천 개와 늦은 이벤트로 조회 SLO가 깨진다. 한 행도 잃지 않고 고친다 |
| L11 운영 DB를 따라가라 | 9장 + Debezium | 논리 복제, 스냅샷, tombstone, outbox 패턴, Iceberg 변경 로그 테이블과 upsert 비교 | 멈춘 커넥터의 replication slot이 DB 디스크를 채운다 |

Act 3 레벨은 대부분 설정(커넥터, 테이블, 카탈로그)이고, Java 프로그램은 두 개다. 테이블 유지보수 잡(L10)과 outbox 작성기(L11). `quest`는 카탈로그로 테이블을 읽어 ledger와 비교해 채점한다.

### L9. 토픽을 테이블로

- 🟢 **메타데이터를 읽어라**: DuckDB로 REST 카탈로그에 테이블을 만들고 몇 행을 두 번 넣은 뒤, RustFS 콘솔에서 `metadata.json` → manifest list → manifest → Parquet 파일로 이어지는 사슬을 따라간다. 세 번째 insert가 무엇을 더할지 예측한다
- 🔵 **토픽을 테이블로**: Iceberg Sink용 `KafkaConnector`를 작성한다. `game.events`(Avro, 스키마 v2)를 `studio.game_events`로, `day(event_time)` 파티션(hidden partitioning)으로 적재한다. ledger 대비 누락·중복 행과 신선도(가장 최근 행의 나이, 5분 SLA)로 채점한다
- 💀 **커밋 도중 워커가 죽는다**: sink가 커밋하는 중에 `quest`가 Connect 파드를 죽이고, 게임 서버는 스키마 v3(L7의 `price`가 `amount`를 대체)로 넘어간다. 테이블은 모든 이벤트를 정확히 한 번 유지하고, 실패 대신 새 컬럼이 생겨야 한다. sink의 exactly-once 커밋(오프셋을 Iceberg 커밋에 함께 저장)과 스키마 진화를 켜야만 통과한다
- 🧠 목적지가 Kafka가 아닌데 sink는 어떻게 오프셋과 데이터를 원자적으로 커밋하나? 두 writer가 동시에 커밋하면 Iceberg의 낙관적 동시성은 무엇을 하나?

### L10. 작은 파일 지옥

- 🟢 **파일을 세어라**: sink 커밋 주기를 10초와 5분으로 돌려 보고 DuckDB 메타데이터 함수로 데이터 파일, 매니페스트, 스냅샷 수를 센다. 신선도와 시간당 파일 수를 표로 만든다
- 🔵 **유지보수 잡을 써라 (Java)**: Iceberg Java core API로 오래된 스냅샷을 만료하고, 매니페스트를 다시 쓰고, 한 파티션의 작은 파일을 합친다(읽어서 한 파일로 쓰고 `newRewrite`로 커밋). sink는 계속 커밋하므로 충돌은 재시도해야 하고 절대 잃으면 안 된다. 파티션당 파일 수, ledger 대비 행 수, 남은 스냅샷으로 채점한다
- 🗺️ **같은 일을 Spark로**: 일회성 Spark 잡에서 `CALL system.rewrite_data_files`를 돌리고 직접 짠 잡과 비교한다(시간, 메모리, 작업 분할, 충돌 처리). 팀에 Spark(또는 관리형 서비스)가 필요한 때를 적는다
- 💀 **피크 타임의 늦은 데이터**: 늦은 이벤트가 과거 파티션에 들어오고(생성기의 late 다이얼), 커밋 주기는 짧고, 분석팀의 고정 쿼리는 SLO 안에 답해야 한다. 신선도와 조회 SLO를 함께 지키고, 행은 하나도 잃지 않는다
- 🧠 copy-on-write와 merge-on-read 삭제의 차이는? Iceberg v3의 deletion vector는 무엇을 바꾸나?

### L11. 운영 DB를 따라가라

- 🟢 **스냅샷, 그다음 스트림**: 랩의 `studio` DB에 Debezium을 띄우고 초기 스냅샷과 이후의 실시간 변경(삭제와 tombstone 포함)을 지켜본다
- 🔵 **변경 로그 테이블**: 모든 변경을 append-only Iceberg 테이블에 쌓고, DuckDB 뷰로 "키별 최신 행"을 조회한다. 뷰가 원천 테이블과 일치하는지로 채점한다
- ➡️ **Upsert**는 Act 4(L13)로 옮겼다. Apache Iceberg Sink에는 아직 upsert 모드가 없고(1.12 확인), Flink는 Iceberg upsert를 직접 쓴다
- 🔵 **Outbox (Java)**: 주문과 그 이벤트를 한 DB 트랜잭션에 저장하는 구매 서비스를 쓰고, Debezium의 outbox event router로 이벤트를 내보낸다. L5처럼 채점한다. 모든 구매가 `game.purchases`에 정확히 한 번, 롤백된 주문은 하나도 없어야 한다
- 💀 **디스크를 먹은 slot**: 쓰기가 몰리는 동안 커넥터가 멈추고, replication slot이 WAL을 붙잡아 DB의 작은 볼륨이 찬다. slot lag로 감지하고, 변경을 잃지 않고 복구하고, `max_slot_wal_keep_size`와 heartbeat 중 무엇을 쓸지 결정한다
- 🧠 `updated_at`으로 테이블을 폴링하면 안 되는 이유는? 무엇을 잃나?
- 🔵 **전화번호는 아무도 필요 없다** (L11-6): accounts 테이블에는 이메일과 전화번호가 있고, 물려받은 파이프라인은 싱크에서만 가린다. 소스에서 가려야 한다. 필요 없는 값은 빼고, 이메일은 사람 수를 셀 수 있게 솔트 해시로 가명화한다. 모든 레코드와 행에서 원문을 찾고, 가명이 일관되고 추측할 수 없는지로 채점한다
- 💀 **아무도 알리지 않은 컬럼** (L11-7): 실행 도중 백엔드가 실명 컬럼을 추가한다. 숨길 컬럼 목록은 새고, 내보낼 컬럼 목록은 막는다

### Act 3이 랩에 더하는 것

- **Kafka Connect**: Strimzi `KafkaConnect` 워커 하나. Iceberg Sink(Maven Central의 `iceberg-kafka-connect`)와 Debezium을 넣은 이미지를 Dockerfile로 빌드해 `k3d image import`로 넣으므로 레지스트리가 필요 없다
- **RustFS**(S3 호환 객체 저장소. MinIO 커뮤니티판은 더 이상 유지되지 않는다), **Lakekeeper**(Iceberg REST 카탈로그, DB는 랩의 PostgreSQL), 학습자 조회용 **DuckDB**, L10 비교 때만 도는 **Spark** 이미지
- **referee**: 카탈로그로 Iceberg 테이블을 읽어(iceberg-go) ledger나 원천 DB와 비교한다
- **카오스**: `kill_connect`, `pause_connector`, 가득 찰 수 있는 DB 볼륨

---

## Act 4. 실시간 대시보드: 스트림 처리 ✅ 플레이 가능

### L12. 시간은 하나가 아니다 · 📖 14장 + Flink SQL

- **🆕 2026**: Flink 2.x, Flink SQL 윈도우 TVF, watermark, Kafka 소스, `upsert-kafka`, changelog 모드
- **📕→🆕 달라진 점**: 책 14장은 Kafka Streams 중심. 이 레벨은 Flink SQL로 하고, Kafka Streams는 🧠 비교로만 다룬다
- **다이얼**: `late_ratio`, `late_max_delay_ms`
- **퀘스트**
  - 🔵 10초 윈도우별 이벤트 수를 처리 시간이 아니라 이벤트 시간으로 센다 (최대 3초 늦는 이벤트 포함, 닫힌 윈도우를 원장과 비교)
  - 🗺️ 같은 대시보드를 Kafka Streams로: 상태, grace, suppress, 운영 비교
  - 💀 이벤트가 최대 30초 늦게 온다. watermark만으로는 정확도와 15초 반영 지연을 함께 지킬 수 없다. 갱신형 집계와 `upsert-kafka`로 결과를 고쳐 쓴다
- **랩**: Flink 세션 클러스터(JobManager, SQL Gateway, TaskManager). quest가 학습자의 `.sql`을 SQL Gateway로 제출한다

### L13. 상태를 지켜라 · Flink 운영

- **🆕 2026**: 체크포인트 / 세이브포인트, Kafka 싱크 exactly-once(2PC), 백프레셔, 병렬도와 파티션, Flink → Iceberg
- **퀘스트**
  - 🔵 체크포인트도 기본 키도 없으면 Iceberg에 아무것도 커밋되지 않는다. 체크포인트를 켜고 `studio.player_activity`에 upsert한다 (L11에서 옮겨 온 upsert 퀘스트)
  - 🗺️ 병렬도 1, 2, 6으로 바꿔 가며 백프레셔, 쉬는 소스 리더, 체크포인트 시간을 비교한다
  - 💀 TaskManager가 두 번 죽는다. 결과는 정확해야 하고, 신선도 90초와 스냅샷 8개 예산 안에 들도록 체크포인트 간격을 정한다
  - (세이브포인트 업그레이드는 🟢 튜토리얼에서 손으로 해 보고, CDC temporal join은 L14 이후 과제로 남긴다)

### L14. 이상한 플레이어 · 실시간 탐지

- **생성기**: v4의 봇, 결제 어뷰징 플레이어 주입
- **퀘스트**
  - 🔵 1분에 다섯 번 넘게 이기는 봇을 Flink SQL로 찾아 `alerts.players`로 (정밀도와 재현율로 채점)
  - 🗺️ Apache Fluss 같은 스트리밍 스토리지가 레이크하우스 앞단에서 무엇을 해결하려 하나
  - 💀 20초 뒤 카드 도용 테스트(최저가 아이템 반복 구매)가 시작된다. 치터마다 알림 한 번, 증거 후 20초 안에 (hopping 윈도우와 중복 제거)

---

## Act 5. 플랫폼 오너: 운영 · 📖 10~13장 ✅ 플레이 가능

### L15. 보이게 하라 · 📖 13장 모니터링

- **🆕 2026**: KIP-714(클라이언트 메트릭을 브로커로), 시간 기준 랙, 4.4의 group-coordinator 메트릭 변경
- **퀘스트**
  - 🔵 Prometheus 알림 규칙. 퀘스트 러너가 일으키는 장애 3종(컨슈머 정체, 프로듀서 중단, 브로커 다운)을 알맞은 `incident` 라벨로 1분 안에 잡고, 오탐은 0
  - 🗺️ KIP-714 클라이언트 메트릭이 오늘의 장애 중 무엇을 더 빨리 보여 줄까
  - 💀 장애 5종(컨슈머 그룹 소멸, 핫 파티션 추가). 랙을 "메시지 수"로 보면 소멸과 정체를 구분하지 못한다. 시간 기준 랙과 멤버 수로 가른다
- **랩**: Strimzi Extra Metrics, Prometheus, Grafana (`make monitoring`)

### L16. 이웃을 지켜라 · 📖 11장 보안

- **퀘스트**
  - 🔵 팀별 SASL/SCRAM 계정과 최소 권한 ACL을 KafkaUser로 구성. quest가 팀별 로그인으로 읽기·쓰기 7가지를 시도해 허용·거부를 확인
  - 🗺️ mTLS, OAuth/OIDC, 외부 인가 엔진 비교
  - 💀 분석팀의 100 MB 백필이 라이브 트래픽과 겹친다. 쓰기는 쿼터 2 MB/s 안에, live-ops 지연은 1초 안에
- **랩**: SCRAM 리스너(30096, 내부 9095), simple 인가, User Operator (`make security`, 브로커가 한 번 재시작)

### L17. 브로커를 늘려라 · 📖 12장 관리 + Strimzi Cruise Control

- **🆕 2026**: Strimzi `KafkaRebalance`(Cruise Control), 복제 throttle, 선호 리더 선출, 브로커 동적 설정
- **퀘스트**
  - 🔵 트래픽이 세 배가 되어 브로커 4번을 추가한다. 새 브로커는 빈 채로 들어오므로 `KafkaRebalance`(add-brokers)로 레플리카의 15% 이상을 옮긴다. 이동 중 유실·중복 0
  - 🗺️ 재시작 없이 바꿀 수 있는 브로커 설정과 없는 설정
  - 💀 이벤트가 끝나 브로커 4번을 뺀다. Strimzi는 레플리카가 남은 브로커를 지우지 않으므로 먼저 비운다(remove-brokers). throttle과 선호 리더 선출은 가이드와 퀴즈에서 다룬다 (CI에서 p99를 안정적으로 재현하기 어려워 채점에서 뺐다)

### L18. 디스크가 모자라 · 📖 12장 관리 + 오브젝트 스토리지

- **🆕 2026**: Tiered Storage(KIP-405)와 4.4의 delayed upload(KIP-1241), Diskless(KIP-1150, 채택됐지만 정식 Kafka에는 아직 없음), WarpStream / AutoMQ / Aiven Inkless
- **퀘스트**
  - 🔵 game.events의 절반 이하만 브로커 디스크에 남기고, 처음부터 모든 이벤트를 다시 읽을 수 있어야 한다. 보존 기간을 줄이면 유실로 실패하고, 세그먼트 롤링과 로컬 보존으로 풀어야 한다
  - 🗺️ 우리 트래픽 기준으로 "로컬 디스크 + 복제" vs "Tiered" vs "Diskless" 비용과 지연 비교표
  - 💀 보존 30일, 로컬 30% 이하, 세그먼트 복사 도중 브로커 1번 크래시. 유실 0
- **랩**: Aiven S3 플러그인을 넣은 브로커 이미지, RustFS 버킷 `tiered` (`make tiered-storage`, 브로커가 한 번 재시작). 채점은 ListOffsets의 earliest-local(-4)로 로컬 비율을 잰다

### L19. 리전이 사라졌다 · 📖 10장 미러링

- **퀘스트**
  - 🔵 KafkaMirrorMaker2로 DR 클러스터에 game.events를 같은 이름으로 복제 (IdentityReplicationPolicy). 페일오버 후 유실 0
  - 🗺️ 클러스터 링킹, 스트레치 클러스터, 액티브-액티브 비교
  - 💀 리전 소실 후 live-ops가 같은 그룹으로 DR에서 이어 읽는다. 건너뜀 0, 재처리 1,000건 이하 (체크포인트 오프셋 동기화). 게임 중 리더 브로커 크래시
  - 💀 액티브-액티브: 두 리전이 모두 쓰고 `KafkaMirrorMaker2` 두 개가 서로에게 복제한다. 게임 중 studio 리전이 20초 끊겼다 돌아와도 각 리전이 모든 이벤트를 한 번씩 가져야 한다 (양방향 identity 명명은 루프, 기본 정책은 복사본에 접두사)
  - 🗺️ 단방향 페일오버 뒤의 failback 런북
- **랩**: 두 번째 Strimzi 클러스터 `dr` (노드 1개, `localhost:30192`, `make dr`)

---

## 최종 레이드: Partition Studio 실시간 플랫폼 ✅ 플레이 가능

새 스타터 코드 없이 학습자가 앞 레벨에서 직접 만든 코드를 시즌 런칭 밤의 트래픽과 동시다발 장애 속에서 다시 돌린다.

- 💀 L20-1: L5 프로세서. 1.5배 물량, 인스턴스 정지·크래시, 트랜잭션 도중 리더 브로커 사망. 유실·중복 0
- 💀 L20-2: L8 컨슈머. 포이즌, 불안정한 사기 탐지 서비스, 인스턴스 크래시, 브로커 크래시. 파티션 정체 25초 이하 (크래시한 브로커가 그룹 코디네이터면 커밋이 새 코디네이터를 기다린다)
- 💀 L20-3: L14 탐지 SQL. 어뷰저 급증 → 브로커 크래시 → 봇 두 배. 정밀도 0.95, 재현율 0.9, 지연 60초 이하 (크래시 동안 리더 선출이 워터마크를 붙잡는다)
- 💀 L20-4: L15 알림 규칙. 장애 다섯 가지를 다른 순서로. 놓침 0, 오탐 0, 60초 안에 감지
- 🗺️ L20-5: 산출물: 아키텍처 문서, ADR, 블레임리스 포스트모템
- 처음 구상한 "30분 무작위 장애 혼합"은 CI에서 재현 가능하게 채점하기 어려워, 고정된 장애 조합 네 판으로 바꿨다

---

## 진행 순서와 생성기 버전

| Act | 필요한 생성기 | 추가 구성 요소 |
|---|---|---|
| 1 | v0 (완료) | Kafka, PostgreSQL |
| 2 | v1: Avro + Schema Registry, 스키마 v1~v3 (완료) | Schema Registry |
| 3 | v2: PostgreSQL 마스터 데이터 (완료, L11의 players 테이블) | RustFS, Lakekeeper, Kafka Connect |
| 4 | v4 이상 행동 (완료, L14의 봇·어뷰저). v3 트래픽 곡선은 따로 만들지 않고, 퀘스트 중간에 `set_dials`로 rate와 비율을 바꾼다 | Flink |
| 5 | 추가 없음 | Prometheus, Grafana, SCRAM·ACL·쿼터, Cruise Control (Strimzi), 브로커 1대 추가, Tiered Storage (RustFS), DR 클러스터 + MirrorMaker 2 |
