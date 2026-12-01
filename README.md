# Kafka 푸시 발송 실습

Java 18 · Apache Kafka 4.4.0 · KRaft 단일 브로커로 만드는 로컬 푸시 시스템이다. 실제 휴대폰으로 발송하지 않으며 `MockPushApi`가 외부 발송 업체 역할을 한다.

## 처리 흐름

```mermaid
flowchart TD
    P[PushRequestProducer] --> K[push-request]
    K --> C[PushRequestConsumer]
    C --> L[TPS 허가 대기]
    L --> H[PushService HTTP 호출]
    H --> R{응답 결과}
    R -->|성공| O[해당 건의 다음 오프셋 커밋]
    R -->|일시 오류 · 시도 횟수 남음| B[200ms · 400ms 대기]
    B --> L
    R -->|영구 오류 · 3회 실패| D[push-request-dlq 저장]
    D -->|저장 ACK 확인| O
    D -->|저장 실패| S[컨슈머 중단 · 재시작 시 재처리]
```

| 파일 | 역할 |
| --- | --- |
| `config/PushConfig.java` | 브로커, 토픽, 그룹, TPS, API 주소 설정 |
| `producer/PushRequestProducer.java` | 사용자 ID를 key, 문구를 value로 발행. 요청마다 UUID 헤더 부여 |
| `consumer/PushRequestConsumer.java` | TPS 제어, 재시도, DLQ 전달, 건별 커밋, 종료 처리 |
| `service/PushRateLimiter.java` | 호출 허가 사이에 최소 간격 유지. 100 TPS이면 10ms |
| `service/PushService.java` | UTF-8 HTTP POST와 응답 확인 |
| `producer/DeadLetterPublisher.java` | 원본 key/value와 실패 정보를 DLQ에 저장 |
| `mock/MockPushApi.java` | 실패 응답, 중복 제거, 수신 TPS 측정용 로컬 서버 |
| `admin/PushTopicAdmin.java` | 토픽 생성, 삭제/재생성, 오프셋 0 검증 |
| `org/example/Main.java` | 별도 토픽을 사용하는 전체 통합 데모 |

## 한 번에 실행

Docker Desktop을 실행하고 JDK 18을 설치한 뒤 프로젝트 루트의 PowerShell에서 실행한다.

```powershell
.\scripts\run-demo.ps1
```

스크립트가 브로커 준비 → 토픽 생성 → 자동 테스트 → 통합 데모를 차례로 실행한다. Kafka 컨테이너는 이후 실습을 위해 실행 상태로 둔다.

직접 실행할 경우:

```powershell
docker compose -f docker-push-compose.yml up -d --wait push-kafka
.\gradlew.bat initPushTopics
.\gradlew.bat test runDemo
```

`Main`은 고유한 `push-test-<UUID>` 토픽, DLQ, 그룹을 만든다. 정상 120건, 두 번 실패한 뒤 성공하는 1건, 3회 실패하는 1건, HTTP 400인 1건을 처리한다.

| 검증 항목 | 기대 결과 |
| --- | --- |
| 원본 요청 | 123건 |
| 발송 성공 | 121건 |
| DLQ | 2건 |
| HTTP 시도 | 127회, 재시도 포함 |
| 추가 재시도 | 4회 |
| TPS | 수신 측 최근 1초 최대 건수가 설정 한도 이하 |
| 인코딩 | 한글, 이모지, `&`, `+`, `=`가 원문과 일치 |
| 커밋 | 모든 요청 파티션의 커밋 위치가 끝 오프셋과 일치 |
| 초기화 | 테스트 토픽 재생성 후 모든 파티션의 시작/끝 오프셋이 0 |

성공 시 테스트 그룹/토픽을 제거한다. 실패 시 진단용 테스트 토픽을 남긴다. 기존 `push-request`와 DLQ 데이터는 데모에서 지우지 않는다.

## 따로 실행하며 공부하기

브로커와 토픽을 준비한 뒤 터미널을 세 개 열어 순서대로 실행한다.

```powershell
# 터미널 1: 외부 발송 업체 역할
.\gradlew.bat runMockApi

# 터미널 2: Kafka에서 읽어서 발송
.\gradlew.bat runConsumer

# 터미널 3: 발송 요청 120건 적재
.\gradlew.bat sendPush -Ppush.count=120
```

IntelliJ에서는 제공된 `Main UTF-8`, `Push Mock API`, `Push Consumer`, `Push Producer` 실행 구성을 사용할 수 있다. Gradle 프로젝트를 다시 불러오고 콘솔 인코딩을 UTF-8로 설정한다. 정상 종료 시 컨슈머는 `wakeup()`으로 poll을 깨우고 연결을 닫는다. 강제 프로세스 종료에서는 종료 훅 실행이 보장되지 않는다.

## 실패와 커밋 규칙

- HTTP 408, 429, 5xx 또는 네트워크 I/O 오류: 최초 호출을 포함해 최대 3회 시도한다. 대기 시간은 200ms, 400ms다.
- 나머지 비성공 HTTP 상태: 재시도 없이 DLQ에 보관한다.
- 사용자 ID/문구가 없으면 HTTP를 호출하지 않고 DLQ에 보관한다.
- 성공하거나 DLQ 저장 ACK를 받은 건만 `offset + 1`을 커밋한다.
- DLQ 저장 또는 커밋 실패 시 컨슈머를 중단한다. 같은 객체에서 다음 poll을 허용하지 않아 미처리 요청을 건너뛰지 않는다.
- 인터럽트/종료 요청을 발송 실패로 간주해 DLQ에 보내지 않는다.

DLQ는 원래 key/value를 보존하고 `request-id`, `original-topic`, `original-partition`, `original-offset`, `attempts`, `error`, 해당되는 경우 `http-status`를 헤더에 넣는다.

```powershell
docker compose -f docker-push-compose.yml exec push-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server push-kafka:29092 --topic push-request-dlq --from-beginning --property print.key=true --property print.headers=true
```

이 명령은 계속 기다리므로 확인 후 Ctrl+C로 종료한다. DLQ 자동 재발행은 하지 않는다. 원인을 해결한 뒤 대상 요청을 확인하여 다시 발행한다.

## TPS와 중복 처리의 범위

TPS 제한을 호출하는 위치는 **컨슈머의 HTTP 호출 직전**이다. 재시도도 한도에 포함된다. 같은 JVM의 컨슈머들은 하나의 제한기를 공유한다. 다른 JVM/서버로 컨슈머를 늘리면 전체 100 TPS가 유지되지는 않는다. 여러 프로세스에 걸친 업체 전체 한도는 별도 공유 제한기 또는 프로세스별 한도 배분이 필요하다.

100 TPS는 최대 호출 허가 속도다. HTTP 왕복 시간과 건별 커밋 때문에 실제 처리량은 더 낮을 수 있다. `max.poll.records=5`, HTTP 타임아웃 5초, `max.poll.interval.ms=300000`으로 재시도 중에도 다음 poll까지의 시간을 제한한다. 네트워크 지연에 따라 업체의 실제 수신 시점은 달라질 수 있다.

HTTP 발송과 Kafka 커밋은 하나의 트랜잭션이 아니다. API 성공 직후 커밋 전에 종료되면 재처리될 수 있다. 프로듀서가 만든 `request-id`를 HTTP `Idempotency-Key`로 전달하며 Mock API는 같은 ID의 성공 요청을 중복 접수하지 않는다. 실제 업체도 해당 키를 지원해야 동일한 효과가 있다. Mock의 중복 기록은 메모리에만 있어 서버 재시작 시 사라진다. DLQ 저장과 원본 커밋 사이의 장애로 DLQ에도 중복이 생길 수 있다.

## 설정

| Gradle 속성 | 기본값 | 의미 |
| --- | --- | --- |
| `-Ppush.bootstrap=localhost:19092` | `localhost:19092` | Kafka 접속 주소 |
| `-Ppush.topic=push-request` | `push-request` | 원본 토픽 |
| `-Ppush.dlq=push-request-dlq` | `push-request-dlq` | 실패 토픽 |
| `-Ppush.group=push-worker` | `push-worker` | 컨슈머 그룹 |
| `-Ppush.api=http://127.0.0.1:18080/push` | 같은 주소 | HTTP 발송 API |
| `-Ppush.tps=100` | `100` | JVM당 최대 호출 허가 속도, 양수 |
| `-Ppush.count=120` | `10` | `sendPush` 발행 건수 |

Java를 직접 실행하면 같은 이름의 `-Dpush.*` VM 옵션을 사용한다. 데모는 별도의 토픽/그룹/API 주소를 자동으로 사용한다.

## 실습 데이터와 오프셋 초기화

발행 중인 프로듀서와 컨슈머를 먼저 종료하고 실행한다.

```powershell
.\gradlew.bat resetPushTopics
```

**설정된 원본 토픽과 DLQ의 모든 메시지를 삭제한다.** 토픽을 삭제/재생성하여 각 파티션의 시작/끝 오프셋을 0으로 만든다. 파티션 수, 복제본 배치, 토픽별 설정을 보존한다. 로컬 `localhost:19092` 또는 `127.0.0.1:19092`에서만 허용하고 할당된 활성 컨슈머가 발견되면 중단한다. 검사와 삭제 사이에 새 클라이언트를 시작하지 않는다.

토픽 오프셋 0과 컨슈머 그룹의 커밋 값은 다른 개념이다. 삭제한 토픽의 커밋은 브로커에서 정리되며, 커밋이 없는 컨슈머는 `earliest` 정책으로 새 토픽의 0부터 읽는다.

브로커만 종료하고 데이터는 보존하려면:

```powershell
docker compose -f docker-push-compose.yml down
```

## 자동 테스트

```powershell
.\gradlew.bat test
```

Kafka 브로커 없이 Kafka의 `MockConsumer`/`MockProducer`로 커밋 경계, 재시도, DLQ 장애, 종료를 검증한다. TPS 테스트는 실제 시간과 여러 스레드를 사용하고, HTTP 테스트는 로컬 서버를 띄워 UTF-8과 중복 접수를 검증한다. 브로커를 사용하는 종단 검증은 `runDemo`로 분리했다.

오프셋/종료 동작 참고: [Kafka 4.4 KafkaConsumer 공식 문서](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html).
