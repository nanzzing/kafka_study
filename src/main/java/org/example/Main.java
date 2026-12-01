package org.example;

import admin.PushTopicAdmin;
import config.PushConfig;
import consumer.PushRequestConsumer;
import mock.MockPushApi;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import producer.PushRequestProducer;
import service.PushService;
import util.ConsoleEncoding;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

// 실행 한 번으로 정상 처리 → 재시도 → DLQ → 커밋 → 오프셋 0 초기화까지 검증한다.
public class Main {
    // 데모 전체를 실행하는 진입점이다. 이 과정에서는 기존 실습 토픽 대신 실행별 임시 토픽을 사용한다.
    public static void main(String[] args) throws Exception {
        // 콘솔에 출력하는 한글 로그를 UTF-8로 맞춘다.
        ConsoleEncoding.configure();
        // 동시에 실행하거나 여러 번 실행해도 데이터가 섞이지 않도록 실행마다 새 식별자를 만든다.
        String runId = UUID.randomUUID().toString();
        // 이번 실행의 원본 요청을 담을 임시 토픽 이름이다.
        String topic = "push-test-" + runId;
        // 이번 실행의 실패 요청만 보관할 임시 DLQ 이름이다.
        String dlq = topic + "-dlq";
        // 이전 실행의 커밋 위치에 영향받지 않는 새 컨슈머 그룹을 만든다.
        String group = topic + "-worker";
        System.out.println("Demo topics: " + topic + ", " + dlq);
        // 컨슈머와 프로듀서를 시작하기 전에 두 임시 토픽을 생성한다.
        PushTopicAdmin.ensureTopics(topic, dlq);

        // 빈 포트에 Mock API를 띄운다. 블록이 끝나면 서버와 스레드도 자동으로 닫힌다.
        try (MockPushApi api = MockPushApi.start(0)) {
            // 일시 장애를 재현한다. 컨슈머가 같은 요청 ID로 두 번 재시도하면 최종 성공해야 한다.
            api.failNext("retry-user", 2, 503); // 세 번째 호출에서 성공
            api.failNext("failed-user", 3, 503); // 재시도 소진 후 DLQ
            api.failNext("invalid-user", 1, 400); // 재시도 없이 DLQ
            // 아직 처리·커밋 완료를 확인하지 못한 요청을 사용자 ID → 문구 형태로 관리한다.
            Map<String, String> pending = new LinkedHashMap<>();

            // 정상 요청 120건에 한글, 이모지, 폼 특수문자를 넣어 내용 보존도 함께 검사한다.
            for (int i = 1; i <= 120; i++) pending.put("user-" + i, "테스트 푸시 " + i + " & + = 안녕 😀");
            pending.put("retry-user", "일시 실패 후 성공");
            pending.put("failed-user", "최종 실패 보관");
            pending.put("invalid-user", "잘못된 요청 보관");
            // pending은 완료 시 줄어들기 때문에 원본 문구 검증용으로 변경 불가능한 복사본을 남긴다.
            Map<String, String> expected = Map.copyOf(pending);

            // 이번 실행의 그룹·토픽과 임시 Mock 주소를 사용하는 실제 컨슈머를 만든다.
            try (PushRequestConsumer worker = new PushRequestConsumer(group, "earliest",
                    new PushService(api.getApiUrl()), topic, dlq)) {
                // 컨슈머가 파티션을 할당받고 읽기 위치를 정한 뒤에 테스트 요청을 전송한다.
                worker.awaitAssignment(Duration.ofSeconds(30));

                try (PushRequestProducer producer = new PushRequestProducer(topic)) {
                    // 일반 요청 120건과 오류 시나리오 3건, 합계 123건을 저장한다.
                    for (var request : pending.entrySet()) producer.send(request.getKey(), request.getValue());
                }
                // 데모의 반복 처리 구간이 끝없이 이어지지 않도록 기준 기한을 둔다. 개별 호출의 제한 시간도 별도로 있다.
                long deadline = System.nanoTime() + Duration.ofMinutes(2).toNanos();
                // 미완료 요청이 있고 기한이 남아 있는 동안 배치를 계속 처리한다.
                while (!pending.isEmpty() && System.nanoTime() < deadline) {
                    // 정상 반환된 배치의 각 건은 발송 또는 DLQ 저장과 원본 커밋까지 완료된 상태다.
                    for (ConsumerRecord<String, String> record : worker.pollAndProcess(Duration.ofSeconds(1))) {
                        // 사용자 ID와 문구가 모두 이번 요청과 일치하는 경우에만 미완료 목록에서 제거한다.
                        pending.remove(record.key(), record.value());
                    }
                }
                // 기한까지 한 건이라도 남았으면 데모를 실패 처리한다.
                require(pending.isEmpty(), "Unprocessed requests: " + pending.keySet());
                // 정상 120건과 재시도 후 성공 1건이 API 성공으로 끝나야 한다.
                require(worker.getSentCount() == 121, "Expected 121 successful records");
                // 재시도 소진 1건과 HTTP 400인 1건은 DLQ에 저장되어야 한다.
                require(worker.getDeadLetterCount() == 2, "Expected 2 dead letters");
                // 일시 실패 요청과 최종 실패 요청에서 각각 두 번씩, 총 네 번의 추가 시도가 있어야 한다.
                require(worker.getRetryCount() == 4, "Expected 4 retries");
                // 처리 건수만 믿지 않고 브로커에 저장된 실제 그룹 커밋 위치를 조회한다.
                verifyCommitted(topic, group);
            }

            // 123개 원본 요청에 추가 재시도 4회를 더하면 HTTP 호출은 127회다.
            require(api.getReceivedCount() == 127, "Expected 127 HTTP attempts");
            // Mock API가 중복 ID를 제거하고 성공으로 접수한 실제 건수를 확인한다.
            require(api.getAcceptedCount() == 121, "Expected 121 accepted pushes");
            // 허가 속도뿐 아니라 수신 서버가 관측한 최근 1초 최대 요청 수도 한도를 지켰는지 확인한다.
            require(api.getPeakTps() <= PushConfig.MAX_TPS, "API TPS limit exceeded");
            // 수신 이력의 모든 문구를 원본과 비교해 HTTP 폼 변환 중 한글·특수문자가 손상되지 않았는지 검사한다.
            require(api.getHistory().stream().allMatch(r -> r.message().equals(expected.get(r.userId()))),
                    "UTF-8 payload mismatch");
            // 실패 건수 외에 DLQ에 실제 저장된 레코드와 시도 횟수 헤더도 확인한다.
            verifyDeadLetters(dlq);
            System.out.printf("DEMO PASSED: records=123, sent=121, dlq=2, attempts=127, peak TPS=%d/%d%n",
                    api.getPeakTps(), PushConfig.MAX_TPS);
        // 검증에 실패하면 Kafka에 남은 데이터를 조사할 수 있도록 임시 토픽을 지우지 않는다.
        } catch (Exception failure) {
            System.err.println("Demo failed. Keeping diagnostic topics: " + topic + ", " + dlq);
            throw failure;
        }

        // 성공한 테스트 토픽만 비우고 시작/끝 오프셋이 모두 0인지 검증한다.
        // 기존 실습 토픽이 아니라 이번 실행의 임시 원본 토픽만 삭제·재생성한다.
        PushTopicAdmin.reset(topic);
        // 임시 DLQ도 재생성해 각 파티션의 시작/끝 오프셋이 0임을 검증한다.
        PushTopicAdmin.reset(dlq);
        // 관리 작업이 끝나면 Admin 연결을 자동으로 닫는다.
        try (Admin admin = PushTopicAdmin.connect()) {
            // 종료된 이번 데모의 컨슈머 그룹을 제거한다. 일반 실습 그룹은 대상이 아니다.
            admin.deleteConsumerGroups(List.of(group)).all().get(15, TimeUnit.SECONDS);
            // 초기화 검증까지 끝난 임시 토픽 두 개를 정리한다.
            admin.deleteTopics(List.of(topic, dlq)).all().get(15, TimeUnit.SECONDS);
        }
        System.out.println("DEMO COMPLETE: test offsets verified at 0; temporary topics/group removed");
    }

    // 각 파티션의 끝 위치와 해당 그룹의 커밋 위치를 비교한다. 같으면 데모 요청을 모두 커밋한 것이다.
    private static void verifyCommitted(String topic, String group) throws Exception {
        // 관리 작업이 끝나면 Admin 연결을 자동으로 닫는다.
        try (Admin admin = PushTopicAdmin.connect()) {
            // 현재 토픽의 모든 파티션 번호를 알아내기 위해 메타데이터를 조회한다.
            var description = admin.describeTopics(List.of(topic)).allTopicNames()
                    .get(10, TimeUnit.SECONDS).get(topic);
            // 파티션마다 최신 끝 오프셋을 요청할 조회 맵을 준비한다.
            Map<TopicPartition, OffsetSpec> latest = new LinkedHashMap<>();
            // 토픽의 파티션 수를 하드코딩하지 않고 실제 메타데이터에 있는 파티션을 모두 검사한다.
            description.partitions().forEach(p -> latest.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest()));
            // 각 파티션에서 다음 레코드가 추가될 끝 위치를 조회한다.
            var ends = admin.listOffsets(latest).all().get(10, TimeUnit.SECONDS);
            // 컨슈머의 메모리상 위치가 아니라 브로커가 보관하는 그룹 커밋 값을 조회한다.
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS);
            // 어느 한 파티션도 누락되지 않도록 파티션별로 비교한다.
            for (var entry : ends.entrySet()) {
                // 해당 토픽·파티션에 대한 커밋이 없으면 null일 수 있다.
                var offset = committed.get(entry.getKey());
                // 커밋이 존재하고 끝 위치와 정확히 같아야 처리 완료로 인정한다.
                require(offset != null && offset.offset() == entry.getValue().offset(),
                        "Commit mismatch: " + entry.getKey());
            }
        }
    }

    // 별도의 읽기 전용 컨슈머로 DLQ 두 건의 내용과 실패 정보를 검사한다.
    private static void verifyDeadLetters(String topic) {
        Properties properties = new Properties();
        // 데모와 동일한 Kafka 브로커에 접속한다.
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, PushConfig.BOOTSTRAP_SERVERS);
        // DLQ key를 원본 사용자 ID 문자열로 복원한다.
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // DLQ value를 원본 문구 문자열로 복원한다.
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // 검증용 조회는 그룹 커밋을 만들 필요가 없으므로 자동 커밋을 끈다.
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // 메타데이터 등 기본 조회가 무한히 대기하지 않도록 제한 시간을 지정한다.
        properties.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10_000);
        // 검증용 컨슈머도 사용이 끝나면 닫는다.
        try (KafkaConsumer<String, String> reader = new KafkaConsumer<>(properties)) {
            // DLQ의 실제 파티션 목록을 TopicPartition 객체 목록으로 바꾼다.
            var partitions = reader.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition())).toList();
            // subscribe 대신 파티션을 직접 할당하므로 그룹 가입이나 리밸런싱 없이 조회한다.
            reader.assign(partitions);
            // 모든 DLQ 파티션을 현재 보관된 가장 앞 위치부터 읽는다.
            reader.seekToBeginning(partitions);
            // 여러 번의 poll에서 나누어 받은 DLQ 레코드를 하나의 목록에 모은다.
            List<ConsumerRecord<String, String>> records = new ArrayList<>();
            // 필요한 DLQ 두 건이 도착하는 것을 최대 약 15초 동안 반복 조회한다.
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            // 검증할 두 건을 모을 때까지 짧은 poll을 반복한다.
            while (records.size() < 2 && System.nanoTime() < deadline) {
                reader.poll(Duration.ofMillis(200)).forEach(records::add);
            }
            require(records.size() == 2, "Expected 2 DLQ records");
            // 사용자 ID별로 DLQ에 기록된 시도 횟수를 모아 기대값과 비교한다.
            Map<String, String> attempts = new LinkedHashMap<>();
            for (var record : records) {
                // 헤더는 바이트 배열이므로 UTF-8 문자열로 복원해 횟수를 읽는다.
                attempts.put(record.key(), new String(record.headers().lastHeader("attempts").value(), StandardCharsets.UTF_8));
                // 나중에 원본 실패 위치를 추적할 수 있도록 오프셋 헤더가 저장되어 있어야 한다.
                require(record.headers().lastHeader("original-offset") != null, "Missing original offset");
            }
            // 503 반복 오류는 세 번, 400 오류는 한 번만 시도했는지 검증한다.
            require(attempts.equals(Map.of("failed-user", "3", "invalid-user", "1")), "Incorrect DLQ attempts");
        }
    }

    // Java 실행 옵션에 영향받지 않는 검증 도우미다. 조건이 거짓이면 즉시 예외를 던진다.
    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }
}
