package consumer;

import config.PushConfig;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import producer.DeadLetterPublisher;
import service.PushApiException;
import service.PushRateLimiter;
import service.PushSender;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;

// Kafka 브로커와 HTTP 서버 없이 실제 컨슈머의 처리 정책을 검증한다.
// 가짜 Kafka 클라이언트와 발송 구현을 주입하고, 커밋 위치와 DLQ 저장 결과를 관찰한다.
class PushRequestConsumerTest {
    // 테스트 레코드를 넣고 커밋 결과를 조회할 공통 토픽·파티션이다.
    private static final TopicPartition PARTITION = new TopicPartition("test-request", 0);

    // 시간 대기 대신 허가를 요청한 횟수만 세는 테스트용 제한기다. 실제 속도는 별도 테스트에서 검증한다.
    private static class CountingLimiter extends PushRateLimiter {
        // 최초 호출과 재시도에서 acquire가 빠짐없이 실행됐는지 확인하는 카운터다.
        int permits;
        // 부모 제한기의 유효한 설정을 초기화한다. acquire를 재정의하므로 이 클래스에서는 기다리지 않는다.
        CountingLimiter() { super(100); }
        // 매 HTTP 시도 전에 컨슈머가 허가를 요청했는지 횟수로 관찰한다.
        @Override public void acquire() { permits++; }
    }

    // 실제 HTTP 대신 원하는 성공·실패·인터럽트 결과를 반환하는 가짜 발송 서비스다.
    private static class StubService implements PushSender {
        // 호출할 때 전달된 요청 ID를 저장해 재시도 중 ID가 바뀌지 않는지 검사한다.
        final List<String> ids = new ArrayList<>();
        // 사용자별로 앞으로 몇 번 더 실패할지 설정한다. 목록에 없으면 바로 성공한다.
        final Map<String, Integer> remainingFailures = new HashMap<>();
        // 기본 실패는 HTTP 503이다. 이 테스트 구현에서만 0을 일반 네트워크 오류 의미로 사용한다.
        int status = 503;
        // true이면 발송 중 인터럽트가 발생하는 상황을 재현한다.
        boolean interrupted;
        // 실제 통신 없이 호출 이력을 남기고 미리 설정한 결과를 반환한다.
        @Override public void send(String user, String message, String requestId) throws IOException, InterruptedException {
            // 실패한 호출도 호출 횟수에 포함되도록 예외를 던지기 전에 기록한다.
            ids.add(requestId);
            // 종료 요청이 재시도나 DLQ 저장으로 이어지지 않는지 확인하기 위한 분기다.
            if (interrupted) throw new InterruptedException("test interruption");
            // 이 사용자의 예정된 실패가 남아 있을 때만 예외를 발생시킨다.
            if (remainingFailures.getOrDefault(user, 0) > 0) {
                // 이번 실패를 한 번 소비한다. 횟수가 0이 되면 이후 호출은 정상 반환한다.
                remainingFailures.compute(user, (key, count) -> count - 1);
                // HTTP 응답을 받기 전 연결이 끊어진 상황을 흉내 낸다.
                if (status == 0) throw new IOException("connection reset");
                // HTTP 오류 상태를 받았을 때와 동일한 예외를 컨슈머에 전달한다.
                throw new PushApiException(status);
            }
        }
    }

    // 메모리에서 Kafka 읽기·커밋을 재현하며 추가로 커밋 요청 내용을 기록한다.
    private static class TrackingConsumer extends MockConsumer<String, String> {
        // 컨슈머가 커밋할 때 어떤 파티션의 어느 위치를 넘겼는지 순서대로 저장한다.
        final List<Map<TopicPartition, OffsetAndMetadata>> commits = new ArrayList<>();
        // true이면 커밋 시 리밸런싱 등으로 커밋에 실패한 상황을 재현한다.
        boolean failCommit;
        // 커밋이 없는 테스트 파티션을 시작 위치부터 읽도록 만든다.
        TrackingConsumer() { super(OffsetResetStrategy.EARLIEST); }
        // 실제 작업자가 사용하는 커밋 메서드를 가로채 기록하거나 지정한 실패를 발생시킨다.
        @Override public synchronized void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {
            // 실패 시 부모의 커밋 처리를 호출하지 않아 저장된 오프셋도 앞으로 가지 않게 한다.
            if (failCommit) throw new CommitFailedException("simulated rebalance");
            // 나중에 인자가 변경되어도 검증 결과가 달라지지 않도록 복사본을 기록한다.
            commits.add(Map.copyOf(offsets));
            // 정상 경로에서는 MockConsumer가 실제 커밋 값을 메모리에 반영하게 한다.
            super.commitSync(offsets, timeout);
        }
    }

    // 각 테스트마다 필요한 객체와 레코드를 한 묶음으로 준비하고 사용 후 정리한다.
    private static class Fixture implements AutoCloseable {
        // 브로커를 대체할 메모리 컨슈머다.
        final TrackingConsumer kafka = new TrackingConsumer();
        // DLQ 전송 결과를 자동 완료하는 가짜 프로듀서다. 전송 이력은 history에서 읽을 수 있다.
        final MockProducer<String, String> dlq = new MockProducer<>(true, null, new StringSerializer(), new StringSerializer());
        // HTTP를 대체하는 서비스로 테스트별 오류 정책을 설정한다.
        final StubService service = new StubService();
        // 원본 호출과 재시도가 모두 TPS 허가를 거치는지 측정한다.
        final CountingLimiter limiter = new CountingLimiter();
        // 검증 대상은 실제 PushRequestConsumer이며 외부 연동 객체만 테스트 구현으로 교체한다.
        final PushRequestConsumer worker = new PushRequestConsumer(kafka, service,
                new DeadLetterPublisher(dlq, "test-dlq"), limiter, PARTITION.topic());

        // 가변 인자로 받은 사용자마다 순서대로 오프셋 0, 1, 2...의 테스트 레코드를 만든다.
        Fixture(String... users) {
            // 실제 그룹 코디네이터 대신 테스트 코드가 담당 파티션을 직접 할당한다.
            kafka.rebalance(List.of(PARTITION));
            // 가짜 브로커의 해당 파티션 시작 위치가 0이라고 알려준다.
            kafka.updateBeginningOffsets(Map.of(PARTITION, 0L));
            // 각 테스트에서 필요한 만큼의 요청을 메모리 배치에 넣는다.
            for (int i = 0; i < users.length; i++) {
                // 한글과 특수문자를 포함한 원본 레코드를 만들어 DLQ에 그대로 보존되는지도 검사한다.
                ConsumerRecord<String, String> record = new ConsumerRecord<>(PARTITION.topic(), 0, i,
                        users[i], "한글 & + = 😀");
                // 레코드별로 구분되는 고정 ID를 붙여 재시도 시 동일 ID 유지 여부를 비교한다.
                record.headers().add(PushConfig.REQUEST_ID_HEADER, ("request-" + i).getBytes(StandardCharsets.UTF_8));
                // 다음 poll에서 이 레코드가 반환되도록 MockConsumer에 넣는다.
                kafka.addRecord(record);
            }
        }

        // 이미 메모리에 준비한 배치를 즉시 읽어 처리한다. 네트워크 대기는 필요하지 않다.
        void process() throws Exception { worker.pollAndProcess(Duration.ZERO); }
        // 브로커에 저장된 것에 해당하는 MockConsumer의 커밋 값을 읽는다.
        long committed() {
            OffsetAndMetadata value = kafka.committed(Set.of(PARTITION)).get(PARTITION);
            // 커밋이 아직 없으면 테스트에서 구분하기 쉽도록 -1을 반환한다. 실제 Kafka 오프셋으로 저장하는 값은 아니다.
            return value == null ? -1 : value.offset();
        }
        // DLQ 전송 이력에서 지정된 레코드의 헤더를 문자열로 꺼내는 검증 보조 메서드다.
        String dlqHeader(int record, String name) {
            return new String(dlq.history().get(record).headers().lastHeader(name).value(), StandardCharsets.UTF_8);
        }
        // 테스트 성공 여부와 관계없이 작업자와 가짜 클라이언트들을 닫는다.
        @Override public void close() { worker.close(); }
    }

    // 두 건을 성공 처리했을 때 커밋 값이 1 → 2로 진행하고 매번 해당 파티션만 포함하는지 검증한다.
    @Test void successfulRecordsCommitOnlyTheirNextOffsets() throws Exception {
        try (Fixture f = new Fixture("one", "two")) {
            f.process();
            // 오프셋 0 처리 후 1, 오프셋 1 처리 후 2가 커밋되어야 한다.
            assertEquals(List.of(1L, 2L), f.kafka.commits.stream().map(c -> c.get(PARTITION).offset()).toList());
            // 배치 전체의 읽기 위치를 한꺼번에 커밋하지 않고 처리한 파티션만 넘겼는지 확인한다.
            assertTrue(f.kafka.commits.stream().allMatch(c -> c.size() == 1));
            assertEquals(2, f.worker.getSentCount());
            assertEquals(2, f.limiter.permits);
            // 이 경로에서는 실패 보관이 필요하지 않으므로 DLQ로 아무것도 보내지 않았는지 확인한다.
            assertTrue(f.dlq.history().isEmpty());
        }
    }

    // HTTP 429를 두 번 받은 뒤 성공하는 경우 ID 유지, 세 번의 TPS 허가, 최종 커밋을 검증한다.
    @Test void retriesUseSameRequestIdAndEachAcquireTpsPermit() throws Exception {
        try (Fixture f = new Fixture("retry")) {
            f.service.remainingFailures.put("retry", 2);
            // 호출 제한 응답도 일시 오류로 재시도하는지 확인한다.
            f.service.status = 429;
            f.process();
            // 세 번의 HTTP 시도가 모두 같은 원본 요청임을 나타내는 ID를 사용해야 한다.
            assertEquals(List.of("request-0", "request-0", "request-0"), f.service.ids);
            // 재시도에도 제한기를 거쳐야 하므로 총 세 번 허가를 요청해야 한다.
            assertEquals(3, f.limiter.permits);
            assertEquals(2, f.worker.getRetryCount());
            // 오프셋 0 한 건까지 처리된 다음 위치인 1을 확인한다.
            assertEquals(1, f.committed());
            // 이 경로에서는 실패 보관이 필요하지 않으므로 DLQ로 아무것도 보내지 않았는지 확인한다.
            assertTrue(f.dlq.history().isEmpty());
        }
    }

    // HTTP 상태 코드가 없는 일반 연결 오류도 재시도한 뒤 성공하면 커밋하는지 검사한다.
    @Test void connectionFailuresAreRetried() throws Exception {
        try (Fixture f = new Fixture("retry")) {
            f.service.remainingFailures.put("retry", 1);
            // 테스트 서비스의 특수값 0으로 연결 오류(IOException)를 발생시킨다.
            f.service.status = 0;
            f.process();
            assertEquals(2, f.service.ids.size());
            // 오프셋 0 한 건까지 처리된 다음 위치인 1을 확인한다.
            assertEquals(1, f.committed());
        }
    }

    // HTTP 400은 한 번만 호출하고 원본 내용과 실패 정보를 DLQ에 저장한 뒤 커밋해야 한다.
    @Test void permanentHttpErrorGoesStraightToDlq() throws Exception {
        try (Fixture f = new Fixture("bad")) {
            f.service.remainingFailures.put("bad", 3);
            f.service.status = 400;
            f.process();
            assertEquals(1, f.service.ids.size());
            // DLQ의 시도 횟수가 1이어야 불필요한 재시도를 하지 않았음을 알 수 있다.
            assertEquals("1", f.dlqHeader(0, "attempts"));
            // DLQ에서 원래 HTTP 실패 코드를 확인할 수 있어야 한다.
            assertEquals("400", f.dlqHeader(0, "http-status"));
            // 실패 원본의 위치를 잃지 않았는지 확인한다.
            assertEquals("0", f.dlqHeader(0, "original-offset"));
            // DLQ에도 원본의 요청 식별자가 유지되어야 한다.
            assertEquals("request-0", f.dlqHeader(0, "request-id"));
            // 실패 보관 과정에서도 원래 문구를 변경하거나 손상시키지 않아야 한다.
            assertEquals("한글 & + = 😀", f.dlq.history().get(0).value());
            // 오프셋 0 한 건까지 처리된 다음 위치인 1을 확인한다.
            assertEquals(1, f.committed());
        }
    }

    // 앞선 요청이 세 번 실패해도 DLQ 저장이 성공하면 다음 요청을 처리할 수 있어야 한다.
    @Test void exhaustedRetriesSaveDlqAndAllowNextRecord() throws Exception {
        try (Fixture f = new Fixture("bad", "good")) {
            f.service.remainingFailures.put("bad", 3);
            f.process();
            // 최초 시도 1회와 추가 재시도 2회가 모두 실패했음을 확인한다.
            assertEquals("3", f.dlqHeader(0, "attempts"));
            assertEquals(1, f.worker.getDeadLetterCount());
            assertEquals(1, f.worker.getSentCount());
            assertEquals(2, f.committed());
        }
    }

    // 앞선 성공 건만 커밋하고, DLQ도 저장하지 못한 건과 그 뒤의 건은 건너뛰지 않아야 한다.
    @Test void failedDlqWriteDoesNotCommitOrSkipFailedAndLaterRecords() throws Exception {
        try (Fixture f = new Fixture("good", "bad", "later")) {
            f.service.remainingFailures.put("bad", 1);
            f.service.status = 400;
            // DLQ 저장 자체가 실패하는 상황을 만들어 원본 커밋이 진행되지 않는지 확인한다.
            f.dlq.sendException = new KafkaException("DLQ unavailable");
            // DLQ 오류가 호출자에게 전파되어 작업자가 중단되어야 한다.
            assertThrows(KafkaException.class, f::process);
            // 오프셋 0 한 건까지 처리된 다음 위치인 1을 확인한다.
            assertEquals(1, f.committed());
            assertEquals(2, f.service.ids.size());
            // 실패한 객체로 다시 poll하면 거부되어야 미처리 레코드를 넘어갈 수 없다.
            assertThrows(IllegalStateException.class, f::process);
            assertEquals(2, f.service.ids.size());
        }
    }

    // API가 성공했지만 커밋이 실패한 상황은 발송 실패와 구분하고 작업자를 중단해야 한다.
    @Test void commitFailureStopsWorkerWithoutPublishingSuccessfulPushToDlq() {
        try (Fixture f = new Fixture("good", "later")) {
            // 발송 이후의 Kafka 커밋 단계에서만 오류를 발생시킨다.
            f.kafka.failCommit = true;
            assertThrows(CommitFailedException.class, f::process);
            // 성공한 커밋이 없음을 Fixture의 -1 표시값으로 확인한다.
            assertEquals(-1, f.committed());
            assertEquals(1, f.service.ids.size());
            // 이 경로에서는 실패 보관이 필요하지 않으므로 DLQ로 아무것도 보내지 않았는지 확인한다.
            assertTrue(f.dlq.history().isEmpty());
            // 실패한 객체로 다시 poll하면 거부되어야 미처리 레코드를 넘어갈 수 없다.
            assertThrows(IllegalStateException.class, f::process);
        }
    }

    // 발송 중 인터럽트는 종료로 전파하고 원본 커밋이나 DLQ 저장을 하지 않아야 한다.
    @Test void interruptionDoesNotCommitOrDeadLetter() {
        try (Fixture f = new Fixture("one")) {
            // 실제 HTTP 대신 발송 구현이 인터럽트 예외를 던지게 한다.
            f.service.interrupted = true;
            assertThrows(InterruptedException.class, f::process);
            // 성공한 커밋이 없음을 Fixture의 -1 표시값으로 확인한다.
            assertEquals(-1, f.committed());
            // 이 경로에서는 실패 보관이 필요하지 않으므로 DLQ로 아무것도 보내지 않았는지 확인한다.
            assertTrue(f.dlq.history().isEmpty());
        }
    }

    // poll 전에 종료를 요청하면 대기 중인 레코드가 있어도 새 발송을 시작하지 않아야 한다.
    @Test void shutdownBeforePollSendsNothing() {
        try (Fixture f = new Fixture("one")) {
            // 외부 스레드의 종료 훅이 호출하는 것과 같은 종료 경로를 실행한다.
            f.worker.shutdown();
            assertThrows(InterruptedException.class, f::process);
            // 발송 서비스가 한 번도 호출되지 않았음을 확인한다.
            assertTrue(f.service.ids.isEmpty());
            // 이 경로에서는 실패 보관이 필요하지 않으므로 DLQ로 아무것도 보내지 않았는지 확인한다.
            assertTrue(f.dlq.history().isEmpty());
        }
    }

    // 값이 null인 레코드는 발송할 문구가 없으므로 HTTP 없이 DLQ에 보관해야 한다.
    // null 값은 compact 토픽에서는 삭제 표식으로 쓰일 수 있으며, 이 푸시 처리에서는 잘못된 입력으로 본다.
    @Test void tombstoneGoesToDlqWithoutHttpCall() throws Exception {
        try (Fixture f = new Fixture()) {
            // 일반 프로듀서의 입력 검증을 거치지 않은 null value 요청을 직접 주입한다.
            f.kafka.addRecord(new ConsumerRecord<>(PARTITION.topic(), 0, 0, "one", null));
            f.process();
            // 발송 시도 없이 검증 단계에서 실패했으므로 시도 횟수는 0이어야 한다.
            assertEquals("0", f.dlqHeader(0, "attempts"));
            // 원본을 그대로 보관하므로 DLQ의 value도 null이어야 한다.
            assertNull(f.dlq.history().get(0).value());
            // 발송 서비스가 한 번도 호출되지 않았음을 확인한다.
            assertTrue(f.service.ids.isEmpty());
            // 오프셋 0 한 건까지 처리된 다음 위치인 1을 확인한다.
            assertEquals(1, f.committed());
        }
    }
}
