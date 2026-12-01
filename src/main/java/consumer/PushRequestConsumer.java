package consumer;

import config.PushConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import producer.DeadLetterPublisher;
import service.PushApiException;
import service.PushRateLimiter;
import service.PushService;
import service.PushSender;
import util.ConsoleEncoding;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

// Kafka 요청을 읽어 발송하고, 실패 정책과 오프셋 커밋까지 책임지는 작업자다.
// AutoCloseable을 구현하므로 try-with-resources가 끝날 때 연결을 정리할 수 있다.
public class PushRequestConsumer implements AutoCloseable {
    // 같은 JVM의 컨슈머들이 공유한다. JVM을 여러 개 실행하면 전체 한도도 늘어난다.
    private static final PushRateLimiter SHARED_LIMITER = new PushRateLimiter(PushConfig.MAX_TPS);
    // Kafka에서 레코드를 읽고 커밋하는 클라이언트다. 실제 구현과 테스트용 Mock 구현을 모두 받을 수 있다.
    private final Consumer<String, String> consumer;
    // 발송 기능의 인터페이스다. 일반 실행에서는 PushService가 HTTP 호출을 수행한다.
    private final PushSender pushService;
    // 최종 실패 요청을 DLQ에 기록하는 프로듀서다.
    private final DeadLetterPublisher deadLetters;
    // 각 HTTP 시도 전에 호출할 제한기다. 재시도도 한도를 소비한다.
    private final PushRateLimiter limiter;
    // 종료 훅 스레드가 쓴 종료 요청을 컨슈머 스레드에서도 확인할 수 있도록 volatile을 사용한다.
    private volatile boolean stopping;
    // 치명적인 처리 오류 후 같은 컨슈머 객체로 다음 poll을 하지 못하게 막는 표시다.
    private boolean failed;
    // API 성공 응답을 받은 레코드 수다. 이후 커밋이 실패하더라도 이 값은 증가해 있을 수 있다.
    private long sentCount;
    // DLQ 저장 ACK를 확인한 레코드 수다. 아직 원본 커밋 성공까지 의미하지는 않는다.
    private long deadLetterCount;
    // 최초 시도 이후 추가 시도를 하기로 결정한 횟수다. 대기 중 종료되면 실제 시도보다 클 수 있다.
    private long retryCount;

    // 단독 실행용 생성자다. 공통 설정의 그룹과 토픽, 기본 HTTP 서비스를 사용한다.
    public PushRequestConsumer() {
        // 커밋 위치가 없거나 유효하지 않으면 earliest 정책에 따라 현재 보존된 가장 앞 위치부터 읽는다.
        this(PushConfig.GROUP_ID, "earliest", new PushService());
    }

    // 그룹과 시작 위치 정책, 발송 구현만 바꾸고 토픽은 기본 설정을 사용한다.
    public PushRequestConsumer(String groupId, String reset, PushSender service) {
        this(groupId, reset, service, PushConfig.REQUEST_TOPIC, PushConfig.DLQ_TOPIC);
    }

    // 통합 데모처럼 별도 원본/DLQ 토픽을 사용할 때 호출하는 생성자다.
    public PushRequestConsumer(String groupId, String reset, PushSender service, String topic, String dlq) {
        // 실제 Kafka 클라이언트와 DLQ 프로듀서를 만들고 JVM 공용 TPS 제한기를 연결한다.
        this(new KafkaConsumer<>(properties(groupId, reset)), service,
                new DeadLetterPublisher(dlq), SHARED_LIMITER, topic);
    }

    // MockConsumer/MockProducer로도 실제 처리 흐름을 검증할 수 있게 의존성을 주입한다.
    public PushRequestConsumer(Consumer<String, String> consumer, PushSender service,
                               DeadLetterPublisher deadLetters, PushRateLimiter limiter, String topic) {
        // 생성자에서 전달받은 협력 객체들을 저장해 여러 poll 호출에서 재사용한다.
        this.consumer = consumer;
        this.pushService = service;
        this.deadLetters = deadLetters;
        this.limiter = limiter;
        // 구독할 토픽을 등록한다. 실제 그룹 가입과 파티션 할당은 poll 과정에서 진행된다.
        consumer.subscribe(List.of(topic));
    }

    // 컨슈머 전용 설정을 만든다. 자동 커밋을 끄는 것이 직접 커밋 제어의 전제다.
    private static Properties properties(String groupId, String reset) {
        Properties config = new Properties();
        // 최초 연결할 브로커 주소를 지정한다.
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, PushConfig.BOOTSTRAP_SERVERS);
        // 이 그룹 이름으로 파티션을 할당받고 그룹별 커밋 오프셋을 저장한다.
        config.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        // 프로듀서가 직렬화한 key 바이트를 사용자 ID 문자열로 복원한다.
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // value 바이트를 푸시 문구 문자열로 복원한다. 기본 인코딩은 UTF-8이다.
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // 커밋 위치가 없거나 범위를 벗어난 경우의 정책이다. 유효한 커밋이 있으면 그 위치를 우선한다.
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, reset);
        // poll로 읽었다는 이유만으로 커밋하지 않고 실제 처리 결과를 확인한 뒤 직접 커밋한다.
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // HTTP 5초 × 3회 + 백오프 + DLQ 저장 + 커밋의 최악 시간을 고려해 작은 배치를 사용한다.
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5);
        // 두 poll 사이에 허용하는 최대 간격은 5분이다. 이를 넘기면 그룹에서 파티션을 잃을 수 있다.
        config.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300_000);
        // 별도 시간 제한을 주지 않은 컨슈머 API의 기본 대기 시간을 10초로 정한다.
        config.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10_000);
        // 오타 난 토픽 이름으로 접속했을 때 토픽이 자동으로 만들어지는 것을 막는다.
        config.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        return config;
    }

    // 데모가 메시지를 보내기 전에 구독과 시작 위치 설정을 마치도록 기다린다.
    // 기존 데이터가 있는 토픽에서는 기다리는 동안에도 pollAndProcess가 데이터를 처리할 수 있다.
    public void awaitAssignment(Duration timeout) throws Exception {
        // 시스템 시계 변경에 영향을 받지 않는 경과 시간으로 전체 대기 기한을 계산한다.
        long deadline = System.nanoTime() + timeout.toNanos();
        // 담당 파티션이 아직 없으면 짧게 poll하면서 그룹 가입을 진행한다.
        while (consumer.assignment().isEmpty()) {
            // 기한까지 파티션을 받지 못하면 테스트가 계속 대기하지 않도록 오류를 낸다.
            if (System.nanoTime() >= deadline) throw new IllegalStateException("Consumer assignment timed out");
            pollAndProcess(Duration.ofMillis(200));
        }
        // 각 파티션에서 다음에 읽을 위치를 확정한다. 특히 latest에서 전송 전에 끝 위치를 정할 때 필요하다.
        for (TopicPartition partition : consumer.assignment()) consumer.position(partition, Duration.ofSeconds(5));
    }

    // 한 배치를 읽고 각 레코드를 처리·커밋한다. 반환되는 레코드는 이 메서드가 정상 완료한 배치다.
    public ConsumerRecords<String, String> pollAndProcess(Duration timeout) throws Exception {
        // poll의 읽기 위치는 실패해도 되돌아가지 않는다. 오류 후에는 재시작해 커밋 위치부터 읽는다.
        if (failed) throw new IllegalStateException("Consumer failed; close and restart from committed offsets");
        try {
            // 종료 또는 인터럽트 요청이 왔으면 새 작업을 시작하지 않는다.
            checkRunning();
            // 지정한 시간 동안 새 데이터를 기다린다. 반환된 데이터의 읽기 위치는 이미 앞으로 이동해 있다.
            ConsumerRecords<String, String> records = consumer.poll(timeout);
            // 배치 안의 레코드를 하나씩 처리한다. 한 파티션에서는 오프셋 순서를 따라간다.
            for (ConsumerRecord<String, String> record : records) {
                // 종료 또는 인터럽트 요청이 왔으면 새 작업을 시작하지 않는다.
                checkRunning();
                // 발송 성공 또는 DLQ 저장 성공까지 마친다. 예외가 나면 아래 커밋으로 진행하지 않는다.
                process(record);
                // 현재 건이 끝난 파티션만 커밋한다. 다른 파티션의 미처리 건은 포함하지 않는다.
                TopicPartition partition = new TopicPartition(record.topic(), record.partition());
                // 커밋하는 값은 방금 처리한 오프셋 + 1, 즉 다음에 읽을 위치다.
                // leaderEpoch는 레코드가 속한 리더 세대 정보이며, 커밋 응답은 최대 10초 기다린다.
                consumer.commitSync(Map.of(partition,
                        new OffsetAndMetadata(record.offset() + 1, record.leaderEpoch(), "")), Duration.ofSeconds(10));
            }
            // 모든 건의 처리와 커밋이 끝난 경우에만 배치를 호출자에게 돌려준다.
            return records;
        } catch (Exception failure) {
            // 실패한 레코드를 지나친 읽기 위치로 계속 진행하지 못하도록 객체를 실패 상태로 만든다.
            failed = true;
            // 상위 호출자가 연결을 닫고 문제를 확인하게 예외를 전파한다.
            throw failure;
        }
    }

    // 원본 한 건을 처리한다. 이 메서드는 HTTP/DLQ 결과만 결정하고 커밋은 호출자가 한다.
    private void process(ConsumerRecord<String, String> record) throws Exception {
        // 재시도에서도 바뀌지 않는 요청 ID를 원본에서 얻는다.
        String requestId = requestId(record);
        // 사용자 ID 또는 문구가 없으면 API 호출로 해결할 수 없으므로 바로 DLQ로 넘긴다.
        if (record.key() == null || record.key().isBlank() || record.value() == null || record.value().isBlank()) {
            // 시도 횟수 0은 HTTP 호출을 한 번도 하지 않았다는 뜻이다.
            deadLetters.publish(record, requestId, 0, new IllegalArgumentException("Empty userId or message"));
            deadLetterCount++;
            return;
        }
        System.out.printf("receive: userId=%s, message=%s, partition=%d, offset=%d%n",
                record.key(), record.value(), record.partition(), record.offset());
        // 최초 시도도 횟수에 포함하여 최대 세 번까지 호출한다.
        for (int attempt = 1; attempt <= PushConfig.MAX_ATTEMPTS; attempt++) {
            // 종료 또는 인터럽트 요청이 왔으면 새 작업을 시작하지 않는다.
            checkRunning();
            // TPS 제어는 컨슈머에 있다. 재시도도 API 호출이므로 매번 허가를 받는다.
            limiter.acquire();
            // 종료 또는 인터럽트 요청이 왔으면 새 작업을 시작하지 않는다.
            checkRunning();
            try {
                // 이 호출이 정상 반환하면 API가 2xx 성공을 응답한 것이다.
                pushService.send(record.key(), record.value(), requestId);
                // 성공한 원본 건수를 증가시키고 재시도 루프를 끝낸다.
                sentCount++;
                return;
            // 네트워크 오류와 비성공 HTTP 응답만 발송 실패로 다룬다. 인터럽트는 상위로 전파한다.
            } catch (IOException failure) {
                // 일반 네트워크 오류는 재시도한다. HTTP 오류는 상태 코드별 재시도 정책을 따른다.
                boolean retryable = !(failure instanceof PushApiException apiError) || apiError.isRetryable();
                // 고칠 수 없는 응답이거나 시도 횟수를 소진했으면 최종 실패로 처리한다.
                if (!retryable || attempt == PushConfig.MAX_ATTEMPTS) {
                    // 종료 또는 인터럽트 요청이 왔으면 새 작업을 시작하지 않는다.
                    checkRunning();
                    // 원본과 실패 원인을 보관한다. DLQ 저장도 실패하면 예외가 나므로 원본은 커밋되지 않는다.
                    deadLetters.publish(record, requestId, attempt, failure);
                    deadLetterCount++;
                    return;
                }
                // 다음 시도를 예약한 횟수를 누적한다. 원본 요청 건수와는 다르다.
                retryCount++;
                // 비트 왼쪽 이동으로 2의 거듭제곱을 만든다. 실패가 반복되면 대기 시간을 두 배로 늘린다.
                long backoffMillis = 200L * (1L << (attempt - 1)); // 200ms, 400ms
                System.out.printf("retry: userId=%s, nextAttempt=%d, wait=%dms, error=%s%n",
                        record.key(), attempt + 1, backoffMillis, failure.getMessage());
                // 즉시 재호출하지 않도록 대기한다. 대기 후 루프 처음에서 TPS 허가를 다시 받는다.
                Thread.sleep(backoffMillis);
            }
        }
    }

    // 프로듀서가 넣은 요청 ID를 읽는다. 없는 경우에는 원본 위치로 재처리 시 같은 ID를 만든다.
    private static String requestId(ConsumerRecord<String, String> record) {
        // 같은 이름의 헤더가 여러 개면 마지막 값을 사용한다.
        Header header = record.headers().lastHeader(PushConfig.REQUEST_ID_HEADER);
        if (header != null && header.value() != null) {
            // Kafka 헤더의 바이트 배열을 문자열로 복원한다.
            String value = new String(header.value(), StandardCharsets.UTF_8);
            // HTTP 헤더에 안전하게 넣을 수 있는 문자와 길이만 허용한다.
            if (value.matches("[A-Za-z0-9._:-]{1,200}")) return value;
        }
        // 헤더가 없거나 유효하지 않으면 토픽·파티션·오프셋·타임스탬프를 조합해 대체한다.
        return record.topic() + ":" + record.partition() + ":" + record.offset() + ":" + record.timestamp();
    }

    // 정상 종료 요청과 스레드 인터럽트를 공통으로 검사하는 보조 메서드다.
    private void checkRunning() throws InterruptedException {
        if (stopping || Thread.currentThread().isInterrupted()) throw new InterruptedException("Consumer stopping");
    }

    // API가 성공을 응답한 원본 건수를 반환한다.
    public long getSentCount() { return sentCount; }
    // DLQ 저장이 확인된 원본 건수를 반환한다.
    public long getDeadLetterCount() { return deadLetterCount; }
    // 추가 시도를 예약한 횟수를 반환한다.
    public long getRetryCount() { return retryCount; }

    // 다른 스레드에서는 KafkaConsumer 메서드 중 wakeup만 호출한다.
    public void shutdown() {
        // 실행 루프와 처리 중인 코드에 새 작업을 멈추라고 알린다.
        stopping = true;
        // 대기 중인 Kafka 호출을 깨운다. 실제 close는 컨슈머를 사용하던 스레드에서 수행한다.
        consumer.wakeup();
    }

    @Override
    // 컨슈머 종료가 실패하더라도 finally에서 DLQ 프로듀서까지 정리한다.
    public void close() {
        try { consumer.close(Duration.ofSeconds(10)); }
        finally { deadLetters.close(); }
    }

    // 컨슈머를 단독 실행하는 진입점이다. 종료 신호가 올 때까지 계속 poll한다.
    public static void main(String[] args) throws Exception {
        ConsoleEncoding.configure();
        PushRequestConsumer worker = new PushRequestConsumer();
        // 종료 훅이 작업 스레드의 정리 완료를 기다릴 수 있도록 현재 스레드를 저장한다.
        Thread workerThread = Thread.currentThread();
        // JVM 정상 종료 때 별도 스레드에서 실행할 정리 작업을 만든다.
        Thread hook = new Thread(() -> {
            worker.shutdown();
            // 작업 스레드가 빠져나와 연결을 정리할 시간을 최대 15초 준다.
            try { workerThread.join(15_000); }
            // 훅 스레드 자체가 중단되면 인터럽트 상태를 복원한다.
            catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
        }, "push-shutdown");
        // 종료 훅을 JVM에 등록한다. 강제 종료에서는 실행이 보장되지 않는다.
        Runtime.getRuntime().addShutdownHook(hook);
        System.out.printf("Worker started: group=%s, topic=%s, max TPS=%d (per JVM)%n",
                PushConfig.GROUP_ID, PushConfig.REQUEST_TOPIC, PushConfig.MAX_TPS);
        // 정상 종료나 예외 발생 시에도 close를 호출하도록 컨슈머 수명을 묶는다.
        try (worker) {
            // 데이터가 없으면 최대 1초 기다리고, 데이터가 있으면 처리한 뒤 다시 poll한다.
            while (!worker.stopping) worker.pollAndProcess(Duration.ofSeconds(1));
        // 우리가 요청한 종료로 발생한 예외는 정상 종료로 취급한다.
        } catch (WakeupException | InterruptedException failure) {
            // 종료 요청 없이 발생한 인터럽트나 wakeup은 예상 밖의 오류로 전달한다.
            if (!worker.stopping) throw failure;
        } finally {
            // main이 먼저 종료되면 이미 끝난 작업자를 대상으로 훅이 다시 실행되지 않도록 제거한다.
            try { Runtime.getRuntime().removeShutdownHook(hook); }
            catch (IllegalStateException ignored) { /* JVM 종료가 이미 시작됨 */ }
            System.out.printf("Worker stopped: sent=%d, dlq=%d, retries=%d%n",
                    worker.sentCount, worker.deadLetterCount, worker.retryCount);
        }
    }
}
