package producer;

import config.PushConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import util.ConsoleEncoding;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

// 같은 사용자 ID를 key로 사용하면 같은 파티션에 저장된다.
public class PushRequestProducer implements AutoCloseable {
    // key와 value를 모두 문자열로 전송하는 Kafka 프로듀서다. 여러 send에서 재사용한다.
    private final KafkaProducer<String, String> producer;
    // 이 객체가 요청을 발행할 토픽이다. 데모에서는 임시 토픽 이름을 받는다.
    private final String topic;

    // 기본 생성자는 일반 실습용 원본 토픽을 사용한다.
    public PushRequestProducer() { this(PushConfig.REQUEST_TOPIC); }
    // 토픽을 직접 지정할 때 쓰는 생성자다. 공통 프로듀서 설정으로 클라이언트를 생성한다.
    public PushRequestProducer(String topic) {
        this.topic = topic;
        producer = new KafkaProducer<>(PushConfig.producerProperties());
    }

    // 발송 요청 한 건을 Kafka에 저장하고, 저장된 토픽·파티션·오프셋 정보를 반환한다.
    public RecordMetadata send(String userId, String message) throws Exception {
        // 잘못된 요청은 Kafka에 넣기 전에 거부한다. 외부 프로듀서가 만든 잘못된 데이터는 컨슈머도 검사한다.
        if (userId == null || userId.isBlank() || message == null || message.isBlank()) {
            throw new IllegalArgumentException("userId and message must not be blank");
        }
        // 토픽, 사용자 ID(key), 문구(value)를 한 레코드로 묶는다.
        // 기본 키 기반 분배에서는 파티션 수가 같을 때 동일 사용자 ID가 같은 파티션으로 간다.
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, userId, message);
        // 본문과 별도로 요청 UUID를 헤더에 담는다. 컨슈머의 재시도와 재처리에서도 이 값이 유지된다.
        record.headers().add(PushConfig.REQUEST_ID_HEADER,
                UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        // send는 비동기 결과를 반환하고 get은 완료를 최대 15초 기다린다. 여기서는 학습을 위해 동기 방식으로 쓴다.
        RecordMetadata result = producer.send(record).get(15, TimeUnit.SECONDS);
        // Kafka 저장 위치를 출력한다. 이 시점에는 아직 푸시 API 호출이 끝났다는 보장이 없다.
        System.out.printf("send complete: topic=%s, partition=%d, offset=%d%n",
                result.topic(), result.partition(), result.offset());
        return result;
    }

    @Override
    // 대기 중인 전송과 연결 정리를 최대 10초 기다린다. try-with-resources에서 자동 호출된다.
    public void close() { producer.close(Duration.ofSeconds(10)); }

    // 테스트 문구를 여러 건 발행하는 단독 실행 진입점이다.
    public static void main(String[] args) throws Exception {
        // 한글 로그가 UTF-8 바이트로 출력되도록 콘솔을 준비한다.
        ConsoleEncoding.configure();
        // JVM 속성에서 발행 건수를 읽는다. Gradle에서는 -Ppush.count 값이 이 속성으로 전달된다.
        int count = Integer.parseInt(System.getProperty("push.count", "10"));
        // 0건 또는 음수 설정으로 의미 없는 실행을 하지 않도록 검증한다.
        if (count <= 0) throw new IllegalArgumentException("push.count must be positive");
        // 발행 도중 예외가 발생해도 프로듀서 연결이 닫히도록 한다.
        try (PushRequestProducer producer = new PushRequestProducer()) {
            // 사용자 ID와 문구에 순번을 붙여 설정한 개수만큼 발행한다.
            for (int i = 1; i <= count; i++) producer.send("user-" + i, "테스트 푸시 " + i);
        }
    }
}
