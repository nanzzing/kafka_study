package producer;

import config.PushConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import service.PushApiException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

// 처리하지 못한 원본과 실패 정보를 저장한다. 저장 실패를 삼키면 원본이 유실될 수 있다.
public class DeadLetterPublisher implements AutoCloseable {
    // 실제 KafkaProducer 또는 테스트용 MockProducer를 받는 공통 타입이다.
    private final Producer<String, String> producer;
    // 실패 요청을 보관할 DLQ 토픽의 이름이다.
    private final String topic;

    // 일반 실행용 생성자다. ACK와 멱등성 설정을 적용한 실제 Kafka 프로듀서를 만든다.
    public DeadLetterPublisher(String topic) {
        this(new KafkaProducer<>(PushConfig.producerProperties()), topic);
    }

    // 테스트에서는 준비한 프로듀서를 외부에서 전달해 저장 성공/실패를 재현할 수 있다.
    public DeadLetterPublisher(Producer<String, String> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    // 원본 레코드와 오류 정보를 DLQ에 기록한다. attempts는 실제 HTTP 시도 횟수다.
    // 저장이 확인되어야 정상 반환하며, 실패는 호출자에게 전파한다.
    public void publish(ConsumerRecord<String, String> source, String requestId,
                        int attempts, Exception failure) throws Exception {
        // 실패 분석이나 재발행에 사용할 수 있도록 원본 사용자 ID와 문구를 그대로 보존한다.
        ProducerRecord<String, String> target = new ProducerRecord<>(topic, source.key(), source.value());
        // 원본에 있던 부가 정보도 보존하기 위해 모든 Kafka 헤더를 복사한다.
        source.headers().forEach(header -> target.headers().add(header.key(), header.value()));
        // 기존 요청 ID 헤더를 지운 뒤 컨슈머가 확정한 ID를 한 번만 넣는다.
        target.headers().remove(PushConfig.REQUEST_ID_HEADER);
        // HTTP 재시도에 사용한 요청 식별자를 보관한다.
        header(target, PushConfig.REQUEST_ID_HEADER, requestId);
        // 어떤 원본 토픽에서 실패했는지 기록한다.
        header(target, "original-topic", source.topic());
        // 원본 파티션 번호를 기록한다. DLQ에 배정되는 파티션과 같다는 뜻은 아니다.
        header(target, "original-partition", source.partition());
        // 실패한 원본 레코드의 정확한 위치를 찾을 수 있도록 오프셋을 기록한다.
        header(target, "original-offset", source.offset());
        // HTTP 시도 횟수를 기록한다. 요청 검증 단계에서 실패했으면 0이다.
        header(target, "attempts", attempts);
        // 예외의 종류와 메시지를 저장해 최종 실패 원인을 확인할 수 있게 한다.
        header(target, "error", failure.toString());
        // HTTP 응답이 있었던 실패에는 상태 코드도 추가한다. 연결 오류에는 상태 코드가 없을 수 있다.
        if (failure instanceof PushApiException apiError) header(target, "http-status", apiError.statusCode());
        // ACK를 확인한 뒤에만 컨슈머가 원본 오프셋을 커밋한다.
        // 비동기 전송의 완료를 최대 15초 기다린다. ACK 후 원본 커밋 전 장애가 나면 DLQ가 중복될 수 있다.
        producer.send(target).get(15, TimeUnit.SECONDS);
        System.out.printf("DLQ saved: topic=%s, source=%s-%d@%d, attempts=%d%n",
                topic, source.topic(), source.partition(), source.offset(), attempts);
    }

    // 숫자나 문자열 값을 Kafka 헤더용 UTF-8 바이트 배열로 바꾸어 넣는 보조 메서드다.
    private static void header(ProducerRecord<String, String> record, String name, Object value) {
        record.headers().add(name, String.valueOf(value).getBytes(StandardCharsets.UTF_8));
    }

    @Override
    // DLQ 프로듀서의 대기 중인 전송과 연결을 최대 10초 동안 정리한다.
    public void close() { producer.close(Duration.ofSeconds(10)); }
}
