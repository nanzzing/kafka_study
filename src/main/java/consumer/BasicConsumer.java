package consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class BasicConsumer {

    public static void main(String[] args) {
        // 컨슈머에게 전달할 설정 묶음. 설정만으로 메시지를 읽지는 않는다.
        Properties props = new Properties();

        // Kafka 클러스터에 처음 접속해 정보를 얻기 위한 브로커 주소 목록.
        // 주소가 3개여도 아래에서 생성하는 컨슈머 객체는 하나다.
        props.put(
                "bootstrap.servers",
                "localhost:9092,localhost:9094,localhost:9096"
        );

        // 이 컨슈머가 속할 그룹 이름.
        // 같은 그룹의 컨슈머들은 구독한 토픽의 파티션을 나눠 맡는다.
        // 다른 그룹은 같은 토픽의 메시지를 독립적으로 읽을 수 있다.
        props.put("group.id", "CountryCounter");

        // 프로듀서의 StringSerializer로 변환한 바이트를 문자열로 복원한다.
        // 키와 값은 각각 역직렬화기를 지정해야 한다.
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());

        // <String, String>은 <키 타입, 값 타입>을 의미한다.
        // 현재는 생성 단계까지만 학습한다. 토픽 구독과 메시지 읽기는 다음에 추가한다.
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        // 다음 단계: 이 위치에 subscribe()와 poll() 코드를 추가한다.
        consumer.subscribe(
                Collections.singletonList("CustomerCountry")
        );

        Duration timeout = Duration.ofMillis(100);

        try {
            while (true) {
                // 이번에 처리할 메시지들을 가져온다.
                ConsumerRecords<String, String> records =
                        consumer.poll(timeout);

                // 가져온 메시지를 하나씩 처리한다.
                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf(
                            "topic=%s, partition=%d, offset=%d, key=%s, value=%s%n",
                            record.topic(),
                            record.partition(),
                            record.offset(),
                            record.key(),
                            record.value()
                    );
                }
            }
        } finally {
            consumer.close();
        }

        // 지금 실행하면 메시지를 읽지 않고 종료하므로 생성한 컨슈머의 자원을 정리한다.
        consumer.close();
    }
}
