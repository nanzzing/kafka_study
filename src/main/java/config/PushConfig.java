package config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Properties;

// -Dpush.* 또는 Gradle의 -Ppush.* 로 실습 설정을 변경한다.
public final class PushConfig {
    // 최초 연결할 브로커 주소다. JVM 옵션이 없으면 Docker에서 PC에 공개한 19092 포트를 사용한다.
    public static final String BOOTSTRAP_SERVERS = System.getProperty("push.bootstrap", "localhost:19092");
    // 프로듀서가 발송 요청을 넣고 컨슈머가 읽는 원본 토픽 이름이다.
    public static final String REQUEST_TOPIC = System.getProperty("push.topic", "push-request");
    // DLQ는 최종 실패 요청을 별도로 보관하는 토픽이다. 원본 토픽과 구분한다.
    public static final String DLQ_TOPIC = System.getProperty("push.dlq", "push-request-dlq");
    // 같은 그룹 ID를 쓰는 컨슈머끼리 원본 토픽의 파티션을 나누어 맡는다.
    public static final String GROUP_ID = System.getProperty("push.group", "push-worker");
    // 컨슈머가 호출할 푸시 업체의 API 주소다. 기본값은 로컬 Mock 서버다.
    public static final String API_URL = System.getProperty("push.api", "http://127.0.0.1:18080/push");
    // 한 JVM에서 공유할 최대 호출 허가 속도다. 초당 100회이면 호출 간격은 최소 10ms다.
    public static final int MAX_TPS = positiveInt("push.tps", 100);
    public static final int MAX_ATTEMPTS = 3; // 최초 시도 1회 + 재시도 2회
    // 한 요청을 재처리해도 동일한 요청임을 알아볼 수 있도록 Kafka 헤더에 저장하는 키다.
    public static final String REQUEST_ID_HEADER = "request-id";

    // 설정 상수와 정적 메서드만 사용하므로 외부에서 설정 객체를 만들지 못하게 한다.
    private PushConfig() { }

    // 이름에 해당하는 JVM 속성을 읽고 양의 정수인지 검사한다. 속성이 없으면 fallback을 사용한다.
    private static int positiveInt(String name, int fallback) {
        // System.getProperty는 문자열을 반환하므로 기본값도 문자열로 만든 뒤 정수로 변환한다.
        int value = Integer.parseInt(System.getProperty(name, Integer.toString(fallback)));
        // 0이나 음수 TPS로 실행하면 대기 간격 계산이 성립하지 않으므로 시작 단계에서 거부한다.
        if (value <= 0) throw new IllegalArgumentException(name + " must be positive");
        return value;
    }

    // 원본 발행용 프로듀서와 DLQ 프로듀서가 동일한 Kafka 전송 설정을 사용하도록 만든다.
    public static Properties producerProperties() {
        // Kafka 클라이언트가 읽을 설정 이름과 값을 담는 맵이다.
        Properties properties = new Properties();
        // 이 주소로 첫 연결을 한 뒤 클러스터 메타데이터에서 실제 파티션 리더 정보를 얻는다.
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        // 사용자 ID인 key를 문자열에서 바이트 배열로 직렬화한다. StringSerializer의 기본 인코딩은 UTF-8이다.
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // 푸시 문구인 value도 문자열 직렬화기를 사용해 전송한다.
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // 리더가 현재 ISR의 저장 확인을 기다린 뒤 응답한다. 이 단일 브로커 실습에서는 사본이 한 개다.
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        // 프로듀서 내부 재시도로 같은 레코드가 중복 저장되는 것을 방지한다. HTTP 중복 발송 방지와는 별개다.
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // send 호출이 메타데이터나 전송 버퍼 확보를 기다리는 시간을 최대 5초로 제한한다.
        properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5_000);
        // 브로커에 보낸 개별 요청의 응답을 최대 5초까지 기다린다.
        properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        // 버퍼 대기와 전송 재시도를 포함해 레코드 전송 결과를 보고하는 시간 한도를 10초로 설정한다.
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10_000);
        // 완성된 설정을 반환하며, 실제 연결은 호출자가 KafkaProducer를 만들 때 시작한다.
        return properties;
    }
}
