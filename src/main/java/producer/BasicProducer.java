package producer;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Properties;


public class BasicProducer {
    public class BananaPartitioner implements Partitioner {

        @Override
        public void configure(Map<String, ?> configs) {
            // 필요한 설정을 읽는 곳.
            // 이 예제에서는 별도의 설정을 사용하지 않는다.
        }

        @Override
        public int partition(
                String topic,
                Object key,
                byte[] keyBytes,
                Object value,
                byte[] valueBytes,
                Cluster cluster
        ) {
            // 대상 토픽의 전체 파티션 개수
            int numPartitions = cluster.partitionsForTopic(topic).size();

            // 이 규칙은 고객 이름을 문자열 키로 받는 것을 전제로 한다.
            if (!(key instanceof String) || keyBytes == null) {
                throw new InvalidRecordException(
                        "고객 이름을 문자열 키로 지정해야 합니다."
                );
            }

            // Banana용 1개와 일반 고객용 1개 이상이 필요하다.
            if (numPartitions < 2) {
                throw new IllegalArgumentException(
                        "파티션이 최소 2개 필요합니다."
                );
            }

            // Banana는 마지막 파티션으로 보낸다.
            if ("Banana".equals(key)) {
                return numPartitions - 1;
            }

            // 나머지 고객은 마지막 파티션을 제외하고 분배한다.
            return Utils.toPositive(Utils.murmur2(keyBytes))
                    % (numPartitions - 1);
        }

        @Override
        public void close() {
            // 사용한 자원이 있다면 정리한다.
        }
    }

    // 직접 만든 직렬화 방식을 설명하기 위한 일반 Java 객체(POJO).
    // 아래 Avro 예제의 GenericRecord와는 별개다. 이 클래스가 자동으로 Avro 객체가 되지는 않는다.
    // static 중첩 클래스이므로 BasicProducer 객체 없이 new Customer(1001, "Kim")으로 만들 수 있다.
    public static class Customer {
        private int customerID;
        private String customerName;

        public Customer(int id, String name) {
            this.customerID = id;
            this.customerName = name;
        }

        public int getID() {
            return customerID;
        }

        public String getName() {
            return customerName;
        }
    }

    // Customer 객체를 네트워크로 보낼 byte[]로 바꾸는 규칙을 직접 구현한다.
    // 사용하려면 Producer<String, Customer>와 value.serializer = CustomerSerializer.class를 설정한다.
    // 현재 main의 문자열/Avro 프로듀서는 다른 직렬화기를 사용하므로 이 코드는 호출하지 않는다.
    public static class CustomerSerializer implements Serializer<Customer> {
        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            // configs: 프로듀서 설정. isKey: 키 직렬화기로 사용하면 true, 값이면 false.
            // 여기서는 설정에 따라 달라지는 동작이 없으므로 초기화할 내용이 없다.
            // 별도로 초기화할 설정 없음
        }

        @Override
        public byte[] serialize(String topic, Customer data) {
            // topic은 전송할 토픽 이름, data는 변환할 고객 객체다.
            // null 객체는 null 바이트 배열로 반환한다. 빈 배열과 null은 다른 값이다.
            if (data == null) {
                return null;
            }

            try {
                // 문자열은 글자 수와 UTF-8 바이트 수가 다를 수 있다(한글 등).
                // 따라서 저장 공간과 길이는 String.length()가 아니라 nameBytes.length로 계산한다.
                // 이 예제는 이름이 null인 경우와 빈 문자열인 경우를 모두 길이 0으로 저장한다.
                // 1. 고객 이름을 UTF-8 바이트 배열로 변환
                byte[] nameBytes;

                if (data.getName() != null) {
                    nameBytes = data.getName().getBytes(StandardCharsets.UTF_8);
                } else {
                    nameBytes = new byte[0];
                }

                // 2. ID 4바이트 + 이름 길이 4바이트 + 이름 데이터 공간 확보
                ByteBuffer buffer =
                        ByteBuffer.allocate(4 + 4 + nameBytes.length);

                // 전송 형식: [고객 ID: 4바이트][이름 바이트 길이: 4바이트][이름 바이트].
                // int는 putInt()가 바이트로 변환한다. 문자열만 변환하는 것이 아니다.
                // 받는 쪽도 같은 순서로 ID → 이름 길이 → 그 길이만큼의 이름을 읽어야 한다.
                // 3. 정해진 순서대로 기록
                buffer.putInt(data.getID());
                buffer.putInt(nameBytes.length);
                buffer.put(nameBytes);

                // 4. 완성된 바이트 배열 반환
                return buffer.array();

            } catch (Exception e) {
                throw new SerializationException(
                        "Customer 직렬화 중 오류 발생", e);
            }
        }

        @Override
        public void close() {
            // 직렬화기가 파일이나 연결을 열었다면 여기서 정리한다. 이 예제에는 그런 자원이 없다.
            // 정리할 자원 없음
        }
    }
    public static void main(String[] args) {
        // Properties는 프로듀서에게 전달할 설정 묶음이다. put() 자체가 전송을 수행하지는 않는다.
        Properties props = new Properties();

        // 최초 연결에 사용할 브로커 주소 목록이다. 현재 Docker의 브로커 3개에 대응한다.
        // 여기서 클러스터의 메타데이터(파티션과 리더 위치 등)를 얻은 뒤 대상 리더로 전송한다.
        // 주소 3개를 적었다고 같은 메시지를 3개 브로커에 각각 보내는 것은 아니다.
        props.put("bootstrap.servers","localhost:9092, localhost:9094, localhost:9096");
        // 키와 값이 모두 String이므로 각각 StringSerializer로 바이트로 변환한다.
        // getName()은 클래스의 전체 이름을 반환한다. 프로듀서가 이 설정으로 직렬화기를 생성한다.
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());

        // 프로듀서 아이디 설정
        props.put("client.id", "order-producer");
        // client.id는 로그와 지표에서 이 클라이언트를 알아보기 위한 별칭이다.
        // 토픽 이름이나 메시지 키와는 다르며, 이 값으로 전송할 파티션을 고르지는 않는다.

        // acks: 메시지 전송을 성공으로 판단하기 위해 필요한 브로커의 확인 수준
        // 0: 브로커의 확인 응답을 기다리지 않음
        // 1: 리더가 메시지를 기록하면 성공
        // all: 해당 파티션의 ISR 전체가 메시지를 기록한 것을 확인하면 성공
        props.put("acks", "all");
        // acks는 성공 응답을 받기 위한 조건이며, 복제본 개수를 지정하는 설정은 아니다.
        // all은 현재 ISR의 복제본들이 기록할 때까지 기다린다. ISR은 리더를 따라잡은 복제본 집합이다.
        // 브로커의 min.insync.replicas 조건도 충족해야 하므로 ISR이 너무 적으면 쓰기가 거절된다.


        // <String, String>은 <키 타입, 값 타입>이다. 위의 직렬화기 설정과 맞아야 한다.
        // 프로듀서는 내부 버퍼와 전송 스레드를 관리하므로 메시지마다 새로 만들지 않고 재사용한다.
        Producer<String, String> producer = new KafkaProducer<>(props);

        // ProducerRecord는 보낼 데이터 묶음이다. 생성만 해서는 Kafka로 전송되지 않는다.
        // 인수 순서는 토픽, 키, 값이다. 키는 기본 파티션 선택에 사용된다.
        // 파티션을 명시하지 않았으므로 프로듀서가 결정하고 해당 파티션의 리더로 보낸다.
        ProducerRecord<String, String> record =
                new ProducerRecord<>(
                        "CustomerCountry",
                        "Precision Products",
                        "France"
                ); // 각각 topic, key, value 이다.

        // 추가적인 헤더 설정
        record.headers().add(
                "privacy-level",
                "YOLO".getBytes(StandardCharsets.UTF_8)
        );

        // 1. 파이어 앤 포겟
        // send()는 전송 결과를 나중에 확인할 Future를 반환한다.
        // 여기서는 Future를 사용하지 않으므로 이후의 최종 성공/실패를 직접 확인하지 않는다.
        // 아래 catch는 직렬화 실패 등 send() 호출 중 직접 발생한 예외를 잡는다.
        // send()도 메타데이터 조회나 버퍼 확보 때문에 잠시 대기할 수 있다.
        try {
            producer.send(record);
        } catch (Exception e) {
            e.printStackTrace();
        }

        // 2. 동기 전송
        // 같은 send() 뒤에 get()을 붙이면 현재 스레드가 최종 결과를 기다린다.
        // 성공하면 RecordMetadata를 반환하고, 전송 실패라면 get()에서 예외로 확인할 수 있다.
        // 재시도 가능한 오류는 프로듀서가 설정 범위에서 재시도한 뒤 결과를 알려준다.
        try {
            producer.send(record).get();
        } catch(Exception e) {
            e.printStackTrace();
        }

        // 3. 비동기 전송
        // 콜백을 등록하면 호출한 스레드는 전송 완료를 기다리지 않고 다음 작업을 진행할 수 있다.
        // 최종 성공/실패는 아래 DemoProducerCallback.onCompletion()으로 전달된다.
        // 호출 중 직접 발생하는 예외는 여전히 이 try-catch로 처리해야 한다.
        // 학습용으로 같은 record를 세 번 send하므로 모두 성공하면 메시지 세 건이 기록된다.
        try {
            producer.send(record, new DemoProducerCallback());
        } catch(Exception e) {
            e.printStackTrace();
        }

        // 앞서 요청한 전송을 마무리하고 내부 자원을 정리한다.
        // close()는 개별 전송 결과를 확인하는 get()/콜백을 대신하지 않는다.
        producer.close();

        // Avro 예제: 고객 정보를 스키마(필드 이름과 타입에 대한 규칙)에 맞춰 전송한다.
        // 책의 CustomerGenerator 대신 이 파일에서 GenericRecord를 직접 만든다.
        // 문자열 예제와 값 타입/직렬화기가 다르므로 별도의 설정과 프로듀서를 사용한다.
        Properties props2 = new Properties();

        props2.put("bootstrap.servers",
                "localhost:9092,localhost:9094,localhost:9096");
        props2.put("key.serializer", StringSerializer.class.getName());
        // 키는 여전히 문자열이고, 값만 Avro 직렬화기를 사용한다.
        // KafkaAvroSerializer는 GenericRecord와 스키마를 이용해 전송할 바이트를 만든다.
        props2.put("value.serializer",
                "io.confluent.kafka.serializers.KafkaAvroSerializer");
        // Schema Registry는 스키마와 그 ID를 관리하는 별도 서비스이며 Kafka 브로커가 아니다.
        // 기본 설정에서는 직렬화기가 스키마를 등록/조회하여 ID를 얻고 데이터와 함께 기록한다.
        // 매 메시지에 스키마 JSON 전체를 넣는 방식은 아니다.
        props2.put("schema.registry.url", "http://localhost:8081");

        // Java 텍스트 블록으로 Avro 스키마 JSON을 작성한다.
        // namespace와 name은 Avro 타입의 이름이며 Kafka 토픽 이름과는 별개다.
        // record는 여러 필드를 묶는 자료형이다. 여기서는 id(int), name(string), email을 묶는다.
        // email의 ["null", "string"]은 null 또는 문자열을 허용한다는 뜻이다.
        // default는 스키마 진화 시 읽는 쪽에서 빠진 필드를 해석할 때 쓰는 기본값이다.
        // GenericRecord.put()을 생략하면 항상 자동으로 채워진다는 뜻은 아니다.
        String schemaString = """
                {
                  "namespace": "customerManagement.avro",
                  "type": "record",
                  "name": "Customer",
                  "fields": [
                    {"name": "id", "type": "int"},
                    {"name": "name", "type": "string"},
                    {"name": "email", "type": ["null", "string"], "default": null}
                  ]
                }
                """;
        // JSON 문자열을 Avro가 이해할 수 있는 Schema 객체로 해석한다. 아직 전송하지 않는다.
        Schema schema = new Schema.Parser().parse(schemaString);

        // 스키마로 Java 클래스를 미리 생성하는 대신, 실행 중 필드 이름으로 값을 넣는다.
        // 위의 일반 Customer 클래스와 달리 GenericRecord는 자신이 따르는 스키마를 갖고 있다.
        // 필드 이름과 값의 타입을 스키마에 맞춰야 한다. id에 문자열 "1001"을 넣으면 안 된다.
        GenericRecord customer = new GenericData.Record(schema);
        customer.put("id", 1001);
        customer.put("name", "Kim");
        customer.put("email", "kim@example.com");

        // 실행 전 Kafka 브로커, localhost:8081의 Schema Registry, customerContacts 토픽이 필요하다.
        // 앞선 문자열 예제를 실행하려면 CustomerCountry 토픽도 필요하다.
        // try-with-resources 문법: 정상 종료하거나 예외가 나도 avroProducer.close()를 호출한다.
        try (Producer<String, GenericRecord> avroProducer = new KafkaProducer<>(props2)) {
            // 키는 "customer-1001", 값은 위에서 채운 고객 레코드다.
            // 키가 파티션 선택에 쓰여도 실제 저장되는 키/값 모두 직렬화되어 전송된다.
            ProducerRecord<String, GenericRecord> record3 =
                    new ProducerRecord<>(
                            "customerContacts",
                            "customer-1001",
                            customer
                    );

            // Avro 예제는 동기 방식으로 결과를 확인한다. 직렬화 방식과 동기/비동기는 별개다.
            // 성공 결과에는 기록된 토픽, 파티션 번호, 해당 파티션 안의 위치(offset)가 들어 있다.
            // offset은 토픽 전체에 하나씩 매기는 번호가 아니라 파티션별 번호다.
            RecordMetadata metadata = avroProducer.send(record3).get();
            System.out.printf("Avro sent: topic=%s, partition=%d, offset=%d%n",
                    metadata.topic(), metadata.partition(), metadata.offset());
        } catch (InterruptedException e) {
            // get()으로 기다리던 스레드에 중단 요청이 들어온 경우다.
            // 예외 처리 과정에서 지워진 interrupt 상태를 복원하여 상위 코드도 중단 요청을 알게 한다.
            Thread.currentThread().interrupt();
            e.printStackTrace();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    // 오류를 위한 Callback 등록
    private static class DemoProducerCallback implements Callback {
        @Override
        public void onCompletion (RecordMetadata recordMetadata, Exception e) {
            // 최종 실패면 e에 예외가 전달되고, 성공이면 e가 null이며 metadata를 사용할 수 있다.
            // 이는 Kafka 전송 결과다. 컨슈머가 고객 데이터를 처리했는지까지 알려주는 것은 아니다.
            // 콜백은 일반적으로 프로듀서의 I/O 스레드에서 실행되므로 오래 걸리는 작업을 넣지 않는다.
            if(e != null) {
                e.printStackTrace();
            }
            else {
                System.out.println("전송 성공!");
                System.out.println("토픽: " + recordMetadata.topic());
                System.out.println("파티션: " + recordMetadata.partition());
                System.out.println("오프셋: " + recordMetadata.offset());
            }
        }
    }
}
