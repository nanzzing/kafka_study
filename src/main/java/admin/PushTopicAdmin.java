package admin;

import config.PushConfig;
import util.ConsoleEncoding;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.TopicExistsException;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

// 로컬 실습용 push-request 토픽의 메시지를 정리하는 관리 클래스다.
public class PushTopicAdmin {
    // 토픽과 그룹 정보를 관리하는 Kafka Admin 클라이언트를 만든다. 호출한 쪽에서 반드시 닫아야 한다.
    public static Admin connect() {
        // 관리 API도 프로듀서·컨슈머와 별도의 접속 및 대기 시간 설정을 사용한다.
        Properties config = new Properties();
        // 관리 대상 클러스터의 최초 접속 주소를 지정한다.
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, PushConfig.BOOTSTRAP_SERVERS);
        // 관리 API 작업의 기본 제한 시간을 10초로 잡는다.
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10_000);
        // 브로커에 보내는 개별 요청은 최대 5초 동안 응답을 기다린다.
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        // 실제로 연결을 관리할 클라이언트 객체를 생성해 반환한다.
        return Admin.create(config);
    }

    // 가변 인자로 받은 토픽들을 없을 때만 만든다. 이미 있는 토픽의 설정이나 데이터는 바꾸지 않는다.
    public static void ensureTopics(String... topics) throws Exception {
        // 작업 성공 여부와 관계없이 이 블록이 끝나면 관리 클라이언트를 닫는다.
        try (Admin admin = connect()) {
            // 요청 토픽과 DLQ처럼 여러 토픽을 순서대로 준비한다.
            for (String topic : topics) {
                try {
                    // 파티션은 3개, 리더를 포함한 복제 계수는 1로 생성한다. 단일 브로커 실습을 위한 설정이다.
                    admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1)))
                            .all().get(15, TimeUnit.SECONDS);
                } catch (ExecutionException failure) {
                    // 이미 존재한다는 오류만 정상으로 취급한다. 접속 실패나 권한 오류 등은 숨기지 않는다.
                    if (!(failure.getCause() instanceof TopicExistsException)) throw failure;
                }
            }
        }
    }

    // 일반 실습의 원본 토픽과 DLQ를 각각 비운다. 해당 토픽에 저장된 모든 메시지가 삭제된다.
    public static void reset() throws Exception {
        reset(PushConfig.REQUEST_TOPIC);
        reset(PushConfig.DLQ_TOPIC);
    }

    // 지정한 토픽을 삭제·재생성해 각 파티션의 시작/끝 오프셋을 0으로 돌린다.
    public static void reset(String topicName) throws Exception {
        // 삭제/재생성은 이 프로젝트의 로컬 실습 브로커로 제한한다.
        if (!List.of("localhost:19092", "127.0.0.1:19092").contains(PushConfig.BOOTSTRAP_SERVERS)) {
            throw new IllegalStateException("Topic reset is only allowed on the local study broker :19092");
        }
        // 이번 초기화에서 사용할 토픽 이름을 고정한다.
        final String TOPIC = topicName;
        // 작업 성공 여부와 관계없이 이 블록이 끝나면 관리 클라이언트를 닫는다.
        try (Admin admin = connect()) {
            // 토픽을 사용 중인 컨슈머가 있는지 검사하기 위해 클러스터의 컨슈머 그룹 목록을 조회한다.
            var groups = admin.listConsumerGroups().all().get(10, TimeUnit.SECONDS);
            // 그룹이 있을 때만 상세 멤버 정보와 할당 파티션을 추가로 조회한다.
            if (!groups.isEmpty()) {
                // 각 그룹의 ID를 모아 어떤 멤버들이 어떤 파티션을 맡고 있는지 조회한다.
                var descriptions = admin.describeConsumerGroups(groups.stream().map(g -> g.groupId()).toList())
                        .all().get(10, TimeUnit.SECONDS);
                // 그룹 → 멤버 → 할당 파티션 순서로 펼쳐 초기화 대상 토픽을 맡은 멤버가 있는지 확인한다.
                boolean active = descriptions.values().stream().flatMap(g -> g.members().stream())
                        .flatMap(m -> m.assignment().topicPartitions().stream()).anyMatch(p -> p.topic().equals(TOPIC));
                // 할당된 컨슈머가 있으면 초기화를 중단한다. 검사 후에도 프로듀서·컨슈머를 새로 시작하지 않아야 한다.
                if (active) throw new IllegalStateException("Stop consumers before resetting " + TOPIC);
            }
            // 삭제하기 전에 기존 토픽의 파티션과 복제본 배치 정보를 가져온다.
            TopicDescription topic = admin.describeTopics(List.of(TOPIC))
                    .allTopicNames().get(15, TimeUnit.SECONDS).get(TOPIC);

            // 파티션 번호별 복제본 브로커 ID 목록을 보관해 기존 배치를 그대로 복원한다.
            Map<Integer, List<Integer>> replicaAssignments = new LinkedHashMap<>();
            // 재생성 후 각 파티션의 끝 오프셋을 조회하기 위한 요청 목록이다.
            Map<TopicPartition, OffsetSpec> latest = new LinkedHashMap<>();
            // 재생성 후 각 파티션의 시작 오프셋을 조회하기 위한 요청 목록이다.
            Map<TopicPartition, OffsetSpec> earliest = new LinkedHashMap<>();
            // 기존 모든 파티션의 복제 배치와 오프셋 조회 대상을 준비한다.
            for (TopicPartitionInfo partition : topic.partitions()) {
                // 복제본 노드 객체에서 ID만 추출한다. 복제본 목록 순서도 유지한다.
                replicaAssignments.put(partition.partition(), partition.replicas().stream()
                        .map(Node::id).toList());
                // 토픽 이름과 파티션 번호를 묶은 조회 키를 만든다.
                TopicPartition topicPartition = new TopicPartition(TOPIC, partition.partition());
                latest.put(topicPartition, OffsetSpec.latest());
                earliest.put(topicPartition, OffsetSpec.earliest());
            }

            // 토픽에 직접 설정한 값도 저장한다. 브로커 기본값은 재생성 시 다시 적용된다.
            // 브로커 전체 설정이 아니라 특정 토픽의 설정을 조회한다고 지정한다.
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, TOPIC);
            Config topicConfig = admin.describeConfigs(List.of(resource))
                    .all().get(15, TimeUnit.SECONDS).get(resource);
            Map<String, String> configs = new LinkedHashMap<>();
            for (ConfigEntry entry : topicConfig.entries()) {
                // 토픽에 명시적으로 설정된 값만 복사한다. 상속된 브로커 기본값은 복사하지 않는다.
                if (entry.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG) {
                    configs.put(entry.name(), entry.value());
                }
            }

            // deleteRecords()는 오프셋 번호를 초기화하지 않으므로 토픽 자체를 삭제한다.
            // 이 메서드는 실습용 토픽에서만 사용하며, 기존 메시지는 모두 삭제된다.
            NewTopic newTopic = new NewTopic(TOPIC, replicaAssignments).configs(configs);
            admin.deleteTopics(List.of(TOPIC)).all().get(15, TimeUnit.SECONDS);

            // 기존과 동일한 파티션 수, 복제본 배치 및 토픽 설정으로 다시 생성한다.
            recreateTopic(admin, newTopic);

            // 재생성 직후에는 브로커에 메타데이터가 아직 반영되지 않았을 수 있다.
            verifyReset(admin, TOPIC, topic.topicId(), earliest, latest);
        }
    }

    // 삭제 완료가 클러스터에 반영되는 동안 발생할 수 있는 토픽 이름 충돌을 재시도한다.
    private static void recreateTopic(Admin admin, NewTopic newTopic) throws Exception {
        // 재생성 재시도 루프의 기준 기한을 정한다. 각 관리 API 호출에는 별도 대기 시간도 적용된다.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (true) {
            try {
                // 준비한 배치와 설정으로 새 토픽을 만들고 완료를 최대 15초 기다린다.
                admin.createTopics(List.of(newTopic)).all().get(15, TimeUnit.SECONDS);
                return;
            } catch (ExecutionException e) {
                // 삭제 처리가 아직 반영되지 않아 토픽이 존재한다면 잠시 기다린 뒤 다시 생성한다.
                if (!(e.getCause() instanceof TopicExistsException) || System.nanoTime() >= deadline) {
                    throw e;
                }
                // 브로커 상태를 너무 자주 조회하지 않도록 다음 시도 전에 200ms 기다린다.
                Thread.sleep(200);
            }
        }
    }

    // 이름만 같은 기존 토픽을 잘못 확인하지 않도록 토픽 ID 변경과 오프셋을 함께 검증한다.
    private static void verifyReset(Admin admin, String TOPIC, Uuid oldTopicId,
                                    Map<TopicPartition, OffsetSpec> earliest,
                                    Map<TopicPartition, OffsetSpec> latest) throws Exception {
        // 메타데이터와 리더 준비 상태를 반복 확인할 기준 기한을 30초 뒤로 잡는다.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);

        while (System.nanoTime() < deadline) {
            try {
                TopicDescription recreated = admin.describeTopics(List.of(TOPIC))
                        .allTopicNames().get(5, TimeUnit.SECONDS).get(TOPIC);

                // 토픽 ID가 바뀌고 모든 파티션의 리더가 준비되면 오프셋을 조회한다.
                if (!recreated.topicId().equals(oldTopicId)
                        && recreated.partitions().size() == latest.size()
                        && recreated.partitions().stream().allMatch(p -> p.leader() != null && !p.leader().isEmpty())) {
                    // earliest 조회 결과는 현재 읽을 수 있는 가장 앞 위치다. 새 빈 토픽에서는 0이어야 한다.
                    Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> startOffsets =
                            admin.listOffsets(earliest).all().get(5, TimeUnit.SECONDS);
                    // latest 조회 결과는 다음 메시지가 추가될 끝 위치다. 새 빈 토픽에서는 이것도 0이어야 한다.
                    Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets =
                            admin.listOffsets(latest).all().get(5, TimeUnit.SECONDS);

                    // 모든 파티션의 시작 및 끝 오프셋이 0인지 검증한다.
                    for (TopicPartition partition : latest.keySet()) {
                        long start = startOffsets.get(partition).offset();
                        long end = endOffsets.get(partition).offset();
                        // 둘 중 하나라도 0이 아니면 요청했던 완전 초기화가 확인되지 않은 것이다.
                        if (start != 0 || end != 0) {
                            throw new IllegalStateException("Topic offset was not reset: " + partition);
                        }
                        // 각 파티션의 검증 결과를 출력해 초기화 여부를 확인할 수 있게 한다.
                        System.out.printf("Topic reset: %s, partition=%d, start=%d, end=%d%n",
                                TOPIC, partition.partition(), start, end);
                    }
                    return;
                }
            } catch (ExecutionException e) {
                // 토픽이 아직 없거나 리더를 찾을 수 없는 등 일시적인 오류만 다시 시도한다.
                if (!(e.getCause() instanceof RetriableException)) {
                    throw e;
                }
            } catch (java.util.concurrent.TimeoutException e) {
                // 조회 응답이 늦더라도 전체 대기 시간 안에서는 다시 시도한다.
            }
            // 브로커 상태를 너무 자주 조회하지 않도록 다음 시도 전에 200ms 기다린다.
            Thread.sleep(200);
        }
        // 기한 내 새 토픽의 준비 상태를 확인하지 못하면 초기화 성공으로 보고하지 않는다.
        throw new IllegalStateException("Topic reset verification timed out: " + TOPIC);
    }

    // Gradle의 initPushTopics와 resetPushTopics가 공통으로 사용하는 진입점이다.
    public static void main(String[] args) throws Exception {
        ConsoleEncoding.configure();
        // 초기화 명령이더라도 토픽이 없는 경우 먼저 기본 토픽을 준비한다.
        ensureTopics(PushConfig.REQUEST_TOPIC, PushConfig.DLQ_TOPIC);
        // 실행 인자로 reset을 명시한 경우에만 데이터 삭제와 재생성을 수행한다.
        if (args.length > 0 && "reset".equals(args[0])) reset();
        // 인자가 없으면 토픽 존재만 보장하고 준비 완료를 알린다.
        else System.out.println("Push topics ready: " + PushConfig.REQUEST_TOPIC + ", " + PushConfig.DLQ_TOPIC);
    }
}
