// Gradle Kotlin DSL 빌드 파일이다. Java 플러그인이 컴파일·테스트·패키징 작업을 제공한다.
plugins {
    java
}

// 프로젝트 산출물을 식별하는 그룹 이름이다. Java의 package 선언과 별개의 메타데이터다.
group = "com.kafka.study"
// 아직 개발 중인 버전임을 나타낸다.
version = "1.0-SNAPSHOT"

// Java 관련 빌드 설정을 묶는다.
java {
    // Gradle 자체 실행 JDK와 별개로 소스 컴파일 등에 사용할 Java 도구 버전을 선택한다.
    toolchain {
        // 실습 기준 버전인 JDK 18을 사용한다. 해당 JDK가 환경에 준비되어 있어야 한다.
        languageVersion.set(JavaLanguageVersion.of(18))
    }
}

// 메인 코드와 테스트 코드 등 모든 Java 컴파일 작업에 공통 설정을 적용한다.
tasks.withType<JavaCompile>().configureEach {
    // Java 소스의 한글을 UTF-8로 읽어 컴파일한다.
    options.encoding = "UTF-8"
}

// runDemo, runConsumer처럼 Java 애플리케이션을 실행하는 모든 작업에 적용한다.
tasks.withType<JavaExec>().configureEach {
    // IntelliJ에서 Gradle을 통해 실행할 때도 JVM 및 콘솔 인코딩을 UTF-8로 통일한다.
    jvmArgs("-Dfile.encoding=UTF-8", "-Dsun.stdout.encoding=UTF-8", "-Dsun.stderr.encoding=UTF-8")
}

// 필요한 라이브러리를 다운로드할 저장소를 선언한다.
repositories {
    // Kafka 클라이언트, Avro, JUnit 같은 일반 라이브러리는 Maven Central에서 받는다.
    mavenCentral()
    // Confluent의 Avro 직렬화 라이브러리를 받을 수 있는 추가 저장소다.
    maven { url = uri("https://packages.confluent.io/maven/") }
}

// 애플리케이션 실행과 테스트에 필요한 외부 라이브러리를 선언한다.
dependencies {
    // KafkaProducer, KafkaConsumer, Admin API를 제공하는 Apache Kafka 클라이언트다.
    implementation("org.apache.kafka:kafka-clients:4.4.0")
    // 스키마 기반 데이터 직렬화 학습용 라이브러리다. 현재 푸시 요청은 문자열 직렬화를 사용한다.
    implementation("org.apache.avro:avro:1.12.1")
    // Avro/Schema Registry 학습 예제용 의존성이다. 현재 푸시 실행 흐름에서는 직접 사용하지 않는다.
    implementation("io.confluent:kafka-avro-serializer:8.2.5") {
        // 학습용 Apache 클라이언트 대신 Confluent 버전이 선택되지 않도록 한다.
        exclude(group = "org.apache.kafka", module = "kafka-clients")
    }
    // 테스트 소스에서만 사용하는 JUnit 5 라이브러리다.
    testImplementation("org.junit.jupiter:junit-jupiter:5.9.1")
}

// test 작업으로 실행되는 자동 테스트의 실행 방식과 출력을 설정한다.
tasks.test {
    // JUnit 5 테스트를 검색하고 실행하도록 JUnit Platform을 사용한다.
    useJUnitPlatform()
    // 테스트 JVM의 기본 문자 인코딩을 UTF-8로 설정한다.
    systemProperty("file.encoding", "UTF-8")
    // 테스트의 표준 출력과 오류 출력도 UTF-8로 맞춘다.
    jvmArgs("-Dsun.stdout.encoding=UTF-8", "-Dsun.stderr.encoding=UTF-8")
    // 테스트가 통과·생략·실패했는지 Gradle 콘솔에서 확인할 수 있게 한다.
    testLogging { events("passed", "skipped", "failed") }
}

// 공통 설정을 가진 Java 실행 작업을 등록하는 도우미다.
// name은 Gradle 명령 이름, entryPoint는 main 메서드가 있는 클래스, descriptionText는 작업 설명이다.
fun pushTask(name: String, entryPoint: String, descriptionText: String) = tasks.register<JavaExec>(name) {
    // Gradle 작업 목록에서 푸시 관련 명령을 같은 그룹으로 보여준다.
    group = "push"
    // tasks 목록에 표시할 설명을 지정한다.
    description = descriptionText
    // 컴파일된 메인 클래스와 실행에 필요한 외부 라이브러리를 JVM 클래스패스에 넣는다.
    classpath = sourceSets["main"].runtimeClasspath
    // 실행할 main 클래스의 전체 패키지 이름을 지정한다.
    mainClass.set(entryPoint)
    // 예: -Ppush.tps=50 -Ppush.count=120
    // -P로 받은 프로젝트 속성 중 push. 접두사가 붙은 값만 실행 JVM으로 전달한다.
    project.properties.filterKeys { it.startsWith("push.") }.forEach { (key, value) ->
        // Java 코드의 System.getProperty에서 읽을 수 있는 -D 속성으로 변환한다.
        systemProperty(key, value.toString())
    }
}

// 임시 토픽을 사용하는 전체 통합 데모를 실행한다.
pushTask("runDemo", "org.example.Main", "Run the isolated Kafka/HTTP end-to-end demo")
// 외부 발송 업체를 대신하는 Mock API 서버를 18080 포트에서 계속 실행한다.
pushTask("runMockApi", "mock.MockPushApi", "Run the local mock API on port 18080")
// 원본 요청 토픽을 계속 읽고 발송하는 컨슈머를 실행한다.
pushTask("runConsumer", "consumer.PushRequestConsumer", "Run the push worker")
// 설정한 개수만큼 테스트 요청을 발행하고 종료한다.
pushTask("sendPush", "producer.PushRequestProducer", "Send sample push requests")
// 원본 요청 토픽과 DLQ가 없으면 생성한다. 기존 데이터를 비우지는 않는다.
pushTask("initPushTopics", "admin.PushTopicAdmin", "Create request and DLQ topics if missing")
// 로컬 실습 원본 토픽과 DLQ의 데이터를 삭제하고 토픽 오프셋을 0으로 초기화한다.
pushTask("resetPushTopics", "admin.PushTopicAdmin", "DELETE local request/DLQ data and reset offsets to zero")
    // Java main의 args 배열에 reset을 전달하여 생성 전용 실행과 구분한다.
    .configure { args("reset") }
