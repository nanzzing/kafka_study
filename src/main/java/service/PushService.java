package service;

import config.PushConfig;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;

// HTTP 요청/응답만 담당한다. TPS와 재시도 여부는 컨슈머가 결정한다.
public class PushService implements PushSender {
    // 문자열 API 주소를 HTTP 클라이언트가 사용하는 URI 형태로 보관한다.
    private final URI apiUri;
    // 연결을 재사용할 수 있도록 요청마다 새 클라이언트를 만들지 않고 서비스 객체에 보관한다.
    private final HttpClient httpClient = HttpClient.newBuilder()
            // 새 연결을 맺는 과정은 최대 3초 기다린다. 요청 전체의 타임아웃과 구분된다.
            .connectTimeout(Duration.ofSeconds(3)).build();

    // 일반 실행에서는 공통 설정에 지정된 API 주소를 사용한다.
    public PushService() { this(PushConfig.API_URL); }
    // 테스트에서는 임시 포트로 실행한 Mock API 주소를 전달할 수 있다.
    public PushService(String apiUrl) { this.apiUri = URI.create(apiUrl); }

    // 직접 한 번 보내기 위한 편의 메서드다. 호출할 때마다 새 요청 ID를 만든다.
    // 컨슈머의 재시도는 아래 세 인자 메서드로 기존 ID를 계속 전달한다.
    public void send(String userId, String message) throws IOException, InterruptedException {
        send(userId, message, UUID.randomUUID().toString());
    }

    @Override
    // 지정된 요청 ID로 실제 HTTP POST를 한 번 수행한다. 이 메서드 자체는 재시도하거나 TPS를 제한하지 않는다.
    public void send(String userId, String message, String requestId) throws IOException, InterruptedException {
        // 한글과 &, +, = 같은 문자가 폼의 구분자로 해석되지 않도록 각 값만 UTF-8 폼 인코딩한다.
        String body = "userId=" + URLEncoder.encode(userId, StandardCharsets.UTF_8)
                + "&message=" + URLEncoder.encode(message, StandardCharsets.UTF_8);
        // 전송 주소, 대기 시간, 헤더, 본문을 조합해 변경 불가능한 HTTP 요청을 만든다.
        HttpRequest request = HttpRequest.newBuilder(apiUri)
                // 해당 요청의 응답을 기다리는 시간 한도를 5초로 지정한다.
                .timeout(Duration.ofSeconds(5))
                // 수신 서버에 본문이 UTF-8로 인코딩된 폼 데이터임을 알려준다.
                .header("Content-Type", "application/x-www-form-urlencoded; charset=UTF-8")
                // 재시도에도 같은 ID를 사용한다. 수신 API도 이 키를 지원해야 중복이 방지된다.
                .header("Idempotency-Key", requestId)
                // 인코딩한 본문 문자열을 UTF-8 바이트로 만들어 POST 요청에 담는다.
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
        // 동기 호출이므로 응답을 받을 때까지 현재 스레드가 기다린다. 응답 본문은 사용하지 않고 버린다.
        HttpResponse<Void> response = httpClient.send(request, HttpResponse.BodyHandlers.discarding());
        // 200~299만 성공으로 인정하며, 나머지 상태는 컨슈머가 판단하도록 예외로 바꾼다.
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new PushApiException(response.statusCode());
        }
        // API 접수 성공 로그다. 실제 기기 수신 완료나 Kafka 커밋 성공을 뜻하는 로그는 아니다.
        System.out.printf("push api success: userId=%s, status=%d%n", userId, response.statusCode());
    }
}
