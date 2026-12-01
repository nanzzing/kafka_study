package mock;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import util.ConsoleEncoding;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

// 실제 기기에는 보내지 않는다. 실패 응답/UTF-8/중복 요청을 재현하는 로컬 API다.
public class MockPushApi implements AutoCloseable {
    // 테스트가 조회하는 요청 이력 한 건이다. record는 값 보관용 생성자·접근자·equals 등을 제공한다.
    public record Received(String userId, String message, String requestId, int status) { }
    // 동일 요청 ID에 같은 사용자와 문구가 들어왔는지 비교하기 위한 값 객체다.
    private record Payload(String userId, String message) { }
    // 로컬 포트에서 HTTP 요청을 받는 JDK 내장 서버다.
    private final HttpServer server;
    // 최대 네 개의 작업 스레드에서 HTTP 핸들러를 실행한다. 서버를 닫을 때 함께 종료한다.
    private final ExecutorService executor = Executors.newFixedThreadPool(4);
    // 최근 1초의 처리 시각을 오래된 순서대로 담는다. 지난 시각은 앞에서 제거한다.
    private final Deque<Long> requestTimes = new ArrayDeque<>();
    // 성공·실패·중복을 포함하여 receive에서 처리한 HTTP 시도를 모두 기록한다.
    private final List<Received> history = new ArrayList<>();
    // 사용자 ID별로 앞으로 반환할 실패 상태 코드 목록을 저장한다. 재시도 시나리오를 만들 때 쓴다.
    private final Map<String, Deque<Integer>> failures = new HashMap<>();
    // 성공한 요청 ID와 본문을 기억한다. 메모리 저장이므로 서버 재시작 시 중복 기록은 사라진다.
    private final Map<String, Payload> accepted = new HashMap<>();
    // receive에서 기록한 최근 1초 요청 수 중 실행 중 관측한 최댓값이다.
    private int peakTps;

    // 이미 생성한 HTTP 서버와 상태 관리 객체를 연결한다. 생성은 start 메서드를 통해 한다.
    private MockPushApi(HttpServer server) { this.server = server; }

    // 서버만 단독 실행할 때의 진입점이다. 별도로 실행하는 컨슈머가 18080 포트를 호출한다.
    public static void main(String[] args) throws IOException {
        ConsoleEncoding.configure();
        // 고정 포트를 사용해 다른 프로세스에서 API 주소를 예측할 수 있게 한다.
        MockPushApi api = start(18080);
        // JVM 종료 시 HTTP 서버와 작업 스레드를 정리하는 훅을 등록한다.
        Runtime.getRuntime().addShutdownHook(new Thread(api::stop, "mock-shutdown"));
    }

    // 서버를 만들고 시작한 뒤 테스트에서 제어할 수 있는 객체를 반환한다. port=0이면 빈 포트를 자동 할당받는다.
    public static MockPushApi start(int port) throws IOException {
        // 내 PC에서만 접근하도록 루프백 주소에 바인딩한다. 두 번째 0은 기본 연결 대기열 설정을 뜻한다.
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        MockPushApi mock = new MockPushApi(server);
        // 요청 처리에 앞에서 준비한 스레드 풀을 사용한다.
        server.setExecutor(mock.executor);
        // /push 경로로 온 요청을 이 객체의 handle 메서드에 전달한다.
        server.createContext("/push", mock::handle);
        // 네트워크 요청 수신을 시작한다. 호출한 스레드는 바로 다음 줄로 진행한다.
        server.start();
        System.out.println("Mock Push API started: " + mock.getApiUrl());
        return mock;
    }

    // HTTP 요청 한 건을 해석하고 상태 코드와 응답 본문을 돌려주는 핸들러다.
    private void handle(HttpExchange exchange) throws IOException {
        // 정상 처리 또는 예외 발생 뒤 요청/응답 스트림이 닫히도록 한다.
        try (exchange) {
            // 경로를 정확하게 검사한다. 컨텍스트 접두사에만 맞는 /push/other 같은 요청은 404로 거부한다.
            if (!"/push".equals(exchange.getRequestURI().getPath())) {
                // 없는 API 경로임을 알린다. 길이 -1은 응답 본문을 보내지 않는다는 뜻이다.
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            // 이 발송 API는 POST만 허용한다. 다른 HTTP 메서드는 405로 거부한다.
            if (!"POST".equals(exchange.getRequestMethod())) {
                // 클라이언트에 허용되는 메서드가 POST임을 알려준다.
                exchange.getResponseHeaders().set("Allow", "POST");
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            int status;
            try {
                // 요청 본문 바이트를 UTF-8 문자열로 읽는다. 아직 폼의 퍼센트 인코딩은 풀리지 않은 상태다.
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                // 폼 필드 이름과 디코딩한 값을 담을 공간이다.
                Map<String, String> form = new HashMap<>();
                // '&'로 먼저 나눈 뒤 각 항목을 디코딩해야 문구에 포함된 '&', '+'가 보존된다.
                for (String field : body.split("&")) {
                    // 이름과 값을 최대 두 조각으로 나눠 값 안의 나머지 등호를 보존한다.
                    String[] pair = field.split("=", 2);
                    // 이름과 값을 각각 디코딩한다. 값이 아예 없으면 빈 문자열로 처리한다.
                    form.put(URLDecoder.decode(pair[0], StandardCharsets.UTF_8),
                            pair.length == 2 ? URLDecoder.decode(pair[1], StandardCharsets.UTF_8) : "");
                }
                // 사용자 ID가 없으면 빈 값으로 넘겨 아래 검증에서 잘못된 요청으로 분류한다.
                String userId = form.getOrDefault("userId", "");
                // 푸시 문구를 가져온다. 누락된 필드는 빈 문자열이 된다.
                String message = form.getOrDefault("message", "");
                // 본문과 별도로 전달된 중복 처리 방지용 HTTP 헤더를 읽는다.
                String requestId = exchange.getRequestHeaders().getFirst("Idempotency-Key");
                // TPS 기록, 입력 검증, 중복 판정, 실패 시뮬레이션을 한 곳에서 처리한다.
                status = receive(userId, message, requestId);
                System.out.printf("mock push received: userId=%s, message=%s, status=%d%n", userId, message, status);
            // 잘못된 퍼센트 인코딩처럼 폼 파싱이 실패하면 HTTP 400을 반환한다.
            } catch (IllegalArgumentException invalid) {
                status = 400;
            }
            // 처리 결과에 맞는 짧은 응답 본문을 UTF-8 바이트로 만든다.
            byte[] response = (status == 200 ? "OK" : "FAILED").getBytes(StandardCharsets.UTF_8);
            // 응답 본문의 형식과 문자 인코딩을 알려준다.
            exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=UTF-8");
            // 실제 바이트 길이를 헤더로 보낸 뒤 본문을 전송한다. 한글 문자 수와 바이트 수는 다를 수 있다.
            exchange.sendResponseHeaders(status, response.length);
            exchange.getResponseBody().write(response);
        }
    }

    // 여러 HTTP 스레드가 동시에 접근해도 중복 판정과 통계 갱신이 겹치지 않도록 동기화한다.
    private synchronized int receive(String userId, String message, String requestId) {
        // 최근 1초 구간을 계산하기 위한 단조 증가 시계를 읽는다. 실제 벽시계 시각으로 쓰는 값은 아니다.
        long now = System.nanoTime();
        // 현재 처리 시각에서 1초 이상 지난 항목은 현재 구간의 TPS 계산에서 제외한다.
        while (!requestTimes.isEmpty() && now - requestTimes.peekFirst() >= TimeUnit.SECONDS.toNanos(1)) {
            requestTimes.removeFirst();
        }
        // 실패나 중복 요청도 API 호출 한 번이므로 집계에 포함한다.
        requestTimes.addLast(now);
        // 최근 1초의 현재 요청 수와 기존 최댓값 중 큰 값을 보관한다.
        peakTps = Math.max(peakTps, requestTimes.size());
        // 실패 조건이 없으면 성공 응답을 반환하도록 기본 상태를 잡는다.
        int status = 200;
        // 요청 ID가 같을 때 본문도 같은지 값 비교하기 위한 객체를 만든다.
        Payload payload = new Payload(userId, message);
        // 이 Mock API가 요구하는 필수 값 중 하나라도 없으면 접수하지 않는다.
        if (userId.isBlank() || message.isBlank() || requestId == null || requestId.isBlank()) {
            status = 400;
        // 이미 성공한 요청 ID이면 실제 접수를 다시 수행하지 않고 이전 요청과 비교한다.
        } else if (accepted.containsKey(requestId)) {
            // 같은 ID·같은 내용은 성공으로 응답하고, 같은 ID·다른 내용은 충돌(409)로 거부한다.
            status = accepted.get(requestId).equals(payload) ? 200 : 409;
        } else {
            // 해당 사용자에게 설정된 실패 시나리오가 있는지 조회한다.
            Deque<Integer> statuses = failures.get(userId);
            // 설정된 실패 코드가 남아 있으면 가장 앞의 코드 하나를 소비해 이번 응답으로 사용한다.
            if (statuses != null && !statuses.isEmpty()) status = statuses.removeFirst();
            // 성공한 요청만 중복 제거 목록에 넣는다. 실패한 요청은 같은 ID로 다시 시도할 수 있다.
            if (status == 200) accepted.put(requestId, payload);
        }
        // 시도 횟수와 본문 보존 여부를 테스트할 수 있도록 판정 결과를 이력에 남긴다.
        history.add(new Received(userId, message, requestId, status));
        return status;
    }

    // 특정 사용자의 다음 count회 호출이 지정한 오류 상태를 받도록 설정한다.
    public synchronized void failNext(String userId, int count, int status) {
        // 실패 횟수는 0 이상, 실패 응답은 400~599 범위만 허용한다.
        if (count < 0 || status < 400 || status > 599) throw new IllegalArgumentException("Invalid failure rule");
        // 사용자별 실패 목록이 아직 없으면 새로 만든 뒤 사용한다.
        Deque<Integer> statuses = failures.computeIfAbsent(userId, ignored -> new ArrayDeque<>());
        // 같은 오류 코드를 원하는 횟수만큼 순서대로 추가한다.
        for (int i = 0; i < count; i++) statuses.addLast(status);
    }

    // receive에 기록된 시도 수다. 재시도와 이미 성공한 요청의 중복 호출도 포함한다.
    public synchronized int getReceivedCount() { return history.size(); }
    // 중복 ID를 제거한 실제 성공 접수 건수다. 수신 시도 횟수와 다를 수 있다.
    public synchronized int getAcceptedCount() { return accepted.size(); }
    // 현재 서버 실행 중 관측한 최근 1초 구간 요청 수의 최댓값을 반환한다.
    public synchronized int getPeakTps() { return peakTps; }
    // 조회하는 쪽에서 서버 내부 목록을 수정하지 못하도록 변경 불가능한 복사본을 반환한다.
    public synchronized List<Received> getHistory() { return List.copyOf(history); }
    // port=0으로 시작했어도 실제 할당된 포트가 포함된 API 주소를 돌려준다.
    public String getApiUrl() { return "http://127.0.0.1:" + server.getAddress().getPort() + "/push"; }

    // 서버 수신과 작업 스레드를 종료한다. 이력은 메모리에만 있으므로 영속 저장하지 않는다.
    public void stop() {
        // 진행 중인 요청을 더 기다리는 유예 시간 없이 서버를 멈춘다.
        server.stop(0);
        // 스레드 풀에 대기 중인 작업을 취소하고 실행 중인 작업에는 인터럽트를 요청한다.
        executor.shutdownNow();
    }

    @Override
    // try-with-resources가 끝날 때 stop을 자동 호출하게 연결한다.
    public void close() { stop(); }
}
