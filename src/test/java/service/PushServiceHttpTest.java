package service;

import mock.MockPushApi;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

// 실제 로컬 HTTP 서버와 클라이언트를 연결해 직렬화와 중복 접수 동작을 검증한다. Kafka 브로커는 필요 없다.
class PushServiceHttpTest {
    // 한글·이모지·폼 구분 문자가 네트워크 왕복 후에도 원문 그대로 복원되는지 검사한다.
    @Test void utf8AndFormCharactersSurviveRealHttp() throws Exception {
        // 빈 포트에 테스트 서버를 띄우고, 검증이 끝나거나 예외가 나면 자동으로 종료한다.
        try (MockPushApi api = MockPushApi.start(0)) {
            // 사용자 ID와 문구 양쪽에 특수문자를 넣어 개별 값의 폼 인코딩 처리를 확인한다.
            new PushService(api.getApiUrl()).send("사용자+1&=😀", "테스트 푸시 & + = % 😀", "utf8-1");
            // &나 +가 필드 구분자·공백으로 잘못 해석되지 않고 사용자 ID에 남아 있어야 한다.
            assertEquals("사용자+1&=😀", api.getHistory().get(0).userId());
            // 문구도 모든 문자와 공백이 원문과 일치해야 한다.
            assertEquals("테스트 푸시 & + = % 😀", api.getHistory().get(0).message());
            // 실제로 접수한 고유 요청은 한 건이어야 한다.
            assertEquals(1, api.getAcceptedCount());
        }
    }

    // 첫 실패 후 같은 ID로 다시 성공하고, 성공 후 같은 요청이 재전달되어도 한 건만 접수되는지 검사한다.
    @Test void retriesAndRedeliveryWithSameIdDoNotDuplicateAcceptedPush() throws Exception {
        // 빈 포트에 테스트 서버를 띄우고, 검증이 끝나거나 예외가 나면 자동으로 종료한다.
        try (MockPushApi api = MockPushApi.start(0)) {
            // 하나의 HTTP 클라이언트를 여러 요청에서 재사용한다.
            PushService service = new PushService(api.getApiUrl());
            // 첫 HTTP 호출만 일시적인 서버 오류를 반환하도록 설정한다.
            api.failNext("one", 1, 503);
            // PushService가 비성공 응답을 상태 코드가 담긴 예외로 바꾸는지 확인한다.
            PushApiException failure = assertThrows(PushApiException.class, () -> service.send("one", "내용", "id-1"));
            // 503은 재시도 가능한 오류로 분류되어야 한다.
            assertTrue(failure.isRetryable());
            // 동일 ID·동일 내용으로 호출한다. 성공한 뒤 다시 호출해도 새로운 접수가 생기면 안 된다.
            service.send("one", "내용", "id-1");
            // 동일 ID·동일 내용으로 호출한다. 성공한 뒤 다시 호출해도 새로운 접수가 생기면 안 된다.
            service.send("one", "내용", "id-1");
            // 처음 실패, 재시도 성공, 성공 건 재전달까지 HTTP 시도 자체는 세 번이다.
            assertEquals(3, api.getReceivedCount());
            // 실제로 접수한 고유 요청은 한 건이어야 한다.
            assertEquals(1, api.getAcceptedCount());
            // 같은 ID에 다른 내용을 넣으면 기존 요청을 덮어쓰지 않고 충돌로 거부해야 한다.
            PushApiException conflict = assertThrows(PushApiException.class,
                    () -> service.send("one", "다른 내용", "id-1"));
            // 중복 ID의 내용 불일치를 HTTP 409로 반환하는지 검사한다.
            assertEquals(409, conflict.statusCode());
            // 동일한 충돌 요청을 다시 보내도 해결되지 않으므로 재시도 불가로 분류한다.
            assertFalse(conflict.isRetryable());
            // 실제로 접수한 고유 요청은 한 건이어야 한다.
            assertEquals(1, api.getAcceptedCount());
        }
    }
}
