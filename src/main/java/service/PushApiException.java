package service;

import java.io.IOException;

// HTTP 통신은 끝났지만 성공 상태를 받지 못했을 때 사용하는 예외다.
// IOException을 상속하므로 컨슈머가 네트워크 실패와 같은 처리 구간에서 받을 수 있다.
public class PushApiException extends IOException {
    // 실패 분류와 DLQ 기록에 사용할 원래 HTTP 상태 코드다.
    private final int statusCode;

    // 상태 코드를 예외 메시지와 필드에 함께 저장한다.
    public PushApiException(int statusCode) {
        super("Push API failed: status=" + statusCode);
        this.statusCode = statusCode;
    }

    // 호출자가 DLQ 헤더 등에 기록할 수 있도록 상태 코드를 반환한다.
    public int statusCode() { return statusCode; }

    // 408은 요청 시간 초과, 429는 호출 제한, 5xx는 서버 측 오류이므로 재시도 대상으로 본다.
    public boolean isRetryable() { 
        // 그 밖의 비성공 응답은 현재 요청을 반복해도 해결되지 않는 것으로 분류한다.
        return statusCode == 408 || statusCode == 429 || statusCode >= 500;
    }
}
