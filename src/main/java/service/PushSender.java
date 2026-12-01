package service;

import java.io.IOException;

// 컨슈머의 처리 정책을 HTTP 연결 없이도 검증할 수 있는 발송 경계다.
// 추상 메서드가 하나뿐인 인터페이스임을 컴파일러가 검사한다. 테스트에서는 가짜 발송 구현을 넣을 수 있다.
@FunctionalInterface
public interface PushSender {
    // 사용자에게 문구를 보내는 공통 계약이다. requestId는 재시도마다 동일하게 전달한다.
    // I/O 실패는 재시도 판단에 쓰이고, 인터럽트는 종료 요청으로 호출자에게 전달한다.
    void send(String userId, String message, String requestId) throws IOException, InterruptedException;
}
