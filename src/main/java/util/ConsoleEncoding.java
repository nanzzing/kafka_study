package util;

import java.io.PrintStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

// 여러 main 메서드에서 같은 콘솔 출력 인코딩을 적용하기 위한 공용 유틸리티다.
public final class ConsoleEncoding {
    // 정적 메서드만 사용하므로 외부에서 인스턴스를 만들지 못하게 한다.
    private ConsoleEncoding() {
    }

    // 표준 출력과 오류 출력의 문자 인코딩을 맞춘다. 소스/HTTP/Kafka 데이터 변환과는 별개다.
    public static void configure() {
        // 출력 바이트와 제공하는 IntelliJ/Gradle 실행 설정을 UTF-8로 통일한다.
        // 터미널/IDE도 UTF-8로 읽도록 설정해야 한다.
        Charset charset = StandardCharsets.UTF_8;
        // 일반 로그 출력에 UTF-8을 적용한다. true는 줄 출력 등에서 자동 flush를 활성화한다.
        System.setOut(new PrintStream(System.out, true, charset));
        // 예외와 오류 로그에도 같은 인코딩을 적용한다.
        System.setErr(new PrintStream(System.err, true, charset));
        // 실행 직후 어떤 인코딩을 사용 중인지 콘솔에서 확인할 수 있게 한다.
        System.out.println("Console encoding: " + charset.name());
    }
}
