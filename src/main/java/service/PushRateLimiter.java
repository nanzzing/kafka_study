package service;

import java.util.concurrent.TimeUnit;

// 푸시 API 요청 사이에 최소 간격을 두어 초당 호출 횟수를 제한한다.
public class PushRateLimiter {
    // 연속된 호출 허가 사이에 유지할 최소 간격이다. 정밀한 시간 비교를 위해 나노초로 저장한다.
    private final long intervalNanos;
    // 직전 호출을 허용한 시각이다. 실제 HTTP 응답 완료 시각과는 다르다.
    private long lastPermitTime;
    // 첫 요청은 비교할 이전 시각이 없으므로 기다리지 않고 허용한다.
    private boolean firstRequest = true;

    // 초당 최대 허가 횟수를 받아 요청 사이의 최소 간격으로 바꾼다.
    public PushRateLimiter(int maxTps) {
        // 0으로 나누거나 음수 간격이 생기지 않도록 설정값을 검사한다.
        if (maxTps <= 0) {
            throw new IllegalArgumentException("maxTps must be positive");
        }
        // 100 TPS라면 1초 / 100 = 10ms마다 한 건씩 호출할 수 있다.
        // 정수 나눗셈을 올림 처리하여 간격이 짧아지는 것을 막는다. 1초는 1,000,000,000나노초다.
        intervalNanos = (TimeUnit.SECONDS.toNanos(1) + maxTps - 1) / maxTps;
    }

    // 여러 스레드가 같은 제한기를 사용해도 한 번에 하나씩 호출 허용 시간을 계산한다.
    public synchronized void acquire() throws InterruptedException {
        // 첫 호출이라도 이미 중단 요청이 있으면 허가하지 않는다.
        if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Rate limiter interrupted");
        // 두 번째 허가부터는 직전 허가와의 시간 간격을 검사한다.
        if (!firstRequest) {
            // nanoTime()은 시스템 시각 변경의 영향을 받지 않는 경과 시간 측정용이다.
            long remaining = intervalNanos - (System.nanoTime() - lastPermitTime);
            // 잠에서 깬 뒤에도 실제 경과 시간이 부족하면 다시 기다린다.
            while (remaining > 0) {
                // 아직 다음 요청을 보낼 시간이 아니면 남은 시간만큼 기다린다.
                TimeUnit.NANOSECONDS.sleep(remaining);
                // 고정 횟수만큼 자는 대신 현재까지 실제로 흐른 시간을 기준으로 남은 시간을 재계산한다.
                remaining = intervalNanos - (System.nanoTime() - lastPermitTime);
            }
        }

        // 첫 요청은 즉시 허용하고, 다음 요청은 이 시점부터 최소 간격을 지킨다.
        lastPermitTime = System.nanoTime();
        // 다음 acquire 호출부터는 최소 간격을 적용한다.
        firstRequest = false;
    }
}
