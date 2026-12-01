package service;

import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import static org.junit.jupiter.api.Assertions.*;

// 가짜 시간이 아니라 실제 경과 시간을 사용해 단일/다중 스레드의 호출 허가 속도를 검사한다.
class PushRateLimiterTest {
    // TPS가 0 또는 음수일 때 즉시 설정 오류가 발생해야 한다.
    @Test void rejectsNonPositiveLimit() {
        assertThrows(IllegalArgumentException.class, () -> new PushRateLimiter(0));
        assertThrows(IllegalArgumentException.class, () -> new PushRateLimiter(-1));
    }

    // 첫 허가는 즉시 가능하므로 101번째 허가까지 최소 100개의 10ms 간격, 즉 1초가 필요하다.
    @Test void oneHundredAndOnePermitsNeedAtLeastOneSecond() throws Exception {
        // 초당 최대 100회의 허가를 내주는 실제 제한기를 만든다.
        PushRateLimiter limiter = new PushRateLimiter(100);
        // 벽시계 변경에 영향을 받지 않는 시각을 저장해 실제 경과 시간을 잰다.
        long start = System.nanoTime();
        // HTTP 통신 시간에 의존하지 않고 제한기 자체가 필요한 간격을 만드는지 확인한다.
        for (int i = 0; i < 101; i++) limiter.acquire();
        // 환경이 느려 더 오래 걸리는 것은 허용하지만 1초보다 빨리 허가를 끝내면 실패다.
        assertTrue(System.nanoTime() - start >= Duration.ofSeconds(1).toNanos());
    }

    // 네 작업자가 하나의 제한기를 공유해도 각각 별도의 100 TPS 한도를 받지 않는지 검사한다.
    @Test void sharedLimiterAlsoLimitsConcurrentWorkers() throws Exception {
        // 초당 최대 100회의 허가를 내주는 실제 제한기를 만든다.
        PushRateLimiter limiter = new PushRateLimiter(100);
        // 네 스레드에서 동시에 허가를 요청하여 synchronized 보호를 실제로 사용하게 한다.
        var executor = Executors.newFixedThreadPool(4);
        // 벽시계 변경에 영향을 받지 않는 시각을 저장해 실제 경과 시간을 잰다.
        long start = System.nanoTime();
        try {
            // 작업들의 완료 결과를 모아 모든 스레드가 끝날 때까지 기다린다.
            List<Future<?>> tasks = new ArrayList<>();
            // 독립적인 작업 네 개를 스레드 풀에 제출한다.
            for (int worker = 0; worker < 4; worker++) {
                tasks.add(executor.submit(() -> {
                    // 각 작업이 26회씩 호출해 총 104개의 허가를 요청한다.
                    for (int i = 0; i < 26; i++) {
                        try { limiter.acquire(); }
                        // 작업 중 인터럽트가 발생하면 Future.get에서도 실패를 확인할 수 있도록 예외를 전파한다.
                        catch (InterruptedException failure) { throw new RuntimeException(failure); }
                    }
                }));
            }
            // 일부 스레드만 완료된 시점에서 시간을 재지 않도록 모든 작업이 끝나기를 기다린다.
            for (var task : tasks) task.get();
            // 104개 허가에는 최소 103개의 10ms 간격이 필요하므로 1,030ms 이상이어야 한다.
            assertTrue(System.nanoTime() - start >= Duration.ofMillis(1030).toNanos());
        } finally {
            // 검증이 실패하더라도 테스트가 만든 스레드 풀을 정리한다.
            executor.shutdownNow();
        }
    }

    // 아직 이전 허가가 없더라도 중단 요청이 있으면 첫 허가를 내주지 않아야 한다.
    @Test void interruptedThreadCannotAcquireEvenFirstPermit() {
        // 현재 테스트 스레드에 중단 요청이 온 상태를 만든다.
        Thread.currentThread().interrupt();
        try { assertThrows(InterruptedException.class, () -> new PushRateLimiter(100).acquire()); }
        // 현재 스레드의 인터럽트 표시를 지워 다음 테스트에 영향을 주지 않게 한다.
        finally { Thread.interrupted(); }
    }
}
