package io.kestra.plugin.kubernetes.core;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;

class PodCompletionLogQuiescenceTest {
    private static final Duration MAX_WAIT = Duration.ofSeconds(30);
    private static final Duration QUIET_PERIOD = Duration.ofMillis(300);
    private static final Duration POLL_INTERVAL = Duration.ofMillis(20);

    @Test
    void returnsAfterTheQuietPeriodWhenNoLogArrives() throws Exception {
        var elapsed = timed(() -> PodCompletion.awaitLogQuiescence(() -> null, MAX_WAIT, QUIET_PERIOD, POLL_INTERVAL));

        assertThat(elapsed.toMillis(), greaterThanOrEqualTo(QUIET_PERIOD.toMillis()));
        assertThat(elapsed, lessThan(Duration.ofSeconds(5)));
    }

    @Test
    void waitsWhileLogsKeepArriving() throws Exception {
        var calls = new AtomicInteger();
        var start = Instant.parse("2026-01-01T00:00:00Z");
        // the first call is the initial sample, then a new log line on each of the first 20 polls (about 400ms), then nothing
        var elapsed = timed(
            () -> PodCompletion.awaitLogQuiescence(
                () -> start.plusSeconds(Math.min(calls.incrementAndGet(), 21)),
                MAX_WAIT,
                QUIET_PERIOD,
                POLL_INTERVAL
            )
        );

        assertThat(elapsed.toMillis(), greaterThanOrEqualTo(Duration.ofMillis(400).plus(QUIET_PERIOD).toMillis()));
        assertThat(elapsed, lessThan(Duration.ofSeconds(5)));
    }

    @Test
    void stopsAtTheMaximumWaitWhenLogsNeverStop() throws Exception {
        var calls = new AtomicInteger();
        var start = Instant.parse("2026-01-01T00:00:00Z");
        var maxWait = Duration.ofMillis(500);

        var elapsed = timed(
            () -> PodCompletion.awaitLogQuiescence(
                () -> start.plusSeconds(calls.incrementAndGet()),
                maxWait,
                QUIET_PERIOD,
                POLL_INTERVAL
            )
        );

        assertThat(elapsed.toMillis(), greaterThanOrEqualTo(maxWait.toMillis()));
        assertThat(elapsed, lessThan(Duration.ofSeconds(5)));
    }

    private static Duration timed(Waiting waiting) throws InterruptedException {
        var start = System.nanoTime();
        waiting.run();
        return Duration.ofNanos(System.nanoTime() - start);
    }

    @FunctionalInterface
    private interface Waiting {
        void run() throws InterruptedException;
    }
}
