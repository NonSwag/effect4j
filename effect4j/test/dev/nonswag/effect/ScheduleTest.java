package dev.nonswag.effect;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ScheduleTest extends EffectTestBase {
    private static final long SECOND = 1_000_000_000L;

    @Test
    void delaysGrowUpToTheLimit() {
        final var schedule = Schedule.exponential(Duration.ofSeconds(1)).maxDelay(Duration.ofSeconds(5));
        assertEquals(SECOND, schedule.next(0, 0));
        assertEquals(2 * SECOND, schedule.next(1, 0));
        assertEquals(4 * SECOND, schedule.next(2, 0));
        assertEquals(5 * SECOND, schedule.next(3, 0));
        assertEquals(5 * SECOND, schedule.next(1_000_000, 0));
        assertTrue(Schedule.exponential(Duration.ofSeconds(1)).next(33, 0) > 0);
        assertEquals(Long.MAX_VALUE, Schedule.exponential(Duration.ofSeconds(1)).next(34, 0));
    }

    @Test
    void schedulesEnd() {
        assertTrue(Schedule.spaced(Duration.ZERO).times(2).next(1, 0) >= 0);
        assertTrue(Schedule.spaced(Duration.ZERO).times(2).next(2, 0) < 0);
        final var timed = Schedule.spaced(Duration.ofSeconds(1)).within(Duration.ofSeconds(3));
        assertEquals(SECOND, timed.next(0, 2 * SECOND));
        assertTrue(timed.next(0, 2 * SECOND + 1) < 0);
        assertThrows(IllegalArgumentException.class, () -> timed.times(-1));
    }

    @Test
    void jitterShortensByUpToAHalf() {
        final var schedule = Schedule.spaced(Duration.ofSeconds(1)).jittered();
        for (var i = 0; i < 1000; i++) {
            final var delay = schedule.next(i, 0);
            assertTrue(delay >= SECOND / 2 && delay <= SECOND);
        }
    }

    @Test
    void retriesOnlyWhatIsWorthIt() {
        final var runs = new AtomicInteger();
        final var failing = Effect.of(() -> {
            if (runs.incrementAndGet() < 3) throw new IOException("retry");
            throw new IllegalStateException("bug");
        });
        final var exit = failing.retry(Schedule.spaced(Duration.ofMillis(1)).times(10), cause -> cause.kind() == Cause.Kind.FAILURE).exit().await(WAIT);
        assertEquals("bug", causeOf(exit).error().getMessage());
        assertEquals(3, runs.get());
    }

    @Test
    void repeatsAndProducesTheLastValue() {
        final var runs = new AtomicInteger();
        final var repeating = Effect.of(runs::incrementAndGet).repeat(Schedule.spaced(Duration.ZERO).times(100_000));
        assertEquals(100_001, repeating.await(WAIT));
        assertEquals(200_002, repeating.await(WAIT));
    }

    @Test
    void timeoutToOnlyReplacesItsOwnTimeout() {
        assertEquals(1, Effect.succeed(1).timeoutTo(WAIT, Effect.succeed(2)).await(WAIT));
        assertEquals(2, Effect.sleep(Duration.ofHours(1)).map(ignored -> 1).timeoutTo(Duration.ofMillis(5), Effect.succeed(2)).await(WAIT));
        final var inner = Effect.sleep(Duration.ofHours(1)).timeout(Duration.ofMillis(5)).map(ignored -> 1).timeoutTo(WAIT, Effect.succeed(2));
        assertEquals(Cause.Kind.TIMEOUT, causeOf(inner.exit().await(WAIT)).kind());
    }
}
