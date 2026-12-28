package dev.nonswag.effect.test;

import dev.nonswag.effect.Cause;
import dev.nonswag.effect.Effect;
import dev.nonswag.effect.Exit;
import dev.nonswag.effect.Schedule;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestRuntimeTest {
    private static final Duration WAIT = Duration.ofSeconds(5);

    @Test
    void hoursPassInNoTime() throws InterruptedException {
        try (var test = new TestRuntime()) {
            final var runs = new AtomicInteger();
            final var handle = Effect.async(() -> {
                if (runs.incrementAndGet() < 3) throw new IOException();
                return "done";
            }).retry(Schedule.exponential(Duration.ofHours(1))).runAsync(test.runtime());
            test.clock().awaitScheduled(1, WAIT);
            test.clock().advance(Duration.ofHours(1));
            test.clock().awaitScheduled(1, WAIT);
            test.clock().advance(Duration.ofMinutes(119));
            assertFalse(handle.isDone());
            test.clock().advance(Duration.ofMinutes(1));
            assertEquals("done", handle.await(WAIT));
            assertEquals(0, test.clock().scheduled());
        }
    }

    @Test
    void timeoutsFollowTheClock() throws InterruptedException {
        try (var test = new TestRuntime()) {
            final var handle = Effect.sleep(Duration.ofDays(2)).timeout(Duration.ofDays(1)).exit().runAsync(test.runtime());
            test.clock().awaitScheduled(2, WAIT);
            test.clock().advance(Duration.ofDays(1));
            assertEquals(Cause.Kind.TIMEOUT, assertInstanceOf(Exit.Failure.class, handle.await(WAIT)).cause().kind());
        }
    }

    @Test
    void valuesExpireWithTheClock() {
        try (var test = new TestRuntime()) {
            final var runs = new AtomicInteger();
            final var cached = Effect.of(runs::incrementAndGet).cached(Duration.ofHours(1));
            assertEquals(Exit.success(1), test.run(cached));
            test.clock().advance(Duration.ofMinutes(59));
            assertEquals(Exit.success(1), test.run(cached));
            test.clock().advance(Duration.ofMinutes(1));
            assertEquals(Exit.success(2), test.run(cached));
        }
    }

    @Test
    void recordsWhatNobodyObserved() {
        try (var test = new TestRuntime()) {
            Effect.fail(new IOException("lost")).fork(test.runtime());
            assertEquals(List.of("lost"), test.reporter().causes().stream().map(cause -> cause.error().getMessage()).toList());
        }
    }

    @Test
    void runtimesDoNotShareTheirMainThread() {
        try (var first = new TestRuntime(); var second = new TestRuntime().install()) {
            final var thread = Effect.sync(Thread::currentThread);
            final var threads = List.of(first.run(thread).getOrThrow(), second.run(thread).getOrThrow());
            assertTrue(threads.getFirst() != threads.get(1));
            assertEquals("sync", threads.get(1).getName());
            assertThrows(IllegalStateException.class, first::install);
            assertEquals(Exit.success(threads.get(1)), first.run(Effect.of(() -> thread.await(WAIT))));
        }
    }

    @Test
    void waitingForTheClockHasALimit() {
        final var clock = new TestClock();
        assertThrows(AssertionError.class, () -> clock.awaitScheduled(1, Duration.ofMillis(10)));
    }
}
