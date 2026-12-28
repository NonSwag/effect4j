package dev.nonswag.effect;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LostFailureTest extends EffectTestBase {
    private void awaitReport(final String message) {
        for (var i = 0; i < 100 && reports.isEmpty(); i++) sleep(10);
        assertEquals(List.of(message), reports.stream().map(cause -> cause.error().getMessage()).toList());
    }

    @Test
    void theSecondFailureOfAGroupIsReported() {
        final var exit = Effect.all(Effect.async(() -> {
            sleep(20);
            throw new IOException("first");
        }), Effect.async(() -> {
            sleep(100);
            throw new IllegalStateException("second");
        })).exit().await(WAIT);
        assertEquals("first", causeOf(exit).error().getMessage());
        awaitReport("second");
    }

    @Test
    void aFailureAfterATimeoutIsReported() {
        final var exit = Effect.async(() -> {
            sleep(100);
            throw new IllegalStateException("late");
        }).timeout(Duration.ofMillis(20)).exit().await(WAIT);
        assertEquals(Cause.Kind.TIMEOUT, causeOf(exit).kind());
        awaitReport("late");
    }

    @Test
    void interruptedSiblingsAreNotReported() {
        Effect.all(Effect.fail(new IOException()), Effect.sleep(Duration.ofHours(1))).exit().await(WAIT);
        Effect.race(Effect.succeed(1), Effect.sleep(Duration.ofHours(1)).map(ignored -> 2)).await(WAIT);
        Effect.sleep(Duration.ofHours(1)).timeout(Duration.ofMillis(5)).exit().await(WAIT);
        sleep(50);
        assertEquals(List.of(), reports);
    }

    @Test
    void cancelActionsDoNotRunOnTheTimer() throws Exception {
        final var thread = new CompletableFuture<Thread>();
        Effect.callback(resume -> () -> {
            thread.complete(Thread.currentThread());
            sleep(500);
        }).timeout(Duration.ofMillis(20)).runAsync();
        assertNotEquals("effect-timer", thread.get(5, TimeUnit.SECONDS).getName());
        final var before = System.nanoTime();
        Effect.sleep(Duration.ofMillis(10)).await(WAIT);
        assertTrue(System.nanoTime() - before < 400_000_000L);
    }

    @Test
    void finalizersDoNotRunOnTheTimerAfterClosing() throws Exception {
        final var thread = new CompletableFuture<String>();
        Effect.sleep(Duration.ofMillis(100)).uninterruptible().ensuring(() -> thread.complete(thread())).runAsync();
        runtime.close();
        assertNotEquals("effect-timer", thread.get(5, TimeUnit.SECONDS));
    }

    @Test
    void namesAreReported() {
        final var names = new CompletableFuture<String>();
        final var named = EffectRuntime.builder().reporter(new Reporter() {
            @Override
            public void report(final Cause cause) {
                names.completeExceptionally(cause.error());
            }

            @Override
            public void report(final Cause cause, final String name) {
                names.complete(name + ": " + Reporter.describe(cause, name));
            }
        }).build();
        Effect.fail(new IOException()).named("inner").named("outer").fork(named);
        assertEquals("inner: The effect 'inner' failed and nobody handled it", names.join());
        assertTrue(causeOf(Effect.sleep(Duration.ofHours(1)).named("nap").timeout(Duration.ofMillis(5)).exit().await(WAIT))
                .error().getMessage().endsWith(": nap"));
        assertFalse(named.isClosed());
    }
}
