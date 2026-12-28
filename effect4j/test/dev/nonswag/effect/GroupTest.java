package dev.nonswag.effect;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GroupTest extends EffectTestBase {
    private static final Effect<Integer> NEVER = Effect.sleep(Duration.ofHours(1)).map(ignored -> 0);

    @Test
    void limitsHowManyRunAtTheSameTime() {
        final var running = new AtomicInteger();
        final var most = new AtomicInteger();
        final var items = IntStream.range(0, 40).boxed().toList();
        final var results = Effect.forEach(items, 3, item -> Effect.run(() -> most.accumulateAndGet(running.incrementAndGet(), Math::max))
                .andThen(Effect.sleep(Duration.ofMillis(2)))
                .andThen(Effect.async(() -> {
                    running.decrementAndGet();
                    return item * 2;
                }))).await(WAIT);
        assertEquals(items.stream().map(item -> item * 2).toList(), results);
        assertEquals(3, most.get());
    }

    @Test
    void doesNotGrowTheStack() {
        final var items = IntStream.range(0, 100_000).boxed().toList();
        assertEquals(items, Effect.forEach(items, 1, Effect::succeed).await(WAIT));
        assertEquals(items, Effect.forEach(items, 2, item -> Effect.sync(() -> item)).await(WAIT));
    }

    @Test
    void everyItemStartsInTheContextOfTheGroup() {
        final var threads = Effect.sync(() -> 0).flatMap(ignored -> Effect.forEach(List.of(1, 2, 3, 4), 1, item -> {
            final var thread = thread();
            return Effect.async(() -> thread);
        })).await(WAIT);
        assertEquals(List.of("fake-sync", "fake-sync", "fake-sync", "fake-sync"), threads);
    }

    @Test
    void aFailureStopsTheRest() {
        final var started = new AtomicInteger();
        final var exit = Effect.forEach(IntStream.range(0, 100).boxed().toList(), 1, item -> Effect.async(() -> {
            if (started.incrementAndGet() == 3) throw new IOException("third");
            return item;
        })).exit().await(WAIT);
        assertEquals("third", causeOf(exit).error().getMessage());
        assertEquals(3, started.get());
    }

    @Test
    void aMapperThatThrowsFailsTheGroup() {
        assertEquals("mapper", causeOf(Effect.forEach(List.of(1), 1, item -> {
            throw new IllegalStateException("mapper");
        }).exit().await(WAIT)).error().getMessage());
        assertThrows(IllegalArgumentException.class, () -> Effect.forEach(List.of(1), 0, Effect::succeed));
        assertEquals(Arrays.asList(null, 1), Effect.forEach(Arrays.asList(null, 1), 1, Effect::succeed).await(WAIT));
    }

    @Test
    void theFastestEndsARace() {
        final var interrupted = new AtomicBoolean();
        assertEquals(1, Effect.race(NEVER.onInterrupt(() -> interrupted.set(true)), Effect.async(() -> 1)).await(WAIT));
        assertFalse(Effect.race(NEVER, Effect.<Integer>fail(new IOException())).exit().await(WAIT).isSuccess());
        for (var i = 0; i < 100 && !interrupted.get(); i++) sleep(10);
        assertTrue(interrupted.get());
        for (var i = 0; i < 100 && runtime.running() > 0; i++) sleep(10);
        assertEquals(0, runtime.running());
    }

    @Test
    void theFirstSuccessIgnoresFailures() {
        assertEquals(2, Effect.firstSuccessOf(Effect.<Integer>fail(new IOException("a")), Effect.async(() -> 2), NEVER).await(WAIT));
        final var error = causeOf(Effect.firstSuccessOf(Effect.fail(new IOException("a")), Effect.fail(new IOException("b"))).exit().await(WAIT)).error();
        assertEquals("a", error.getMessage());
        assertEquals("b", error.getSuppressed()[0].getMessage());
        assertEquals(List.of(), reports);
    }

    @Test
    void collectsEveryOutcome() {
        final var exits = Effect.allExits(List.of(Effect.async(() -> 1), Effect.<Integer>fail(new IOException()),
                Effect.<Integer>failCause(Cause.interruption("stopped")))).await(WAIT);
        assertEquals(Exit.success(1), exits.getFirst());
        assertEquals(Cause.Kind.FAILURE, causeOf(exits.get(1)).kind());
        assertEquals(Cause.Kind.INTERRUPTION, causeOf(exits.get(2)).kind());
    }

    @Test
    void interruptingTheGroupInterruptsTheRunningOnes() {
        final var interrupted = new AtomicInteger();
        final var started = new AtomicInteger();
        final var effects = new ArrayList<Effect<Integer>>();
        for (var i = 0; i < 10; i++)
            effects.add(Effect.run(started::incrementAndGet).andThen(NEVER).onInterrupt(interrupted::incrementAndGet));
        final var handle = Effect.all(effects, 4).runAsync();
        for (var i = 0; i < 100 && started.get() < 4; i++) sleep(10);
        handle.cancel();
        awaitExit(handle);
        for (var i = 0; i < 100 && interrupted.get() < 4; i++) sleep(10);
        assertEquals(4, started.get());
        assertEquals(4, interrupted.get());
    }

    @Test
    void zipsSeveralEffects() {
        assertEquals("abc", Effect.zip(Effect.succeed("a"), Effect.async(() -> "b"), Effect.sync(() -> "c"), (a, b, c) -> a + b + c).await(WAIT));
        assertEquals("abcd", Effect.zip(Effect.succeed("a"), Effect.async(() -> "b"), Effect.sync(() -> "c"), Effect.succeed("d"),
                (a, b, c, d) -> a + b + c + d).await(WAIT));
    }
}
