package dev.nonswag.effect;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FiberTest extends EffectTestBase {
    private static final FiberLocal<String> REQUEST = new FiberLocal<>("none");

    @Test
    void interruptsBlockingSteps() throws InterruptedException {
        final var started = new CountDownLatch(1);
        final var flag = new AtomicBoolean();
        final var handle = Effect.interruptible(() -> {
            started.countDown();
            Thread.sleep(60_000);
            return 1;
        }).ensuring(() -> flag.set(Thread.currentThread().isInterrupted())).runAsync();
        started.await();
        handle.cancel();
        assertEquals(Cause.Kind.INTERRUPTION, causeOf(awaitExit(handle)).kind());
        assertFalse(flag.get());
        assertEquals(Cause.Kind.TIMEOUT, causeOf(Effect.interruptible(() -> {
            Thread.sleep(60_000);
            return 1;
        }).timeout(Duration.ofMillis(10)).exit().await(WAIT)).kind());
    }

    @Test
    void protectedBlockingStepsAreNotInterrupted() throws InterruptedException {
        final var started = new CountDownLatch(1);
        final var finished = new AtomicBoolean();
        final var handle = Effect.interruptible(() -> {
            started.countDown();
            Thread.sleep(100);
            return finished.compareAndSet(false, true);
        }).uninterruptible().runAsync();
        started.await();
        handle.cancel();
        awaitExit(handle);
        assertTrue(finished.get());
    }

    @Test
    void theThreadOfABlockingStepIsCleanAfterwards() {
        final var dirty = new AtomicInteger();
        for (var i = 0; i < 2000; i++) {
            final var handle = Effect.interruptible(() -> 1).runAsync();
            handle.cancel();
            awaitExit(handle);
            Effect.async(() -> {
                if (Thread.currentThread().isInterrupted()) dirty.incrementAndGet();
            }).await(WAIT);
        }
        assertEquals(0, dirty.get());
    }

    @Test
    void localValuesFollowTheEffect() {
        final var seen = Collections.synchronizedList(new ArrayList<String>());
        final Effect<?> look = Effect.run(() -> seen.add(REQUEST.current()));
        REQUEST.with("a", look.andThen(Effect.async(() -> seen.add(REQUEST.current())))
                .andThen(Effect.sleep(Duration.ofMillis(5))).andThen(look)
                .andThen(REQUEST.with("b", Effect.sync(() -> seen.add(REQUEST.current()))))
                .andThen(REQUEST.get().tap(seen::add))
                .andThen(Effect.sync(() -> seen.add(REQUEST.current())).timeout(WAIT))
        ).andThen(Effect.sync(() -> seen.add(REQUEST.current()))).await(WAIT);
        assertEquals(List.of("a", "a", "a", "b", "a", "a", "none"), seen);
        assertEquals("none", REQUEST.current());
        assertEquals("none", Effect.async(REQUEST::current).await(WAIT));
    }

    @Test
    void localValuesAreRestoredAfterFailuresAndInheritedBySeparateRuns() {
        assertEquals("none", REQUEST.with("a", Effect.<String>fail(new Exception())).catchAll(error -> REQUEST.get()).await(WAIT));
        assertEquals("a", REQUEST.with("a", Effect.of(() -> Effect.async(REQUEST::current).runAsync())).await(WAIT).await(WAIT));
    }

    @Test
    void yieldingLetsOthersRun() {
        final var order = Collections.synchronizedList(new ArrayList<Integer>());
        Effect.sync(() -> {
            Effect.run(() -> order.add(1)).andThen(Effect.yieldNow()).andThen(Effect.run(() -> order.add(3))).fork();
            Effect.run(() -> order.add(2)).fork();
        }).await(WAIT);
        Effect.sync(() -> {
        }).await(WAIT);
        assertEquals(List.of(1, 2, 3), order);
        assertEquals("fake-sync", Effect.sync(() -> 1).andThen(Effect.yieldNow()).andThen(Effect.of(EffectTestBase::thread)).await(WAIT));
    }

    @Test
    void runtimesDescribeWhatIsRunning() {
        final var handle = Effect.sync(() -> 1).andThen(Effect.sleep(Duration.ofHours(1))).named("nap").runAsync();
        for (var i = 0; i < 100 && !runtime.effects().getFirst().state().contains("delay"); i++) sleep(10);
        final var effect = runtime.effects().getFirst();
        assertEquals("nap", effect.name());
        assertEquals("sync", effect.context());
        assertEquals("waiting for a delay", effect.state());
        handle.cancel();
        awaitExit(handle);
        assertEquals(List.of(), runtime.effects());
    }

    @Test
    void shutdownTellsWhatDidNotFinish() {
        final var impatient = EffectRuntime.builder().closeTimeout(Duration.ofMillis(20)).reporter(reports::add).build();
        Effect.sleep(Duration.ofSeconds(1)).uninterruptible().named("stubborn").runAsync(impatient);
        Effect.sleep(Duration.ofHours(1)).named("polite").runAsync(impatient);
        final var left = impatient.shutdown();
        assertEquals(List.of("stubborn"), left.stream().map(RunningEffect::name).toList());
        assertTrue(impatient.isClosed());
    }

    @Test
    void effectsRunOnRuntimesThatAreNotInstalled() {
        final var context = singleThread("other-sync");
        try (var other = EffectRuntime.builder().sync(context).build()) {
            final var effect = Effect.sync(EffectTestBase::thread);
            assertEquals("other-sync", effect.await(other, WAIT));
            assertEquals("other-sync", effect.runAsync(other).await(WAIT));
            assertEquals("other-sync", effect.toFuture(other).join());
            assertEquals("fake-sync", effect.await(WAIT));
        }
    }

    @Test
    void whenChecksItsConditionEachTime() {
        final var runs = new AtomicInteger();
        final var enabled = new AtomicBoolean();
        final var effect = Effect.when(enabled::get, Effect.of(runs::incrementAndGet));
        assertNull(effect.await(WAIT));
        enabled.set(true);
        effect.await(WAIT);
        assertEquals(1, runs.get());
    }
}
