package dev.nonswag.effect;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CoordinationTest extends EffectTestBase {
    private static final Effect<Integer> NEVER = Effect.sleep(Duration.ofHours(1)).map(ignored -> 0);

    @Test
    void aSemaphoreLimitsSeparateEffects() {
        final var semaphore = new Semaphore(2);
        final var running = new AtomicInteger();
        final var most = new AtomicInteger();
        final var handles = new ArrayList<Handle<Integer>>();
        for (var i = 0; i < 200; i++) {
            handles.add(semaphore.run(Effect.async(() -> most.accumulateAndGet(running.incrementAndGet(), Math::max))
                    .andThen(Effect.yieldNow()).andThen(Effect.of(running::decrementAndGet))).runAsync());
        }
        for (final var handle : handles) handle.await(WAIT);
        assertTrue(most.get() <= 2);
        assertEquals(2, semaphore.available());
    }

    @Test
    void whoStopsWaitingForPermitsMakesRoomForOthers() {
        final var semaphore = new Semaphore(3);
        final var holder = semaphore.run(2, NEVER).runAsync();
        final var big = semaphore.run(3, Effect.succeed(1)).runAsync();
        final var small = semaphore.run(Effect.succeed(2)).runAsync();
        assertFalse(small.isDone());
        big.cancel();
        assertEquals(2, small.await(WAIT));
        holder.cancel();
        awaitExit(holder);
        assertEquals(3, semaphore.available());
        assertThrows(IllegalArgumentException.class, () -> semaphore.run(4, NEVER));
    }

    @Test
    void permitsAreNotLostWhenWaitingEffectsAreCancelled() {
        final var semaphore = new Semaphore(1);
        final var handles = IntStream.range(0, 2000).mapToObj(i -> semaphore.run(Effect.async(() -> i)).runAsync()).toList();
        for (var i = 0; i < handles.size(); i += 2) handles.get(i).cancel();
        for (final var handle : handles) awaitExit(handle);
        for (var i = 0; i < 100 && semaphore.available() == 0; i++) sleep(10);
        assertEquals(1, semaphore.available());
    }

    @Test
    void aLockNoticesThatItWaitsForItself() {
        final var lock = new KeyedLock<String>();
        final var nested = lock.run("a", lock.run("a", Effect.succeed(1)).timeout(WAIT)).exit().await(WAIT);
        assertInstanceOf(IllegalStateException.class, causeOf(nested).error());
        assertEquals(1, lock.run("a", lock.run("b", Effect.succeed(1))).await(WAIT));
        assertEquals(2, lock.run("a", Effect.succeed(2)).await(WAIT));
    }

    @Test
    void aTakenLockUsesTheFallback() {
        final var lock = new KeyedLock<String>();
        final var holder = lock.run("a", NEVER).runAsync();
        assertEquals(2, lock.runOrElse("a", Effect.succeed(1), Effect.succeed(2)).await(WAIT));
        holder.cancel();
        awaitExit(holder);
        assertEquals(1, lock.runOrElse("a", Effect.succeed(1), Effect.succeed(2)).await(WAIT));
        assertEquals(1, lock.runOrElse("a", Effect.succeed(1), Effect.succeed(2)).await(WAIT));
    }

    @Test
    void aDeferredValueReachesEveryone() {
        final var deferred = new Deferred<Integer>();
        final var handles = IntStream.range(0, 10).mapToObj(i -> deferred.await().map(value -> value + i).runAsync()).toList();
        final var cancelled = deferred.await().runAsync();
        cancelled.cancel();
        assertTrue(deferred.poll().isEmpty());
        assertTrue(deferred.complete(1));
        assertFalse(deferred.complete(2));
        assertFalse(deferred.fail(new IOException()));
        for (var i = 0; i < 10; i++) assertEquals(1 + i, handles.get(i).await(WAIT));
        assertEquals(1, deferred.await().await(WAIT));
        assertEquals(Exit.success(1), deferred.poll().orElseThrow());
        final var failed = new Deferred<Integer>();
        failed.fail(new IOException("no"));
        assertEquals("no", causeOf(failed.await().exit().await(WAIT)).error().getMessage());
    }

    @Test
    void cachedEffectsShareOneRun() {
        final var runs = new AtomicInteger();
        final var cached = Effect.async(() -> {
            sleep(30);
            return runs.incrementAndGet();
        }).cached();
        assertEquals(List.of(1, 1, 1), Effect.all(cached, cached, cached).await(WAIT));
        assertEquals(1, cached.await(WAIT));
    }

    @Test
    void cachedEffectsSurviveTheOneWhoStartedThem() throws InterruptedException {
        final var started = new CountDownLatch(1);
        final var cached = Effect.async(() -> {
            started.countDown();
            sleep(50);
            return 1;
        }).map(value -> value + 1).cached();
        final var first = cached.runAsync();
        started.await();
        final var second = cached.runAsync();
        first.cancel();
        assertEquals(2, second.await(WAIT));
    }

    @Test
    void cachedEffectsForgetFailuresAndOldValues() {
        final var runs = new AtomicInteger();
        final var failing = Effect.of(() -> {
            if (runs.incrementAndGet() == 1) throw new IOException();
            return runs.get();
        }).cached();
        assertFalse(failing.exit().await(WAIT).isSuccess());
        assertEquals(2, failing.await(WAIT));
        assertEquals(2, failing.await(WAIT));
        final var expiring = Effect.of(runs::incrementAndGet).cached(Duration.ofMillis(30));
        assertEquals(3, expiring.await(WAIT));
        sleep(50);
        assertEquals(4, expiring.await(WAIT));
    }
}
