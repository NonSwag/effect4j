package dev.nonswag.effect;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ResourceTest extends EffectTestBase {
    private final AtomicInteger open = new AtomicInteger();
    private final AtomicInteger used = new AtomicInteger();
    private final CountDownLatch opening = new CountDownLatch(1);

    private Effect<Integer> slowlyOpened() {
        return Effect.acquireUseRelease(Effect.async(() -> {
            opening.countDown();
            sleep(100);
            return open.incrementAndGet();
        }), resource -> Effect.async(used::incrementAndGet), resource -> Effect.run(() -> open.decrementAndGet()));
    }

    @Test
    void releasesWhatWasAcquiredDuringAnInterruption() throws InterruptedException {
        final var handle = slowlyOpened().runAsync();
        opening.await();
        handle.cancel();
        assertEquals(Cause.Kind.INTERRUPTION, causeOf(awaitExit(handle)).kind());
        assertEquals(0, open.get());
        assertEquals(0, used.get());
    }

    @Test
    void releasesWhatWasAcquiredAfterATimeout() {
        assertEquals(-1, slowlyOpened().timeout(Duration.ofMillis(20)).recover(error -> -1).await(WAIT));
        sleep(200);
        assertEquals(0, open.get());
        assertEquals(0, used.get());
        assertEquals(List.of(), reports);
    }

    @Test
    void usingCanBeInterrupted() throws InterruptedException {
        final var using = new CountDownLatch(1);
        final var handle = Effect.acquireUseRelease(Effect.async(open::incrementAndGet), resource -> Effect.run(using::countDown)
                .andThen(Effect.sleep(Duration.ofHours(1))), resource -> Effect.run(() -> open.decrementAndGet())).runAsync();
        using.await();
        handle.cancel();
        assertEquals(Cause.Kind.INTERRUPTION, causeOf(awaitExit(handle)).kind());
        assertEquals(0, open.get());
    }

    @Test
    void usingStaysProtectedInsideOfAnUninterruptibleEffect() throws InterruptedException {
        final var using = new CountDownLatch(1);
        final var handle = Effect.acquireUseRelease(Effect.succeed(1), resource -> Effect.run(using::countDown)
                        .andThen(Effect.sleep(Duration.ofMillis(100))).andThen(Effect.run(used::incrementAndGet)), resource -> Effect.succeed(null))
                .uninterruptible().runAsync();
        using.await();
        handle.cancel();
        awaitExit(handle);
        assertEquals(1, used.get());
    }

    @Test
    void releasesWhenUsingFailsOrCannotBeBuilt() {
        final Effect<Integer> failing = Effect.acquireUseRelease(Effect.of(open::incrementAndGet), resource -> {
            throw new IllegalStateException("use");
        }, resource -> Effect.run(() -> open.decrementAndGet()));
        assertEquals("use", causeOf(awaitExit(failing.runAsync())).error().getMessage());
        assertEquals(0, open.get());
    }

    @Test
    void closesWithUsing() {
        final AutoCloseable resource = open::decrementAndGet;
        assertEquals("used 1", Effect.using(Effect.async(() -> {
            open.incrementAndGet();
            return resource;
        }), ignored -> Effect.sync(() -> "used " + open.get())).await(WAIT));
        assertEquals(0, open.get());
    }

    @Test
    void scopesReleaseInReverseOrderAndKeepEveryProblem() {
        final var order = Collections.synchronizedList(new ArrayList<String>());
        final var exit = Effect.<String>scoped(scope -> scope.acquire(Effect.succeed("a"), name -> Effect.async(() -> {
            order.add(name);
            throw new IllegalStateException(name);
        })).andThen(scope.acquire(Effect.succeed("b"), name -> Effect.sync(() -> {
            order.add(name);
            throw new IllegalStateException(name);
        }))).andThen(scope.acquire(Effect.succeed("c"), name -> Effect.run(() -> order.add(name)))))
                .exit().await(WAIT);
        assertEquals(List.of("c", "b", "a"), order);
        final var error = causeOf(exit).error();
        assertEquals("b", error.getMessage());
        assertEquals("a", error.getSuppressed()[0].getMessage());
    }

    @Test
    void closedScopesAcquireNothing() {
        final var scope = new Scope();
        scope.acquire(Effect.succeed(1), resource -> Effect.run(open::incrementAndGet)).await(WAIT);
        scope.close().await(WAIT);
        scope.close().await(WAIT);
        assertEquals(1, open.get());
        final var exit = scope.acquire(Effect.of(used::incrementAndGet), resource -> Effect.succeed(null)).exit().await(WAIT);
        assertInstanceOf(IllegalStateException.class, causeOf(exit).error());
        assertEquals(0, used.get());
    }

    @Test
    void aScopeThatClosesWhileAcquiringReleasesRightAway() {
        final var scope = new Scope();
        final var exit = scope.acquire(Effect.of(open::incrementAndGet).tap(ignored -> scope.close().await(WAIT)),
                resource -> Effect.run(() -> open.decrementAndGet())).exit().await(WAIT);
        assertFalse(exit.isSuccess());
        assertEquals(0, open.get());
    }

    @Test
    void onInterruptOnlyRunsForInterruptions() throws InterruptedException {
        final var started = new CountDownLatch(1);
        assertTrue(Effect.succeed(1).onInterrupt(used::incrementAndGet).exit().await(WAIT).isSuccess());
        assertFalse(Effect.fail(new Exception()).onInterrupt(used::incrementAndGet).exit().await(WAIT).isSuccess());
        assertEquals(0, used.get());
        final var handle = Effect.run(started::countDown).andThen(Effect.sleep(Duration.ofHours(1))).onInterrupt(used::incrementAndGet).runAsync();
        started.await();
        handle.cancel();
        awaitExit(handle);
        assertEquals(1, used.get());
    }
}
