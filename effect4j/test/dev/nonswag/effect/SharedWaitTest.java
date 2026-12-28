package dev.nonswag.effect;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A blocked sync thread has to run the steps it is needed for, however it waits for them. In the {@code queued} cases
 * the step is in the queue of the sync thread before that thread starts to wait.
 */
class SharedWaitTest extends EffectTestBase {
    private final AtomicInteger steps = new AtomicInteger();

    private Effect<String> work(final boolean queued) {
        return Effect.async(() -> {
            if (!queued) Thread.sleep(50);
            return 1;
        }).thenSync(ignored -> {
            steps.incrementAndGet();
            return thread();
        });
    }

    private <T> T onSync(final boolean queued, final Callable<T> start, final Waiting<T> waiting) throws Exception {
        final var result = syncExecutor.submit(() -> {
            final var started = start.call();
            if (queued) Thread.sleep(50);
            return waiting.await(started);
        }).get(10, TimeUnit.SECONDS);
        syncExecutor.submit(() -> {
        }).get(5, TimeUnit.SECONDS);
        return result;
    }

    private interface Waiting<T> {
        T await(T started);
    }

    private void assertRunsOnSync(final boolean queued, final Callable<Effect<String>> start) throws Exception {
        final var result = new String[1];
        onSync(queued, start, effect -> {
            result[0] = effect.await(WAIT);
            return effect;
        });
        assertEquals("fake-sync", result[0]);
        assertEquals(1, steps.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cachedRunStartedByAnotherEffect(final boolean queued) throws Exception {
        assertRunsOnSync(queued, () -> {
            final var cached = work(queued).cached();
            cached.runAsync();
            return cached;
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void joinedHandle(final boolean queued) throws Exception {
        assertRunsOnSync(queued, () -> work(queued).runAsync().join().map(value -> value));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void exitOfHandle(final boolean queued) throws Exception {
        assertRunsOnSync(queued, () -> work(queued).runAsync().exit().map(Exit::getOrThrow));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void chainOfHandles(final boolean queued) throws Exception {
        assertRunsOnSync(queued, () -> work(queued).runAsync().join().runAsync().join().runAsync().join());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void childrenOfAnAwaitedHandle(final boolean queued) throws Exception {
        final var threads = syncExecutor.submit(() -> {
            final var handle = Effect.all(work(queued), work(queued)).runAsync();
            if (queued) Thread.sleep(50);
            return handle.await(WAIT);
        }).get(10, TimeUnit.SECONDS);
        assertEquals(List.of("fake-sync", "fake-sync"), threads);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void handleThatAnotherThreadAwaitsToo(final boolean queued) throws Exception {
        final var other = new CountDownLatch(1);
        final var name = syncExecutor.submit(() -> {
            final var handle = work(queued).runAsync();
            Thread.ofVirtual().start(() -> {
                handle.await(WAIT);
                other.countDown();
            });
            Thread.sleep(20);
            return handle.await(WAIT);
        }).get(10, TimeUnit.SECONDS);
        assertEquals("fake-sync", name);
        assertTrue(other.await(5, TimeUnit.SECONDS));
    }

    private void assertServesHolder(final boolean queued, final UnaryOperator<Effect<String>> locked) throws Exception {
        final var held = new CountDownLatch(1);
        final var threads = new CopyOnWriteArrayList<String>();
        final var value = onSync(queued, () -> {
            locked.apply(Effect.run(held::countDown).andThen(work(queued)).tap(threads::add)).fork();
            assertTrue(held.await(5, TimeUnit.SECONDS));
            return "mine";
        }, mine -> locked.apply(Effect.succeed(mine)).await(WAIT));
        assertEquals("mine", value);
        assertEquals(List.of("fake-sync"), threads);
        assertEquals(1, steps.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void holderOfAKey(final boolean queued) throws Exception {
        final var locks = new KeyedLock<String>();
        assertServesHolder(queued, effect -> locks.run("key", effect));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void holderOfAKeyTakenWithoutWaiting(final boolean queued) throws Exception {
        final var locks = new KeyedLock<String>();
        assertServesHolder(queued, effect -> effect instanceof Op.Succeed<String> ? locks.run("key", effect)
                : locks.runOrElse("key", effect, Effect.fail(new IllegalStateException())));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void holderOfAPermit(final boolean queued) throws Exception {
        final var semaphore = new Semaphore(1);
        assertServesHolder(queued, semaphore::run);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void everyoneInFrontInTheLine(final boolean queued) throws Exception {
        final var locks = new KeyedLock<String>();
        final var value = onSync(queued, () -> {
            for (int i = 0; i < 5; i++) locks.run("key", work(queued)).fork();
            return "last";
        }, last -> locks.run("key", Effect.succeed(last)).await(WAIT));
        assertEquals("last", value);
        assertEquals(5, steps.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void holderThatWaitsForAnotherHolder(final boolean queued) throws Exception {
        final var locks = new KeyedLock<String>();
        final var semaphore = new Semaphore(1);
        final var value = onSync(queued, () -> {
            semaphore.run(work(queued)).fork();
            Thread.sleep(10);
            locks.run("key", semaphore.run(work(queued))).fork();
            Thread.sleep(10);
            return "last";
        }, last -> locks.run("key", Effect.succeed(last)).runAsync().join().await(WAIT));
        assertEquals("last", value);
        assertEquals(2, steps.get());
    }

    @Test
    void waitingInACircleOnlyTimesOut() {
        final var first = new Deferred<Handle<String>>();
        final var a = first.await().flatMap(Handle::join).runAsync();
        final var b = a.join().thenSync(value -> value).runAsync();
        first.complete(b);
        assertThrows(EffectException.class, () -> a.await(Duration.ofMillis(100)));
        assertThrows(EffectException.class, () -> work(true).runAsync().join().zip(b.join(), (x, y) -> x).await(Duration.ofMillis(100)));
        a.cancel();
        b.cancel();
    }

    @Test
    void aThreadThatStoppedWaitingGetsNoSteps() throws Exception {
        final var release = new CountDownLatch(1);
        final var handle = Effect.async(() -> release.await(5, TimeUnit.SECONDS)).thenSync(ignored -> thread()).runAsync();
        final var gaveUp = syncExecutor.submit(() -> {
            assertThrows(EffectException.class, () -> handle.join().await(Duration.ofMillis(20)));
            assertThrows(EffectException.class, () -> handle.await(Duration.ofMillis(20)));
            return !handle.isDone();
        }).get(5, TimeUnit.SECONDS);
        assertTrue(gaveUp);
        release.countDown();
        assertEquals("fake-sync", handle.await(WAIT));
        assertFalse(runtime.isClosed());
    }
}
