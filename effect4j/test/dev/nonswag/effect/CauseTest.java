package dev.nonswag.effect;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CauseTest extends EffectTestBase {
    @Test
    void exceptionsKeepTheirReasonWhenSerialized() throws Exception {
        final var bytes = new ByteArrayOutputStream();
        new ObjectOutputStream(bytes).writeObject(new EffectException(Cause.failure(new IOException("disk"))));
        final var copy = (EffectException) new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray())).readObject();
        assertEquals(Cause.Kind.FAILURE, copy.reason().kind());
        assertEquals("disk", copy.reason().error().getMessage());
    }

    @Test
    void recoveryLeavesFatalErrorsAlone() {
        final var runs = new AtomicInteger();
        final Effect<Integer> fatal = Effect.of(() -> {
            runs.incrementAndGet();
            throw new StackOverflowError();
        });
        assertInstanceOf(StackOverflowError.class, causeOf(fatal.retry(3).recover(error -> 1).orElse(Effect.succeed(2)).exit().await(WAIT)).error());
        assertEquals(1, runs.get());
        assertEquals(3, fatal.catchCause(cause -> Effect.succeed(cause.isFatal() ? 3 : 4)).await(WAIT));
    }

    @Test
    void recoveryHandlesOtherDefects() {
        assertEquals(1, Effect.<Integer>of(() -> {
            throw new NoClassDefFoundError();
        }).recover(error -> 1).await(WAIT));
    }

    @Test
    void causesAndExitsBecomeEffects() {
        final var cause = Cause.defect(new IllegalStateException());
        assertSame(cause, causeOf(Effect.failCause(cause).exit().await(WAIT)));
        assertSame(cause, causeOf(Effect.fromExit(Exit.failure(cause)).exit().await(WAIT)));
        assertEquals(1, Effect.fromExit(Exit.success(1)).await(WAIT));
        final var seen = new AtomicInteger();
        assertThrows(EffectException.class, () -> Effect.failCause(cause).tapCause(it -> seen.incrementAndGet()).await(WAIT));
        assertEquals(1, seen.get());
    }

    @Test
    void exitsCanBeTransformed() {
        final Exit<Integer> failure = Exit.failure(Cause.failure(new IOException("no")));
        assertEquals(Exit.success(2), Exit.success(1).map(value -> value + 1));
        assertEquals(failure, failure.map(value -> value + 1));
        assertEquals("no", failure.fold(cause -> cause.error().getMessage(), String::valueOf));
        assertEquals(Optional.of(1), Exit.success(1).toOptional());
        assertEquals(Optional.empty(), failure.toOptional());
        assertEquals(Optional.empty(), Exit.success(null).toOptional());
    }

    @Test
    void valuesCanBeFiltered() {
        assertEquals(1, Effect.succeed(1).filterOrFail(value -> value > 0, value -> new IOException()).await(WAIT));
        assertEquals("0", causeOf(Effect.succeed(0).filterOrFail(value -> value > 0, value -> new IOException("" + value)).exit().await(WAIT))
                .error().getMessage());
    }

    @Test
    void stepsShowWhereTheyWereBuilt() throws Exception {
        final var process = new ProcessBuilder(ProcessHandle.current().info().command().orElseThrow(), "-Deffect4j.trace=true",
                "-cp", System.getProperty("java.class.path"), Traced.class.getName()).redirectErrorStream(true).start();
        final var output = new String(process.getInputStream().readAllBytes());
        assertEquals("async true call true map true", output.strip());
    }

    static final class Traced {
        public static void main(final String[] args) {
            System.out.println("async " + isTraced(buildAsync()) + " call " + isTraced(buildCall()) + " map " + isTraced(buildMap()));
        }

        private static Effect<Integer> buildAsync() {
            return Effect.async(Traced::boom);
        }

        private static Effect<Integer> buildCall() {
            return Effect.of(Traced::boom);
        }

        private static Effect<Integer> buildMap() {
            return Effect.succeed(1).thenAsync(ignored -> boom());
        }

        private static int boom() {
            throw new IllegalStateException();
        }

        private static boolean isTraced(final Effect<Integer> effect) {
            try {
                effect.await(WAIT);
                return false;
            } catch (final EffectException e) {
                final var suppressed = e.getCause().getSuppressed();
                return suppressed.length == 1 && suppressed[0].getStackTrace()[0].getMethodName().startsWith("build");
            }
        }
    }
}
