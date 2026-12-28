package dev.nonswag.effect.stress;

import dev.nonswag.effect.Cause;
import dev.nonswag.effect.Effect;
import dev.nonswag.effect.Exit;
import dev.nonswag.effect.Handle;
import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.Expect;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.III_Result;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * A callback delivers its outcome while the effect is cancelled: one of them wins, and finalizers run once.
 */
@JCStressTest
@Outcome(id = "1, 1, 0", expect = Expect.ACCEPTABLE, desc = "The outcome won")
@Outcome(id = "2, 1, 1", expect = Expect.ACCEPTABLE, desc = "The interruption won")
@Outcome(id = "2, 1, 0", expect = Expect.ACCEPTABLE, desc = "Resumed, then interrupted before the next step")
@Outcome(expect = Expect.FORBIDDEN, desc = "Lost or duplicated")
@State
public class ResumeAgainstCancel {
    private final AtomicInteger finalizers = new AtomicInteger();
    private final AtomicInteger cancels = new AtomicInteger();
    private Consumer<Exit<Integer>> resume;
    private final Handle<Integer> handle = Effect.<Integer>callback(callback -> {
        resume = callback;
        return cancels::incrementAndGet;
    }).map(value -> value).ensuring(finalizers::incrementAndGet).runAsync();

    @Actor
    public void resume() {
        resume.accept(Exit.success(1));
    }

    @Actor
    public void cancel() {
        handle.cancel();
    }

    @Arbiter
    public void result(final III_Result result) {
        final var exit = handle.exit().await(Duration.ofSeconds(10));
        result.r1 = exit instanceof Exit.Failure<Integer>(
                final var cause
        ) ? cause.kind() == Cause.Kind.INTERRUPTION ? 2 : 3 : exit.getOrThrow();
        result.r2 = finalizers.get();
        result.r3 = cancels.get();
    }
}
