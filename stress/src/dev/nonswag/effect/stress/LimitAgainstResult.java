package dev.nonswag.effect.stress;

import dev.nonswag.effect.Cause;
import dev.nonswag.effect.Clock;
import dev.nonswag.effect.Effect;
import dev.nonswag.effect.EffectRuntime;
import dev.nonswag.effect.Exit;
import dev.nonswag.effect.Handle;
import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.Expect;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.II_Result;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * An effect fails just as its time is over: the failure is either the result, or reported, or cut off by the
 * interruption, but never both the result and reported.
 */
@JCStressTest
@Outcome(id = "1, 0", expect = Expect.ACCEPTABLE, desc = "Failed in time")
@Outcome(id = "2, 0", expect = Expect.ACCEPTABLE, desc = "Timed out and interrupted")
@Outcome(id = "2, 1", expect = Expect.ACCEPTABLE, desc = "Timed out, late failure reported")
@Outcome(expect = Expect.FORBIDDEN, desc = "Lost or duplicated")
@State
public class LimitAgainstResult implements Clock {
    private final AtomicInteger reports = new AtomicInteger();
    private final EffectRuntime runtime = EffectRuntime.builder().clock(this).reporter(cause -> reports.incrementAndGet()).build();
    private Consumer<Exit<Integer>> resume;
    private Runnable expire;
    private final Handle<Integer> handle = Effect.<Integer>callback(callback -> {
        resume = callback;
        return null;
    }).timeout(Duration.ofSeconds(1)).runAsync(runtime);

    @Override
    public long nanoTime() {
        return 0;
    }

    @Override
    public Runnable schedule(final Duration delay, final Runnable task) {
        expire = task;
        return () -> {
        };
    }

    @Actor
    public void fail() {
        resume.accept(Exit.failure(Cause.failure(new IOException())));
    }

    @Actor
    public void expire() {
        expire.run();
    }

    @Arbiter
    public void result(final II_Result result) {
        final var exit = handle.exit().await(Duration.ofSeconds(10));
        while (runtime.running() > 0) Thread.onSpinWait();
        result.r1 = exit instanceof Exit.Failure<Integer>(
                final var cause
        ) ? cause.kind() == Cause.Kind.TIMEOUT ? 2 : 1 : 0;
        result.r2 = reports.get();
    }
}
