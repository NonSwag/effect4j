package dev.nonswag.effect.stress;

import dev.nonswag.effect.Context;
import dev.nonswag.effect.Effect;
import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Expect;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.II_Result;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * A context runs a step while the effect is still switching to it: the step runs once, on the thread of the context.
 */
@JCStressTest
@Outcome(id = "1, 1", expect = Expect.ACCEPTABLE, desc = "Ran once in the context")
@Outcome(expect = Expect.FORBIDDEN, desc = "Ran elsewhere, twice or not at all")
@State
public class ArriveWhileRegistering implements Context {
    private final AtomicReference<Runnable> dispatched = new AtomicReference<>();
    private volatile Thread owner;
    private int runs;
    private boolean inContext;

    @Override
    public String name() {
        return "other";
    }

    @Override
    public boolean isCurrent() {
        return Thread.currentThread() == owner;
    }

    @Override
    public void dispatch(final Runnable task, final Consumer<? super Throwable> rejected) {
        dispatched.set(task);
    }

    @Actor
    public void run() {
        Effect.on(this, () -> {
            runs++;
            inContext = isCurrent();
        }).fork();
    }

    @Actor
    public void context(final II_Result result) {
        owner = Thread.currentThread();
        Runnable task;
        while ((task = dispatched.get()) == null) Thread.onSpinWait();
        task.run();
        result.r1 = runs;
        result.r2 = inContext ? 1 : 0;
    }
}
