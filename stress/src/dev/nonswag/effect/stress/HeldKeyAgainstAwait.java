package dev.nonswag.effect.stress;

import dev.nonswag.effect.Context;
import dev.nonswag.effect.Effect;
import dev.nonswag.effect.KeyedLock;
import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.Expect;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.II_Result;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * A context runs the queued step of an effect that holds a key while a thread of the same context starts to await
 * another effect with that key, and takes the step too: it runs once, and both effects end.
 */
@JCStressTest
@Outcome(id = "1, 1", expect = Expect.ACCEPTABLE, desc = "Ran once and was awaited")
@Outcome(expect = Expect.FORBIDDEN, desc = "Ran twice, not at all or was not noticed")
@State
public class HeldKeyAgainstAwait implements Context {
    private final AtomicReference<Runnable> dispatched = new AtomicReference<>();
    private final AtomicInteger runs = new AtomicInteger();
    private final KeyedLock<String> locks = new KeyedLock<>();
    private volatile boolean started;

    public HeldKeyAgainstAwait() {
        locks.run("key", Effect.on(this, () -> {
            runs.incrementAndGet();
            return 1;
        })).fork();
        started = true;
    }

    @Override
    public String name() {
        return "queue";
    }

    @Override
    public boolean isCurrent() {
        return started;
    }

    @Override
    public void dispatch(final Runnable task, final Consumer<? super Throwable> rejected) {
        dispatched.set(task);
    }

    @Actor
    public void context() {
        dispatched.get().run();
    }

    @Actor
    public void await(final II_Result result) {
        result.r2 = locks.run("key", Effect.succeed(1)).await(Duration.ofSeconds(5));
    }

    @Arbiter
    public void arbiter(final II_Result result) {
        result.r1 = runs.get();
    }
}
