package dev.nonswag.effect.stress;

import dev.nonswag.effect.Deferred;
import dev.nonswag.effect.Effect;
import dev.nonswag.effect.Handle;
import dev.nonswag.effect.Semaphore;
import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.Expect;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.I_Result;

import java.time.Duration;

/**
 * A waiting effect gets its permit while it is cancelled: the permit comes back either way.
 */
@JCStressTest
@Outcome(id = "1", expect = Expect.ACCEPTABLE, desc = "The permit is free again")
@Outcome(expect = Expect.FORBIDDEN, desc = "The permit is lost or was given out twice")
@State
public class PermitAgainstCancel {
    private final Semaphore semaphore = new Semaphore(1);
    private final Deferred<Integer> release = new Deferred<>();
    private final Handle<Integer> holder = semaphore.run(release.await()).runAsync();
    private final Handle<Integer> waiting = semaphore.run(Effect.succeed(2)).runAsync();

    @Actor
    public void release() {
        release.complete(1);
    }

    @Actor
    public void cancel() {
        waiting.cancel();
    }

    @Arbiter
    public void result(final I_Result result) {
        holder.exit().await(Duration.ofSeconds(10));
        waiting.exit().await(Duration.ofSeconds(10));
        result.r1 = semaphore.available();
    }
}
