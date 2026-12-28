package dev.nonswag.effect;

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;

/**
 * Shared implementations of waiting for and converting fibers.
 */
final class Effects {
    private Effects() {
    }

    /**
     * Blocks until a fiber ends, at most for the timeout.
     *
     * @param awaiter  the awaiter the fiber hands its continuations to, if the caller started it with one
     * @param deadline the {@link System#nanoTime()} to give up at
     * @param owned    whether the caller owns the fiber, in which case a timeout or interruption cancels it
     */
    static <T extends @Nullable Object> T await(final Fiber<T> fiber, final Awaiter awaiter, final long deadline, final Duration timeout, final boolean owned) {
        fiber.observe(awaiter);
        if (!owned) fiber.offerQueued(fiber.runtime);
        final Exit<T> exit;
        try {
            exit = awaiter.await(fiber, deadline);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            stop(fiber, awaiter, owned);
            if (owned) fiber.interrupt("The awaiting thread was interrupted");
            throw new EffectException(Cause.interruption("The awaiting thread was interrupted"));
        }
        if (exit == null) {
            stop(fiber, awaiter, owned);
            if (owned) fiber.interrupt("Timed out after " + timeout);
            throw new EffectException(Cause.timeout(timeout));
        }
        return exit.getOrThrow();
    }

    private static void stop(final Fiber<?> fiber, final Awaiter awaiter, final boolean owned) {
        if (owned) fiber.detach();
        fiber.forget(awaiter);
    }


    /**
     * Awaits an effect that is only one step. The step runs on the calling thread and nothing can interrupt or time out
     * a step, so there is nothing to wait for.
     */
    static <T extends @Nullable Object> T call(final Op.Call<T> call) {
        try {
            return call.callable.call();
        } catch (final Throwable t) {
            Origin.attach(t, call.origin());
            throw new EffectException(Cause.of(t));
        }
    }

    /**
     * Returns a future completed with a fiber's outcome; cancelling it cancels the fiber.
     */
    static <T extends @Nullable Object> CompletableFuture<T> toFuture(final Fiber<T> fiber) {
        final var future = new CompletableFuture<T>();
        fiber.observe(exit -> {
            if (exit instanceof Exit.Success<T>(final var value)) future.complete(value);
            else if (exit instanceof Exit.Failure<T>(final var cause)) future.completeExceptionally(cause.error());
        });
        future.whenComplete((value, error) -> {
            if (error instanceof CancellationException && fiber.exitNow() == null)
                fiber.interrupt("The future was cancelled");
        });
        return future;
    }

    /**
     * Returns an effect that waits for a fiber and ends like it.
     */
    static <T extends @Nullable Object> Effect<T> join(final Fiber<T> fiber) {
        return new Op.Async<>("another effect", (parent, resume) -> {
            fiber.observe(resume);
            fiber.offerQueued(fiber.runtime);
            return null;
        });
    }

    /**
     * Returns an effect that waits for a fiber and has its outcome as the value.
     */
    static <T extends @Nullable Object> Effect<Exit<T>> exit(final Fiber<T> fiber) {
        return new Op.Async<>("another effect", (parent, resume) -> {
            fiber.observe(new Fiber.ExitFollower((Fiber.Suspension) resume));
            fiber.offerQueued(fiber.runtime);
            return null;
        });
    }
}
