package dev.nonswag.effect;

import org.jspecify.annotations.Nullable;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

/**
 * A thread blocked in an await. Continuations of the awaited fiber pass through it: when the waiting thread is in
 * the context a continuation needs, it runs the continuation itself instead of waiting for a context it blocks.
 * <p>
 * Must be created by the thread that waits.
 */
final class Awaiter implements Consumer<Exit<?>> {
    private final Thread thread = Thread.currentThread();
    private @Nullable Pending first;
    private @Nullable Pending last;
    private boolean open = true;
    /**
     * A context the waiting thread is known not to be in, so that its steps do not wake the thread in vain. A blocked
     * thread does not enter another context.
     */
    private volatile @Nullable Context elsewhere;
    private volatile boolean looking;
    private @Nullable Set<EffectRuntime> places;

    /**
     * Hands a continuation to the waiting thread.
     *
     * @param queued whether the context has the continuation already, so that nobody has to run it if the waiting
     *               thread does not
     * @return {@code false} if the thread stopped waiting or is not in the context, in which case the caller
     * dispatches it normally
     */
    boolean offer(final Context context, final Fiber.Suspension suspension, final boolean queued) {
        if (context == elsewhere) return false;
        if (Thread.currentThread() == thread && !isIn(context)) return false;
        final var pending = new Pending(context, suspension, queued);
        synchronized (this) {
            if (!open) return false;
            if (last == null) first = pending;
            else last.next = pending;
            last = pending;
        }
        wake();
        return true;
    }

    /**
     * Returns whether the waiting thread is in a context. Must be called by that thread.
     */
    boolean isIn(final Context context) {
        if (context == elsewhere) return false;
        if (context.isCurrent()) return true;
        elsewhere = context;
        return false;
    }

    /**
     * Makes the waiting thread look for steps that were queued for it before the effect it awaits needed them. It looks
     * once, however many effects start to wait meanwhile.
     */
    void lookIn(final EffectRuntime runtime) {
        synchronized (this) {
            if (!open) return;
            if (places == null) places = new HashSet<>(2);
            places.add(runtime);
            looking = true;
        }
        wake();
    }

    private void look() {
        final Set<EffectRuntime> now;
        synchronized (this) {
            looking = false;
            now = places != null ? places : Set.of();
            places = null;
        }
        for (final var runtime : now) runtime.forEachFiber(fiber -> fiber.offerAgain(this));
    }

    /**
     * Wakes the waiting thread because the fiber ended.
     */
    @Override
    public void accept(final Exit<?> outcome) {
        wake();
    }

    /**
     * Wakes the waiting thread.
     */
    private void wake() {
        if (Thread.currentThread() != thread) LockSupport.unpark(thread);
    }

    /**
     * Waits for a fiber, running the continuations it hands over, until it completes or the deadline passes.
     *
     * @return the outcome, or {@code null} if the deadline passed first
     * @throws InterruptedException if the waiting thread was interrupted
     */
    <T extends @Nullable Object> @Nullable Exit<T> await(final Fiber<T> fiber, final long deadline) throws InterruptedException {
        try {
            while (true) {
                final var exit = fiber.exitNow();
                if (exit != null) return exit;
                final var remaining = deadline - System.nanoTime();
                if (remaining <= 0) return null;
                if (Thread.interrupted()) throw new InterruptedException();
                if (looking) look();
                final var next = poll();
                if (next == null) LockSupport.parkNanos(this, remaining);
                else if (next.context.isCurrent()) next.suspension.run();
                else dispatch(next);
            }
        } finally {
            close();
        }
    }

    private void dispatch(final Pending pending) {
        elsewhere = pending.context;
        if (!pending.queued) pending.suspension.dispatch(pending.context);
    }

    private synchronized @Nullable Pending poll() {
        final var pending = first;
        if (pending == null) return null;
        first = pending.next;
        if (first == null) last = null;
        return pending;
    }

    /**
     * Hands what is left, and everything offered from now on, back to its context.
     */
    void close() {
        synchronized (this) {
            open = false;
        }
        Pending next;
        while ((next = poll()) != null) {
            if (!next.queued) next.suspension.dispatch(next.context);
        }
    }

    private static final class Pending {
        private final Context context;
        private final Fiber.Suspension suspension;
        private final boolean queued;
        private @Nullable Pending next;

        private Pending(final Context context, final Fiber.Suspension suspension, final boolean queued) {
            this.context = context;
            this.suspension = suspension;
            this.queued = queued;
        }
    }
}
