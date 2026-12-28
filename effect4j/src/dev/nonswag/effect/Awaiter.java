package dev.nonswag.effect;

import org.jspecify.annotations.Nullable;

import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

/**
 * A thread blocked in an await. Continuations of the awaited fiber pass through it: when the waiting thread is in
 * the context a continuation needs, it runs the continuation itself instead of waiting for a context it blocks.
 * <p>
 * Must be created by the thread that waits.
 */
final class Awaiter {
    private final Thread thread = Thread.currentThread();
    private @Nullable Pending first;
    private @Nullable Pending last;
    private boolean open = true;
    /**
     * A context the waiting thread is known not to be in, so that its steps do not wake the thread in vain. A blocked
     * thread does not enter another context.
     */
    private volatile @Nullable Context elsewhere;

    /**
     * Hands a continuation to the waiting thread.
     *
     * @return {@code false} if the thread stopped waiting or is not in the context, in which case the caller dispatches it normally
     */
    boolean offer(final Context context, final Runnable task, final Consumer<Throwable> rejected) {
        if (context == elsewhere) return false;
        if (Thread.currentThread() == thread && !context.isCurrent()) {
            elsewhere = context;
            return false;
        }
        final var pending = new Pending(context, task, rejected);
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
     * Wakes the waiting thread, for example because the fiber completed.
     */
    void wake() {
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
                final var next = poll();
                if (next == null) LockSupport.parkNanos(this, remaining);
                else if (next.context.isCurrent()) next.task.run();
                else dispatch(next);
            }
        } finally {
            close();
        }
    }

    private void dispatch(final Pending pending) {
        elsewhere = pending.context;
        pending.context.dispatch(pending.task, pending.rejected);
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
        while ((next = poll()) != null) next.context.dispatch(next.task, next.rejected);
    }

    private static final class Pending {
        private final Context context;
        private final Runnable task;
        private final Consumer<Throwable> rejected;
        private @Nullable Pending next;

        private Pending(final Context context, final Runnable task, final Consumer<Throwable> rejected) {
            this.context = context;
            this.task = task;
            this.rejected = rejected;
        }
    }
}
