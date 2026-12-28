package dev.nonswag.effect;

import java.time.Duration;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * The clock of the system. Its thread is shared by all effects and must never run code of the user, so what it wakes
 * continues on another thread, see {@link #leave(Runnable)}.
 */
final class Timer implements Clock {
    static final Timer INSTANCE = new Timer();

    private final ScheduledThreadPoolExecutor executor;

    private Timer() {
        executor = new ScheduledThreadPoolExecutor(1, TimerThread::new);
        executor.setRemoveOnCancelPolicy(true);
    }

    @Override
    public long nanoTime() {
        return System.nanoTime();
    }

    @Override
    public Runnable schedule(final Duration delay, final Runnable task) {
        final var future = executor.schedule(task, saturatedNanos(delay), TimeUnit.NANOSECONDS);
        return () -> future.cancel(false);
    }

    /**
     * Runs a task that may contain code of the user: on a virtual thread if this is the timer's thread, or else right
     * here.
     */
    static void leave(final Runnable task) {
        if (isCurrent()) Thread.startVirtualThread(task);
        else task.run();
    }

    static boolean isCurrent() {
        return Thread.currentThread() instanceof TimerThread;
    }

    /**
     * Converts a duration to nanoseconds, saturating instead of overflowing.
     *
     * @param duration the duration
     * @return the nanoseconds, at least zero
     */
    static long saturatedNanos(final Duration duration) {
        if (duration.isNegative()) return 0;
        try {
            return duration.toNanos();
        } catch (final ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }

    private static final class TimerThread extends Thread {
        private TimerThread(final Runnable task) {
            super(task, "effect-timer");
            setDaemon(true);
        }
    }
}
