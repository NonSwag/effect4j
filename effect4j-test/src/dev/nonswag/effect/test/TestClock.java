package dev.nonswag.effect.test;

import dev.nonswag.effect.Clock;

import java.time.Duration;
import java.util.Comparator;
import java.util.PriorityQueue;

/**
 * A clock that only moves when a test calls {@link #advance(Duration)}, so that effects that sleep for hours are tested
 * in no time.
 */
public final class TestClock implements Clock {
    private final PriorityQueue<Task> tasks = new PriorityQueue<>(Comparator.comparingLong(Task::due).thenComparingLong(Task::number));
    private long now;
    private long scheduled;

    /**
     * Creates a clock on which nothing is scheduled.
     */
    public TestClock() {
    }

    @Override
    public synchronized long nanoTime() {
        return now;
    }

    @Override
    public synchronized Runnable schedule(final Duration delay, final Runnable task) {
        final var added = new Task(due(delay), scheduled++, task);
        tasks.add(added);
        notifyAll();
        return () -> {
            synchronized (this) {
                tasks.remove(added);
            }
        };
    }

    private long due(final Duration delay) {
        if (delay.isNegative()) return now;
        try {
            return Math.addExact(now, delay.toNanos());
        } catch (final ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * Moves the time ahead and wakes everything that is due by then, in order, on the calling thread. What wakes and
     * waits again right away is only woken again if it did so before this method got there; effects that continue on
     * another thread usually do not. Use {@link #awaitScheduled(int, Duration)} between two calls for those.
     *
     * @param duration how far to move
     */
    public void advance(final Duration duration) {
        final long target;
        synchronized (this) {
            target = due(duration);
        }
        while (true) {
            final Task next;
            synchronized (this) {
                next = tasks.peek();
                if (next == null || next.due > target) {
                    now = Math.max(now, target);
                    return;
                }
                tasks.remove();
                now = Math.max(now, next.due);
            }
            next.action.run();
        }
    }

    /**
     * Returns how many delays and limits wait for the time to move.
     *
     * @return the number of scheduled tasks
     */
    public synchronized int scheduled() {
        return tasks.size();
    }

    /**
     * Blocks until enough effects wait for the time to move, because they get there on their own threads.
     *
     * @param count how many delays and limits to wait for
     * @param limit how long to wait at most, in real time
     * @throws AssertionError       if there are too few within the limit
     * @throws InterruptedException if the calling thread is interrupted
     */
    public synchronized void awaitScheduled(final int count, final Duration limit) throws InterruptedException {
        final var deadline = System.nanoTime() + limit.toNanos();
        while (tasks.size() < count) {
            final var remaining = (deadline - System.nanoTime()) / 1_000_000;
            if (remaining <= 0)
                throw new AssertionError("Expected " + count + " scheduled tasks but there are " + tasks.size());
            wait(remaining);
        }
    }

    private record Task(long due, long number, Runnable action) {
    }
}
