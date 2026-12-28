package dev.nonswag.effect;

import org.jetbrains.annotations.Contract;

import java.time.Duration;

/**
 * Measures time and wakes effects that sleep, retry or have a limit. A runtime uses the {@link #system() clock of the
 * system} unless it is built with another one, such as a clock that tests move ahead.
 */
public interface Clock {
    /**
     * Returns the current time, which is only meaningful compared to other times of the same clock.
     *
     * @return the time in nanoseconds
     * @see System#nanoTime()
     */
    long nanoTime();

    /**
     * Runs a task once after a delay.
     *
     * @param delay how long to wait; the task is due right away if it is zero or negative
     * @param task  the task, which returns quickly and does not throw
     * @return cancels the task if it has not run yet
     */
    Runnable schedule(Duration delay, Runnable task);

    /**
     * Returns the clock of the system.
     *
     * @return the default clock
     */
    @Contract(pure = true)
    static Clock system() {
        return Timer.INSTANCE;
    }
}
