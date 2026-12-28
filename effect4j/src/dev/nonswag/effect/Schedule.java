package dev.nonswag.effect;

import org.jetbrains.annotations.CheckReturnValue;
import org.jetbrains.annotations.Contract;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * When to run an effect again, for {@link Effect#retry(Schedule)} and {@link Effect#repeat(Schedule)}. Schedules are
 * immutable and can be shared:
 * <pre>{@code
 * private static final Schedule BACKOFF = Schedule.exponential(Duration.ofMillis(100))
 *         .maxDelay(Duration.ofSeconds(10))
 *         .jittered()
 *         .times(8);
 * }</pre>
 * Without {@link #times(int)} or {@link #within(Duration)} a schedule never ends.
 */
public final class Schedule {
    private static final long STOP = -1;
    private static final int UNLIMITED = -1;

    private final long delay;
    private final boolean exponential;
    private final boolean jittered;
    private final long maxDelay;
    private final int times;
    private final @Nullable Duration within;

    private Schedule(final long delay, final boolean exponential, final boolean jittered, final long maxDelay, final int times, @Nullable final Duration within) {
        this.delay = delay;
        this.exponential = exponential;
        this.jittered = jittered;
        this.maxDelay = maxDelay;
        this.times = times;
        this.within = within;
    }

    /**
     * Creates a schedule that always waits the same time.
     *
     * @param delay how long to wait before each further run
     * @return a new schedule
     */
    @Contract(value = "_ -> new", pure = true)
    public static Schedule spaced(final Duration delay) {
        return new Schedule(Timer.saturatedNanos(delay), false, false, Long.MAX_VALUE, UNLIMITED, null);
    }

    /**
     * Creates a schedule that waits twice as long each time.
     *
     * @param first how long to wait before the second run
     * @return a new schedule
     */
    @Contract(value = "_ -> new", pure = true)
    public static Schedule exponential(final Duration first) {
        return new Schedule(Timer.saturatedNanos(first), true, false, Long.MAX_VALUE, UNLIMITED, null);
    }

    /**
     * Limits how often the effect runs again.
     *
     * @param times how many further runs there are at most
     * @return a new schedule
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public Schedule times(final int times) {
        if (times < 0) throw new IllegalArgumentException("times must not be negative: " + times);
        return new Schedule(delay, exponential, jittered, maxDelay, times, within);
    }

    /**
     * Limits the time in which further runs start, counted from the start of the first run. A run that would start
     * later does not happen. It does not interrupt a run, see {@link Effect#timeout(Duration)} for that.
     *
     * @param limit the limit
     * @return a new schedule
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public Schedule within(final Duration limit) {
        return new Schedule(delay, exponential, jittered, maxDelay, times, Objects.requireNonNull(limit, "limit"));
    }

    /**
     * Limits how long to wait between two runs.
     *
     * @param limit the longest delay
     * @return a new schedule
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public Schedule maxDelay(final Duration limit) {
        return new Schedule(delay, exponential, jittered, Timer.saturatedNanos(limit), times, within);
    }

    /**
     * Shortens every delay by a random part of up to one half, so that effects that failed together do not all come
     * back together.
     *
     * @return a new schedule
     */
    @CheckReturnValue
    @Contract(value = "-> new", pure = true)
    public Schedule jittered() {
        return new Schedule(delay, exponential, true, maxDelay, times, within);
    }

    boolean isTimed() {
        return within != null;
    }

    /**
     * Returns how long to wait before the next run.
     *
     * @param run     how many further runs there were already
     * @param elapsed the nanoseconds since the first run started, only used if the schedule {@link #isTimed()}
     * @return the nanoseconds, or a negative number to stop
     */
    long next(final int run, final long elapsed) {
        if (times != UNLIMITED && run >= times) return STOP;
        var wait = delay;
        if (exponential && wait > 0) wait = run >= Long.numberOfLeadingZeros(wait) - 1 ? Long.MAX_VALUE : wait << run;
        wait = Math.min(wait, maxDelay);
        if (jittered && wait > 1) wait -= ThreadLocalRandom.current().nextLong(wait / 2 + 1);
        return within != null && wait > Timer.saturatedNanos(within) - elapsed ? STOP : wait;
    }
}
