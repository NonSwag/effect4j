package dev.nonswag.effect.test;

import dev.nonswag.effect.Cause;
import dev.nonswag.effect.Reporter;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Keeps the failures nobody observed, so that a test can check that there are none, or which.
 */
public final class RecordingReporter implements Reporter {
    private final List<Cause> causes = new CopyOnWriteArrayList<>();

    /**
     * Creates a reporter without failures.
     */
    public RecordingReporter() {
    }

    @Override
    public void report(final Cause cause) {
        causes.add(cause);
    }

    /**
     * Returns the failures so far.
     *
     * @return a copy, the oldest first
     */
    public List<Cause> causes() {
        return List.copyOf(causes);
    }
}
