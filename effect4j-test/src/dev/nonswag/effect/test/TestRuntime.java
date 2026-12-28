package dev.nonswag.effect.test;

import dev.nonswag.effect.Context;
import dev.nonswag.effect.Effect;
import dev.nonswag.effect.EffectRuntime;
import dev.nonswag.effect.Exit;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * A runtime for one test: a thread named {@code "sync"} as main thread, virtual threads as workers, a {@link TestClock}
 * and a {@link RecordingReporter}.
 * <pre>{@code
 * try (var test = new TestRuntime()) {
 *     var handle = job.retry(Schedule.spaced(Duration.ofHours(1)).times(1)).runAsync(test.runtime());
 *     test.clock().awaitScheduled(1, Duration.ofSeconds(5));
 *     test.clock().advance(Duration.ofHours(1));
 *     assertEquals("done", handle.await(Duration.ofSeconds(5)));
 * }
 * }</pre>
 * It is not installed, so tests can run at the same time. Code that runs effects without naming a runtime needs
 * {@link #install()}.
 */
public final class TestRuntime implements AutoCloseable {
    private static final Duration LIMIT = Duration.ofSeconds(10);

    private final TestClock clock = new TestClock();
    private final RecordingReporter reporter = new RecordingReporter();
    private final ExecutorService sync = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().name("sync").factory());
    private final EffectRuntime runtime = EffectRuntime.builder()
            .sync(Context.of("sync", sync))
            .clock(clock)
            .reporter(reporter)
            .build();

    /**
     * Creates a runtime that is not installed.
     */
    public TestRuntime() {
    }

    /**
     * Makes this the current runtime until it is closed.
     *
     * @return this runtime
     * @throws IllegalStateException if another runtime is installed
     */
    public TestRuntime install() {
        runtime.install();
        return this;
    }

    /**
     * Runs an effect that does not need the time to move and waits up to ten seconds for it.
     *
     * @param effect the effect
     * @param <T>    the type of the value
     * @return how the effect ended
     */
    public <T extends @Nullable Object> Exit<T> run(final Effect<T> effect) {
        return effect.exit().await(runtime, LIMIT);
    }

    /**
     * Returns the runtime to run effects on.
     *
     * @return the runtime
     */
    public EffectRuntime runtime() {
        return runtime;
    }

    /**
     * Returns the clock of the runtime.
     *
     * @return the clock
     */
    public TestClock clock() {
        return clock;
    }

    /**
     * Returns the reporter of the runtime.
     *
     * @return the reporter
     */
    public RecordingReporter reporter() {
        return reporter;
    }

    /**
     * Closes the runtime and ends its main thread.
     */
    @Override
    public void close() {
        runtime.close();
        sync.shutdownNow();
    }
}
