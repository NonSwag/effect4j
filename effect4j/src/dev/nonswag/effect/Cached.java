package dev.nonswag.effect;

import org.jspecify.annotations.Nullable;

import java.util.function.Consumer;

/**
 * Shares the runs of an effect and keeps its value, for {@link Effect#cached()}.
 */
final class Cached<T extends @Nullable Object> implements Op.Registrar {
    private final Effect<T> source;
    private final long lifetime;
    private @Nullable Fiber<T> running;
    private Exit.@Nullable Success<T> value;
    private long loadedAt;

    /**
     * @param lifetime how many nanoseconds the value is kept
     */
    Cached(final Effect<T> source, final long lifetime) {
        this.source = source;
        this.lifetime = lifetime;
    }

    @Override
    public @Nullable Runnable register(final Fiber<?> fiber, final Consumer<Exit<?>> resume) {
        final Exit.Success<T> present;
        Fiber<T> run = null;
        var first = false;
        synchronized (this) {
            present = value != null && (lifetime == Long.MAX_VALUE || fiber.runtime.clock().nanoTime() - loadedAt < lifetime) ? value : null;
            if (present == null) {
                first = running == null;
                if (running == null) running = fiber.child(source);
                run = running;
            }
        }
        if (present != null) {
            resume.accept(present);
            return null;
        }
        if (first) {
            final var clock = fiber.runtime.clock();
            run.observe(exit -> ended(exit, clock));
        }
        run.observe(resume);
        if (first) run.start();
        else run.offerQueued(run.runtime);
        return null;
    }

    private synchronized void ended(final Exit<T> exit, final Clock clock) {
        running = null;
        if (!(exit instanceof final Exit.Success<T> success)) return;
        value = success;
        loadedAt = clock.nanoTime();
    }
}
