package dev.nonswag.effect;

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * One run of an effect with a limit. It is {@code true} once the outcome is decided: by the effect, by the limit or by
 * an interruption.
 */
final class Limit extends AtomicBoolean {
    private Limit() {
    }

    /**
     * Runs an effect as child of a fiber.
     *
     * @param expired makes the outcome if the time is over
     * @return interrupts the effect
     */
    static <T extends @Nullable Object> Runnable start(
            final Effect<T> effect, final Duration limit, final Fiber<?> parent, final Consumer<Exit<?>> resume, final Supplier<Exit<?>> expired
    ) {
        final var decided = new Limit();
        final var child = parent.child(effect);
        final var timer = parent.runtime.clock().schedule(limit, () -> {
            if (!decided.compareAndSet(false, true)) return;
            Timer.leave(() -> {
                child.interrupt("Timed out after " + limit);
                resume.accept(expired.get());
            });
        });
        child.observe(exit -> {
            timer.run();
            if (decided.compareAndSet(false, true)) resume.accept(exit);
            else child.reportLate(exit);
        });
        child.start();
        return () -> {
            decided.set(true);
            timer.run();
            child.interrupt("The effect waiting for it was interrupted");
        };
    }
}
