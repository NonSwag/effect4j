package dev.nonswag.effect;

import org.jetbrains.annotations.CheckReturnValue;
import org.jetbrains.annotations.Contract;
import org.jspecify.annotations.Nullable;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

/**
 * An outcome that is set once from the outside and that any number of effects can wait for. It replaces a
 * {@link java.util.concurrent.CompletableFuture} that is completed by hand.
 * <p>
 * Interrupting an effect that waits does not affect the others. A failure nobody waits for is not reported.
 *
 * @param <T> the type of the value
 */
public final class Deferred<T extends @Nullable Object> {
    private final Set<Consumer<Exit<?>>> waiting = new LinkedHashSet<>();
    private @Nullable Exit<T> exit;

    /**
     * Creates an outcome that is not set yet.
     */
    public Deferred() {
    }

    /**
     * Sets the outcome to a value.
     *
     * @param value the value
     * @return {@code false} if the outcome was set before, in which case it stays as it is
     */
    public boolean complete(final T value) {
        return completeWith(Exit.success(value));
    }

    /**
     * Sets the outcome to an expected problem.
     *
     * @param error the problem
     * @return {@code false} if the outcome was set before, in which case it stays as it is
     */
    public boolean fail(final Throwable error) {
        return completeWith(Exit.failure(Cause.failure(error)));
    }

    /**
     * Sets the outcome. The effects that wait continue in the contexts they were in.
     *
     * @param exit the outcome
     * @return {@code false} if the outcome was set before, in which case it stays as it is
     */
    public boolean completeWith(final Exit<T> exit) {
        Objects.requireNonNull(exit, "exit");
        final List<Consumer<Exit<?>>> resumed;
        synchronized (waiting) {
            if (this.exit != null) return false;
            this.exit = exit;
            resumed = List.copyOf(waiting);
            waiting.clear();
        }
        for (final var resume : resumed) resume.accept(exit);
        return true;
    }

    /**
     * Returns the outcome without waiting for it.
     *
     * @return the outcome, or empty if it is not set yet
     */
    public Optional<Exit<T>> poll() {
        synchronized (waiting) {
            return Optional.ofNullable(exit);
        }
    }

    /**
     * Creates an effect that waits for the outcome and ends with it.
     *
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "-> new", pure = true)
    public Effect<T> await() {
        return new Op.Async<>("a deferred value", (fiber, resume) -> {
            final Exit<T> present;
            synchronized (waiting) {
                present = exit;
                if (present == null) waiting.add(resume);
            }
            if (present != null) {
                resume.accept(present);
                return null;
            }
            return () -> {
                synchronized (waiting) {
                    waiting.remove(resume);
                }
            };
        });
    }
}
