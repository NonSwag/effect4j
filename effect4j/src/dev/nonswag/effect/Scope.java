package dev.nonswag.effect;

import org.jetbrains.annotations.CheckReturnValue;
import org.jetbrains.annotations.Contract;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * Owns resources that live longer than one effect and releases them together, the latest first.
 * <p>
 * {@link Effect#scoped(Function)} closes its scope by itself. A scope made with {@link #Scope()} lives until
 * {@link #close()} is run, for example as long as an application:
 * <pre>{@code
 * private final Scope scope = new Scope();
 *
 * Effect<Pool> start = scope.acquire(Effect.async(() -> openPool()), pool -> Effect.async(pool::close));
 * Effect<Void> stop = scope.close();
 * }</pre>
 */
public final class Scope {
    private final List<Effect<?>> finalizers = new ArrayList<>();
    private boolean closed;

    /**
     * Creates an open scope without resources.
     */
    public Scope() {
    }

    /**
     * Acquires a resource that is released when this scope closes. Acquiring cannot be interrupted, so that no resource
     * is lost.
     *
     * @param acquire acquires the resource
     * @param release releases the resource
     * @param <R>     the type of the resource
     * @return an effect producing the resource, which fails with an {@link IllegalStateException} if the scope is closed
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public <R extends @Nullable Object> Effect<R> acquire(final Effect<R> acquire, final Function<? super R, ? extends Effect<?>> release) {
        Objects.requireNonNull(acquire, "acquire");
        Objects.requireNonNull(release, "release");
        return Effect.<R>defer(() -> {
            synchronized (finalizers) {
                if (closed) return closed();
            }
            return acquire.flatMap(resource -> {
                final Effect<?> finalizer = Effect.defer(() -> release.apply(resource));
                return add(finalizer) ? Effect.succeed(resource) : Effect.<R>defer(Scope::closed).ensuring(finalizer);
            });
        }).uninterruptible();
    }

    private boolean add(final Effect<?> finalizer) {
        synchronized (finalizers) {
            return !closed && finalizers.add(finalizer);
        }
    }

    private static <R extends @Nullable Object> Effect<R> closed() {
        return Effect.fail(new IllegalStateException("The scope is closed"));
    }

    /**
     * Creates an effect that closes this scope and releases its resources. It cannot be interrupted. If releasing one
     * fails, the others are released nevertheless, and the effect fails with the first problem in the end; the others
     * are suppressed exceptions of it. Closing twice does nothing.
     *
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "-> new", pure = true)
    public Effect<@Nullable Void> close() {
        return Effect.<@Nullable Void>defer(() -> {
            final List<Effect<?>> releases;
            synchronized (finalizers) {
                closed = true;
                releases = List.copyOf(finalizers).reversed();
                finalizers.clear();
            }
            Effect<@Nullable Void> all = Effect.succeed(null);
            for (final var release : releases) all = all.ensuring(release);
            return all;
        }).uninterruptible();
    }
}
