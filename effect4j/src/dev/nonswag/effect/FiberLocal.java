package dev.nonswag.effect;

import org.jetbrains.annotations.CheckReturnValue;
import org.jetbrains.annotations.Contract;
import org.jspecify.annotations.Nullable;

/**
 * A value that follows an effect across threads, such as the id of a request for logs and traces. It replaces a
 * {@link ThreadLocal}, which stays behind when an effect switches its thread.
 * <pre>{@code
 * private static final FiberLocal<String> REQUEST = new FiberLocal<>("none");
 *
 * REQUEST.with(id, Effect.async(() -> load()).tap(value -> logger.info("{}: {}", REQUEST.current(), value)))
 * }</pre>
 * Effects that are part of another effect, for example with {@link Effect#all} or {@link Effect#timeout}, and effects
 * started by one of its steps see the values of that effect.
 *
 * @param <T> the type of the value
 */
public final class FiberLocal<T extends @Nullable Object> {
    private static final ThreadLocal<@Nullable Values> CURRENT = new ThreadLocal<>();
    private static volatile boolean used;

    private final T initial;

    /**
     * Creates a value.
     *
     * @param initial the value where no other is set
     */
    public FiberLocal(final T initial) {
        this.initial = initial;
        used = true;
    }

    /**
     * Runs an effect with another value.
     *
     * @param value  the value while {@code effect} runs
     * @param effect the effect to run
     * @param <R>    the type of the effect's value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public <R extends @Nullable Object> Effect<R> with(final T value, final Effect<R> effect) {
        return new Op.WithLocal<>(effect, this, value);
    }

    /**
     * Creates an effect that produces the value it runs with.
     *
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "-> new", pure = true)
    public Effect<T> get() {
        return new Op.Inspect<>(fiber -> Effect.succeed(find(fiber.locals)));
    }

    /**
     * Returns the value of the effect whose step the calling thread currently runs.
     *
     * @return the value, or the initial value outside of effects
     */
    public T current() {
        return find(CURRENT.get());
    }

    @SuppressWarnings("unchecked")
    private T find(@Nullable final Values values) {
        for (var entry = values; entry != null; entry = entry.next) if (entry.key == this) return (T) entry.value;
        return initial;
    }

    /**
     * Returns the values of the calling thread, at no cost while no value exists.
     */
    static @Nullable Values values() {
        return used ? CURRENT.get() : null;
    }

    static boolean isUsed() {
        return used;
    }

    static void enter(@Nullable final Values values) {
        if (values == null) CURRENT.remove();
        else CURRENT.set(values);
    }

    /**
     * The values of a fiber, the latest first.
     */
    record Values(FiberLocal<?> key, @Nullable Object value, @Nullable Values next) {
    }
}
