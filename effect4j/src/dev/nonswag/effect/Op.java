package dev.nonswag.effect;

import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The primitive operations every effect is built from; {@link Fiber} interprets them.
 */
final class Op {
    private Op() {
    }

    static <S extends @Nullable Object, T extends @Nullable Object> Effect<T> flatMap(
            final Effect<S> source, final Function<? super S, ? extends Effect<? extends T>> next
    ) {
        return Origin.ENABLED ? new TracedFlatMap<>(source, next) : new FlatMap<>(source, next);
    }

    static <S extends @Nullable Object, T extends @Nullable Object> Effect<T> map(
            final Effect<S> source, final Function<? super S, ? extends T> mapper
    ) {
        return Origin.ENABLED ? new TracedMap<>(source, mapper) : new Map<>(source, mapper);
    }

    static <T extends @Nullable Object> Effect<T> call(final Callable<? extends T> callable) {
        return Origin.ENABLED ? new TracedCall<>(callable) : new Call<>(callable);
    }

    static <T extends @Nullable Object> Effect<T> defer(final Supplier<? extends Effect<? extends T>> effect) {
        return new Inspect<>(ignored -> effect.get());
    }

    /**
     * Which problems a {@link Fold} handles.
     */
    enum Catch {
        /**
         * What recovery operators handle: everything except interruptions and fatal errors.
         */
        RECOVERABLE,
        /**
         * Everything except interruptions.
         */
        CAUSES,
        /**
         * Everything, for finalizers.
         */
        EVERYTHING
    }

    /**
     * Produces a value that is already known.
     */
    static final class Succeed<T extends @Nullable Object> extends Effect<T> {
        static final Succeed<@Nullable Void> NOTHING = new Succeed<>(null);

        final T value;

        Succeed(final T value) {
            this.value = value;
        }
    }

    /**
     * Fails with a cause.
     */
    static final class Fail<T extends @Nullable Object> extends Effect<T> {
        final Cause cause;

        Fail(final Cause cause) {
            this.cause = Objects.requireNonNull(cause, "cause");
        }
    }

    /**
     * Calls user code on the thread the fiber currently runs on.
     */
    static class Call<T extends @Nullable Object> extends Effect<T> {
        final Callable<? extends T> callable;

        Call(final Callable<? extends T> callable) {
            this.callable = Objects.requireNonNull(callable, "callable");
        }

        @Nullable
        Origin origin() {
            return null;
        }
    }

    private static final class TracedCall<T extends @Nullable Object> extends Call<T> {
        private final Origin origin = new Origin();

        TracedCall(final Callable<? extends T> callable) {
            super(callable);
        }

        @Override
        Origin origin() {
            return origin;
        }
    }

    /**
     * Calls user code like {@link Call}, but an interruption of the fiber interrupts the thread too.
     */
    static final class Blocking<T extends @Nullable Object> extends Effect<T> {
        final Callable<? extends T> callable;

        Blocking(final Callable<? extends T> callable) {
            this.callable = Objects.requireNonNull(callable, "callable");
        }
    }

    /**
     * Runs a source effect, then the effect a function makes from its value.
     */
    static class FlatMap<T extends @Nullable Object> extends Effect<T> {
        final Effect<?> source;
        final Function<@Nullable Object, ? extends Effect<?>> next;

        @SuppressWarnings("unchecked")
        <S extends @Nullable Object> FlatMap(final Effect<S> source, final Function<? super S, ? extends Effect<? extends T>> next) {
            this.source = Objects.requireNonNull(source, "source");
            this.next = (Function<@Nullable Object, ? extends Effect<?>>) Objects.requireNonNull(next, "next");
        }

        @Nullable
        Origin origin() {
            return null;
        }
    }

    private static final class TracedFlatMap<T extends @Nullable Object> extends FlatMap<T> {
        private final Origin origin = new Origin();

        <S extends @Nullable Object> TracedFlatMap(final Effect<S> source, final Function<? super S, ? extends Effect<? extends T>> next) {
            super(source, next);
        }

        @Override
        Origin origin() {
            return origin;
        }
    }

    /**
     * Runs a source effect, then transforms its value.
     */
    static class Map<T extends @Nullable Object> extends Effect<T> {
        final Effect<?> source;
        final Function<@Nullable Object, ?> mapper;

        @SuppressWarnings("unchecked")
        <S extends @Nullable Object> Map(final Effect<S> source, final Function<? super S, ? extends T> mapper) {
            this.source = Objects.requireNonNull(source, "source");
            this.mapper = (Function<@Nullable Object, ?>) Objects.requireNonNull(mapper, "mapper");
        }

        @Nullable
        Origin origin() {
            return null;
        }
    }

    private static final class TracedMap<T extends @Nullable Object> extends Map<T> {
        private final Origin origin = new Origin();

        <S extends @Nullable Object> TracedMap(final Effect<S> source, final Function<? super S, ? extends T> mapper) {
            super(source, mapper);
        }

        @Override
        Origin origin() {
            return origin;
        }
    }

    /**
     * Runs an effect, then another one.
     */
    static final class Then<T extends @Nullable Object> extends Effect<T> {
        final Effect<?> first;
        final Effect<? extends T> second;

        Then(final Effect<?> first, final Effect<? extends T> second) {
            this.first = Objects.requireNonNull(first, "first");
            this.second = Objects.requireNonNull(second, "second");
        }
    }

    /**
     * Runs a source effect, then moves the fiber to a context and keeps the value.
     */
    static final class ShiftAfter<T extends @Nullable Object> extends Effect<T> {
        final Effect<T> source;
        final Shift shift;

        ShiftAfter(final Effect<T> source, final Shift shift) {
            this.source = source;
            this.shift = shift;
        }
    }

    /**
     * Runs a source effect, then continues with one of two functions depending on how it ended. Without a function for
     * success, the value is kept.
     */
    static final class Fold<T extends @Nullable Object> extends Effect<T> {
        final Effect<?> source;
        final Function<Cause, ? extends Effect<?>> failure;
        final @Nullable Function<@Nullable Object, ? extends Effect<?>> success;
        final Catch catches;

        @SuppressWarnings("unchecked")
        <S extends @Nullable Object> Fold(
                final Effect<S> source,
                final Function<Cause, ? extends Effect<? extends T>> failure,
                @Nullable final Function<? super S, ? extends Effect<? extends T>> success,
                final Catch catches
        ) {
            this.source = Objects.requireNonNull(source, "source");
            this.failure = Objects.requireNonNull(failure, "failure");
            this.success = (Function<@Nullable Object, ? extends Effect<?>>) success;
            this.catches = catches;
        }
    }

    /**
     * Moves the fiber to a context, unless it already is in it.
     */
    static final class Shift extends Effect<@Nullable Void> {
        static final Shift SYNC = new Shift(null);
        static final Shift ASYNC = new Shift(null);
        /**
         * Leaves the thread and comes back to the same context, so that others get their turn.
         */
        static final Shift YIELD = new Shift(null);

        final @Nullable Context context;

        Shift(@Nullable final Context context) {
            this.context = context;
        }

        Context resolve(final EffectRuntime runtime) {
            if (context != null) return context;
            return this == SYNC ? runtime.sync() : runtime.async();
        }
    }

    /**
     * Suspends the fiber until a callback delivers its outcome.
     */
    static final class Async<T extends @Nullable Object> extends Effect<T> {
        final String waitsFor;
        final Registrar registrar;

        Async(final String waitsFor, final Registrar registrar) {
            this.waitsFor = waitsFor;
            this.registrar = Objects.requireNonNull(registrar, "registrar");
        }
    }

    /**
     * Continues with an effect made from the fiber that runs it.
     */
    static final class Inspect<T extends @Nullable Object> extends Effect<T> {
        final Function<Fiber<?>, ? extends Effect<?>> next;

        Inspect(final Function<Fiber<?>, ? extends Effect<? extends T>> next) {
            this.next = next;
        }
    }

    /**
     * Runs a source effect without delivering interruptions; they are delivered after it.
     */
    static final class Uninterruptible<T extends @Nullable Object> extends Effect<T> {
        final Effect<T> source;

        Uninterruptible(final Effect<T> source) {
            this.source = Objects.requireNonNull(source, "source");
        }
    }

    /**
     * Runs a source effect inside of an {@link Uninterruptible} effect as if that were not there.
     */
    static final class Unmasked<T extends @Nullable Object> extends Effect<T> {
        final Effect<T> source;

        Unmasked(final Effect<T> source) {
            this.source = Objects.requireNonNull(source, "source");
        }
    }

    /**
     * Runs a source effect under a name.
     */
    static final class Named<T extends @Nullable Object> extends Effect<T> {
        final Effect<T> source;
        final String name;

        Named(final Effect<T> source, final String name) {
            this.source = Objects.requireNonNull(source, "source");
            this.name = Objects.requireNonNull(name, "name");
        }
    }

    /**
     * Runs a source effect with a value of a {@link FiberLocal}.
     */
    static final class WithLocal<T extends @Nullable Object> extends Effect<T> {
        final Effect<T> source;
        final FiberLocal<?> key;
        final @Nullable Object value;

        WithLocal(final Effect<T> source, final FiberLocal<?> key, @Nullable final Object value) {
            this.source = Objects.requireNonNull(source, "source");
            this.key = key;
            this.value = value;
        }
    }

    /**
     * Starts the asynchronous part of an {@link Async} effect.
     */
    @FunctionalInterface
    interface Registrar {
        /**
         * Starts the work. {@code resume} must be called once with the outcome; later calls are ignored.
         *
         * @param fiber  the fiber that suspends
         * @param resume delivers the outcome
         * @return what to call when the fiber is interrupted while it waits, or {@code null}
         * @throws Throwable if the work could not be started
         */
        @Nullable
        Runnable register(Fiber<?> fiber, Consumer<Exit<?>> resume) throws Throwable;
    }
}
