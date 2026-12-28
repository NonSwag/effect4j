package dev.nonswag.effect;

import org.jspecify.annotations.Nullable;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.IntFunction;

/**
 * One run of several effects as children of a fiber, a limited number at a time. A subclass decides from their outcomes
 * when the group has a result; the children that still run are interrupted then.
 *
 * @param <T> the type of the children's values
 */
abstract class Group<T extends @Nullable Object> {
    private final Fiber<?> parent;
    private final Consumer<Exit<?>> resume;
    private final IntFunction<Effect<? extends T>> effects;
    private final Thread registrant = Thread.currentThread();
    private final @Nullable Fiber<?>[] running;
    private final int limit;
    private int next;
    private int active;
    private boolean registering = true;
    private boolean starting;
    private boolean done;

    Group(final Fiber<?> parent, final Consumer<Exit<?>> resume, final int size, final int limit, final IntFunction<Effect<? extends T>> effects) {
        this.parent = parent;
        this.resume = resume;
        this.effects = effects;
        this.running = new Fiber<?>[size];
        this.limit = limit;
    }

    /**
     * Receives the outcome of a child. Never called twice at the same time, nor after it returned a result.
     *
     * @return the result of the group, or {@code null} to go on
     */
    abstract @Nullable Exit<?> ended(int index, Exit<? extends T> exit);

    /**
     * Starts the first effects.
     *
     * @return interrupts the group
     */
    Runnable start() {
        startMore();
        synchronized (this) {
            registering = false;
        }
        return () -> {
            synchronized (this) {
                done = true;
            }
            interrupt("The effect waiting for it was interrupted");
        };
    }

    /**
     * Starts effects until the limit is reached. Only one thread does so at a time, in a loop, because an effect may
     * end before starting it returns.
     */
    private void startMore() {
        while (true) {
            final int index;
            final boolean here;
            synchronized (this) {
                if (starting || done || next == running.length || active == limit) return;
                starting = true;
                active++;
                index = next++;
                here = registering && Thread.currentThread() == registrant;
            }
            start(index, effects.apply(index), here);
            synchronized (this) {
                starting = false;
            }
        }
    }

    private <S extends T> void start(final int index, final Effect<S> effect, final boolean here) {
        final var child = parent.child(here ? effect : parent.returning(effect));
        synchronized (this) {
            running[index] = child;
        }
        child.observe(exit -> ended(index, child, exit));
        child.start();
    }

    private <S extends T> void ended(final int index, final Fiber<S> child, final Exit<S> exit) {
        final Exit<?> result;
        final boolean late;
        synchronized (this) {
            running[index] = null;
            active--;
            late = done;
            result = late ? null : ended(index, exit);
            if (result != null) done = true;
        }
        if (late) {
            child.reportLate(exit);
        } else if (result != null) {
            interrupt("Another effect of its group decided the result");
            resume.accept(result);
        } else {
            startMore();
        }
    }

    private void interrupt(final String reason) {
        final List<Fiber<?>> fibers;
        synchronized (this) {
            if (active == 0) return;
            fibers = Arrays.stream(running).<Fiber<?>>mapMulti((fiber, sink) -> {
                if (fiber != null) sink.accept(fiber);
            }).toList();
        }
        for (final var fiber : fibers) fiber.interrupt(reason);
    }

    /**
     * Collects all values; the first failure is the result.
     */
    static final class Values<T extends @Nullable Object> extends Group<T> {
        private final @Nullable Object[] values;
        private int remaining;

        Values(final Fiber<?> parent, final Consumer<Exit<?>> resume, final int size, final int limit, final IntFunction<Effect<? extends T>> effects) {
            super(parent, resume, size, limit, effects);
            this.values = new Object[size];
            this.remaining = size;
        }

        @Override
        @Nullable
        Exit<?> ended(final int index, final Exit<? extends T> exit) {
            if (!(exit instanceof Exit.Success<?>(final var value))) return exit;
            values[index] = value;
            return --remaining == 0 ? Exit.success(Collections.unmodifiableList(Arrays.asList(values))) : null;
        }
    }

    /**
     * Collects all outcomes.
     */
    static final class Exits<T extends @Nullable Object> extends Group<T> {
        private final @Nullable Object[] exits;
        private int remaining;

        Exits(final Fiber<?> parent, final Consumer<Exit<?>> resume, final int size, final int limit, final IntFunction<Effect<? extends T>> effects) {
            super(parent, resume, size, limit, effects);
            this.exits = new Object[size];
            this.remaining = size;
        }

        @Override
        @Nullable
        Exit<?> ended(final int index, final Exit<? extends T> exit) {
            exits[index] = exit;
            return --remaining == 0 ? Exit.success(Collections.unmodifiableList(Arrays.asList(exits))) : null;
        }
    }

    /**
     * The first outcome is the result.
     */
    static final class First<T extends @Nullable Object> extends Group<T> {
        First(final Fiber<?> parent, final Consumer<Exit<?>> resume, final int size, final IntFunction<Effect<? extends T>> effects) {
            super(parent, resume, size, size, effects);
        }

        @Override
        Exit<?> ended(final int index, final Exit<? extends T> exit) {
            return exit;
        }
    }

    /**
     * The first value is the result. If there is none, the first failure is, with the others as suppressed exceptions.
     */
    static final class FirstSuccess<T extends @Nullable Object> extends Group<T> {
        private @Nullable Cause failure;
        private int remaining;

        FirstSuccess(final Fiber<?> parent, final Consumer<Exit<?>> resume, final int size, final IntFunction<Effect<? extends T>> effects) {
            super(parent, resume, size, size, effects);
            this.remaining = size;
        }

        @Override
        @Nullable
        Exit<?> ended(final int index, final Exit<? extends T> exit) {
            if (!(exit instanceof Exit.Failure<?>(final var cause))) return exit;
            if (failure == null) failure = cause;
            else if (failure.error() != cause.error()) failure.error().addSuppressed(cause.error());
            return --remaining == 0 ? Exit.failure(Objects.requireNonNull(failure)) : null;
        }
    }
}
