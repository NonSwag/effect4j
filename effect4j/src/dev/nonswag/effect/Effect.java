package dev.nonswag.effect;

import org.jetbrains.annotations.CheckReturnValue;
import org.jetbrains.annotations.Contract;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * A description of work that produces a value of type {@code T} or fails with a {@link Cause}.
 * <p>
 * An effect is lazy: creating or combining effects runs nothing. Work only happens when the effect is run with
 * {@link #runAsync()}, {@link #fork()}, {@link #await(Duration)} or {@link #toFuture()}, and every run does all of it
 * again. An effect that is created and then dropped therefore never runs, which static analysis reports because all
 * methods that only build effects are marked {@code @Contract(pure = true)}.
 * <p>
 * Each step runs in a {@link Context}: {@link #sync} steps on the main thread, {@link #async} steps on a worker,
 * {@link #on} steps wherever the given context runs them. A step without a context of its own runs where the
 * previous step ended, and an effect that has not chosen a context starts on the thread that runs it.
 *
 * @param <T> the type of the value
 */
public abstract class Effect<T extends @Nullable Object> {
    Effect() {
    }

    /**
     * Creates an effect that produces a value.
     *
     * @param value the value
     * @param <T>   the type of the value
     * @return an effect producing {@code value}
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> succeed(final T value) {
        return new Op.Succeed<>(value);
    }

    /**
     * Creates an effect that fails with an expected problem ({@link Cause.Kind#FAILURE}).
     *
     * @param error the problem
     * @param <T>   the type of the value
     * @return an effect failing with {@code error}
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> fail(final Throwable error) {
        return new Op.Fail<>(Cause.failure(Objects.requireNonNull(error, "error")));
    }

    /**
     * Creates an effect that fails with a cause.
     *
     * @param cause the cause
     * @param <T>   the type of the value
     * @return an effect failing with {@code cause}
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> failCause(final Cause cause) {
        return new Op.Fail<>(cause);
    }

    /**
     * Creates an effect that ends like an exit, the opposite of {@link #exit()}.
     *
     * @param exit the exit
     * @param <T>  the type of the value
     * @return an effect producing the value of {@code exit} or failing with its cause
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> fromExit(final Exit<? extends T> exit) {
        return exit.fold(Op.Fail::new, Op.Succeed::new);
    }

    /**
     * Creates an effect that calls a function wherever the effect currently runs, without switching context.
     * A checked exception it throws is a failure, an unchecked one a defect (see {@link Cause#of(Throwable)}).
     *
     * @param callable the function
     * @param <T>      the type of the value
     * @return an effect calling {@code callable}
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> of(final Callable<? extends T> callable) {
        return Op.call(callable);
    }

    /**
     * Creates an effect that performs an action wherever the effect currently runs, without switching context.
     *
     * @param action the action
     * @return an effect performing {@code action} and producing {@code null}
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static Effect<@Nullable Void> run(final Action action) {
        Objects.requireNonNull(action, "action");
        return Op.call(() -> {
            action.run();
            return null;
        });
    }

    /**
     * Creates an effect that calls a function on the main thread.
     *
     * @param callable the function
     * @param <T>      the type of the value
     * @return an effect calling {@code callable} in the sync context
     * @see EffectRuntime#sync()
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> sync(final Callable<? extends T> callable) {
        return Effect.<T>of(callable).on(Op.Shift.SYNC);
    }

    /**
     * Creates an effect that performs an action on the main thread.
     *
     * @param action the action
     * @return an effect performing {@code action} in the sync context
     * @see EffectRuntime#sync()
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static Effect<@Nullable Void> sync(final Action action) {
        return run(action).on(Op.Shift.SYNC);
    }

    /**
     * Creates an effect that calls a function on an async worker thread.
     *
     * @param callable the function
     * @param <T>      the type of the value
     * @return an effect calling {@code callable} in the async context
     * @see EffectRuntime#async()
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> async(final Callable<? extends T> callable) {
        return Effect.<T>of(callable).on(Op.Shift.ASYNC);
    }

    /**
     * Creates an effect that performs an action on an async worker thread.
     *
     * @param action the action
     * @return an effect performing {@code action} in the async context
     * @see EffectRuntime#async()
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static Effect<@Nullable Void> async(final Action action) {
        return run(action).on(Op.Shift.ASYNC);
    }

    /**
     * Creates an effect that calls a function in a context.
     *
     * @param context  where to call it
     * @param callable the function
     * @param <T>      the type of the value
     * @return an effect calling {@code callable} in {@code context}
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> on(final Context context, final Callable<? extends T> callable) {
        return Effect.<T>of(callable).on(context);
    }

    /**
     * Creates an effect that performs an action in a context.
     *
     * @param context where to perform it
     * @param action  the action
     * @return an effect performing {@code action} in {@code context}
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public static Effect<@Nullable Void> on(final Context context, final Action action) {
        return run(action).on(context);
    }

    /**
     * Creates an effect from a future-returning call, for APIs that still use futures. The call is made each time the
     * effect runs; a failed future is a failure and a cancelled one an interruption. Interrupting the effect stops
     * waiting for the future but does not cancel it, since it may be shared.
     *
     * @param future makes the future
     * @param <T>    the type of the value
     * @return an effect waiting for the future
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> fromFuture(final Supplier<? extends CompletionStage<? extends T>> future) {
        Objects.requireNonNull(future, "future");
        return new Op.Async<>("a future", (fiber, resume) -> {
            final CompletionStage<? extends T> stage = Objects.requireNonNull(future.get(), "The supplier returned no future");
            stage.whenComplete((value, error) -> resume.accept(error == null
                    ? Exit.success(value)
                    : Exit.failure(Cause.ofFuture(error))));
            return null;
        });
    }

    /**
     * Creates an effect that waits for work reporting its outcome through a callback, for APIs that use callbacks
     * and for waiting on things that are not effects. The work is started each time the effect runs. The effect
     * waits without blocking a thread and continues in the context it was in once the outcome arrives.
     *
     * <pre>{@code
     * Effect.<Report>callback(resume -> {
     *     var task = scanner.start(report -> resume.accept(Exit.success(report)));
     *     return task::cancel;
     * })
     * }</pre>
     * <p>
     * If the effect is interrupted while it waits, the action {@code callback} returned is run and the effect stops
     * waiting; an outcome delivered afterwards is ignored.
     *
     * @param callback starts the work and returns what to do on interruption
     * @param <T>      the type of the value
     * @return an effect waiting for the outcome
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> callback(final Callback<T> callback) {
        Objects.requireNonNull(callback, "callback");
        return new Op.Async<>("a callback", (fiber, resume) -> {
            final Action cancel;
            try {
                cancel = callback.register(exit -> resume.accept(Objects.requireNonNull(exit, "exit")));
            } catch (final Throwable t) {
                resume.accept(Exit.failure(Cause.of(t)));
                return null;
            }
            if (cancel == null) return null;
            return () -> {
                try {
                    cancel.run();
                } catch (final RuntimeException | Error e) {
                    throw e;
                } catch (final Exception e) {
                    throw new CompletionException(e);
                }
            };
        });
    }

    /**
     * Creates an effect that builds another effect each time it runs, for example to recurse.
     *
     * @param effect makes the effect to run
     * @param <T>    the type of the value
     * @return an effect running what {@code effect} makes
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> defer(final Supplier<? extends Effect<? extends T>> effect) {
        Objects.requireNonNull(effect, "effect");
        return Op.defer(effect);
    }

    /**
     * Creates an effect that waits without blocking a thread. Afterwards the effect continues in the context it was
     * in.
     *
     * @param duration how long to wait
     * @return an effect that waits
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static Effect<@Nullable Void> sleep(final Duration duration) {
        Objects.requireNonNull(duration, "duration");
        return new Op.Async<>("a delay", (fiber, resume) -> fiber.runtime.clock().schedule(duration, () -> resume.accept(Exit.success(null))));
    }

    /**
     * Creates an effect that lets others use its thread and then continues in the same context. Use it between the
     * steps of long computations, because an effect keeps its thread until it waits or switches its context.
     *
     * @return an effect that continues later
     */
    @CheckReturnValue
    @Contract(pure = true)
    public static Effect<@Nullable Void> yieldNow() {
        return Op.Shift.YIELD;
    }

    /**
     * Creates an effect that calls a function on an async worker thread and interrupts the thread if the effect is
     * interrupted meanwhile, for calls that block, such as {@link Thread#sleep(Duration)} or reading from a queue. The
     * steps of all other effects finish before an interruption takes effect.
     * <p>
     * An exception thrown after the thread was interrupted counts as part of the interruption. The function is not
     * interrupted inside of an {@link #uninterruptible()} effect.
     *
     * @param callable the function
     * @param <T>      the type of the value
     * @return an effect calling {@code callable} in the async context
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> interruptible(final Callable<? extends T> callable) {
        final Effect<T> blocking = new Op.Blocking<>(callable);
        return blocking.on(Op.Shift.ASYNC);
    }

    /**
     * Creates an effect that acquires a resource, uses it and releases it, no matter how using it ends.
     * <pre>{@code
     * Effect.acquireUseRelease(
     *         Effect.async(() -> pool.take()),
     *         connection -> Effect.async(() -> connection.query(sql)),
     *         connection -> Effect.run(() -> pool.giveBack(connection)))
     * }</pre>
     * Acquiring and releasing cannot be interrupted, so the resource is never lost: if the effect is interrupted while
     * it acquires, the resource is released right away. Only using it can be interrupted. If releasing fails, the effect
     * fails as described for {@link #ensuring(Effect)}.
     *
     * @param acquire acquires the resource
     * @param use     makes the effect that uses the resource
     * @param release makes the effect that releases the resource
     * @param <R>     the type of the resource
     * @param <T>     the type of the value
     * @return a new effect
     * @see #using
     */
    @CheckReturnValue
    @Contract(value = "_, _, _ -> new", pure = true)
    public static <R extends @Nullable Object, T extends @Nullable Object> Effect<T> acquireUseRelease(
            final Effect<R> acquire, final Function<? super R, ? extends Effect<? extends T>> use, final Function<? super R, ? extends Effect<?>> release
    ) {
        Objects.requireNonNull(use, "use");
        Objects.requireNonNull(release, "release");
        return new Op.Uninterruptible<>(Op.flatMap(acquire, resource -> new Op.Unmasked<>(Op.<T>defer(() -> use.apply(resource)))
                .ensuring(Op.defer(() -> release.apply(resource)))));
    }

    /**
     * Creates an effect that opens a resource, uses it and closes it, like a try-with-resources statement across steps
     * and threads. It is closed in the context in which using it ended. See {@link #acquireUseRelease}.
     * <pre>{@code
     * Effect.using(Effect.async(() -> openConnection()), connection -> Effect.async(() -> connection.query(sql)))
     * }</pre>
     *
     * @param open opens the resource
     * @param use  makes the effect that uses the resource
     * @param <R>  the type of the resource
     * @param <T>  the type of the value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public static <R extends AutoCloseable, T extends @Nullable Object> Effect<T> using(
            final Effect<R> open, final Function<? super R, ? extends Effect<? extends T>> use
    ) {
        return acquireUseRelease(open, use, resource -> run(resource::close));
    }

    /**
     * Creates an effect with a {@link Scope} that is closed when the effect ends, for several resources that would
     * otherwise need nested {@link #acquireUseRelease} calls.
     *
     * @param effect makes the effect from the scope
     * @param <T>    the type of the value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> scoped(final Function<? super Scope, ? extends Effect<? extends T>> effect) {
        return acquireUseRelease(defer(() -> succeed(new Scope())), effect, Scope::close);
    }

    /**
     * Creates an effect that only runs another effect if a condition is met.
     *
     * @param condition checked each time the effect runs
     * @param effect    the effect to run
     * @return an effect producing {@code null}
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public static Effect<@Nullable Void> when(final BooleanSupplier condition, final Effect<?> effect) {
        Objects.requireNonNull(condition, "condition");
        Objects.requireNonNull(effect, "effect");
        return defer(() -> condition.getAsBoolean() ? effect.andThen(Op.Succeed.NOTHING) : Op.Succeed.NOTHING);
    }

    /**
     * Creates an effect that runs several effects and collects their values in order. The effects start one after
     * another, so those that switch context run in parallel. The first failure interrupts the others and is the
     * result.
     *
     * @param effects the effects to run
     * @param <T>     the type of the values
     * @return an effect producing all values in the order of {@code effects}
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<List<T>> all(final Collection<? extends Effect<? extends T>> effects) {
        return all(effects, Integer.MAX_VALUE);
    }

    /**
     * Creates an effect like {@link #all(Collection)} that runs only some effects at the same time.
     *
     * @param effects     the effects to run
     * @param concurrency how many effects run at the same time at most
     * @param <T>         the type of the values
     * @return an effect producing all values in the order of {@code effects}
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<List<T>> all(final Collection<? extends Effect<? extends T>> effects, final int concurrency) {
        final List<Effect<? extends T>> copy = List.copyOf(effects);
        checkConcurrency(concurrency);
        if (copy.isEmpty()) return succeed(List.of());
        return new Op.Async<>("a group of effects", (parent, resume) ->
                new Group.Values<T>(parent, resume, copy.size(), concurrency, copy::get).start());
    }

    private static void checkConcurrency(final int concurrency) {
        if (concurrency < 1) throw new IllegalArgumentException("concurrency must be at least 1: " + concurrency);
    }

    /**
     * Creates an effect that makes an effect from each item, runs a limited number of them at the same time and collects
     * their values in order. The first failure interrupts the others and is the result.
     * <pre>{@code
     * Effect.forEach(ids, 8, id -> Effect.async(() -> download(id)))
     * }</pre>
     *
     * @param items       the items
     * @param concurrency how many effects run at the same time at most
     * @param mapper      makes the effect for an item, once it is its turn
     * @param <A>         the type of the items
     * @param <T>         the type of the values
     * @return an effect producing all values in the order of {@code items}
     */
    @CheckReturnValue
    @Contract(value = "_, _, _ -> new", pure = true)
    public static <A extends @Nullable Object, T extends @Nullable Object> Effect<List<T>> forEach(
            final Collection<? extends A> items, final int concurrency, final Function<? super A, ? extends Effect<? extends T>> mapper
    ) {
        Objects.requireNonNull(mapper, "mapper");
        checkConcurrency(concurrency);
        final List<A> copy = Collections.unmodifiableList(new ArrayList<>(items));
        if (copy.isEmpty()) return succeed(List.of());
        return new Op.Async<>("a group of effects", (parent, resume) ->
                new Group.Values<T>(parent, resume, copy.size(), concurrency, index -> defer(() -> mapper.apply(copy.get(index)))).start());
    }

    /**
     * Creates an effect that runs several effects like {@link #all(Collection)} and collects how each of them ended. A
     * failure or an interruption of one does not affect the others.
     *
     * @param effects the effects to run
     * @param <T>     the type of the values
     * @return an effect producing all outcomes in the order of {@code effects}
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<List<Exit<T>>> allExits(final Collection<? extends Effect<? extends T>> effects) {
        final List<Effect<? extends T>> copy = List.copyOf(effects);
        if (copy.isEmpty()) return succeed(List.of());
        return new Op.Async<>("a group of effects", (parent, resume) ->
                new Group.Exits<T>(parent, resume, copy.size(), Integer.MAX_VALUE, copy::get).start());
    }

    /**
     * Creates an effect that runs several effects at the same time and ends like the first one that ends, whether it
     * succeeds or fails. The others are interrupted. A value that one of them still produces is dropped, so acquire
     * resources with {@link #acquireUseRelease}.
     *
     * @param effects the effects to run, at least one
     * @param <T>     the type of the value
     * @return an effect ending like the fastest of {@code effects}
     */
    @SafeVarargs
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> race(final Effect<? extends T>... effects) {
        final List<Effect<? extends T>> copy = List.of(effects);
        if (copy.isEmpty()) throw new IllegalArgumentException("There must be at least one effect");
        return new Op.Async<>("a race", (parent, resume) -> new Group.First<T>(parent, resume, copy.size(), copy::get).start());
    }

    /**
     * Creates an effect that runs several effects at the same time and produces the first value. The others are
     * interrupted. It only fails if all of them fail, with the first problem; the others are suppressed exceptions of it.
     *
     * @param effects the effects to run, at least one
     * @param <T>     the type of the value
     * @return an effect producing the first value
     */
    @SafeVarargs
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<T> firstSuccessOf(final Effect<? extends T>... effects) {
        final List<Effect<? extends T>> copy = List.of(effects);
        if (copy.isEmpty()) throw new IllegalArgumentException("There must be at least one effect");
        return new Op.Async<>("a race", (parent, resume) -> new Group.FirstSuccess<T>(parent, resume, copy.size(), copy::get).start());
    }

    /**
     * Creates an effect that runs three effects, like {@link #all(Collection)}, and combines their values.
     *
     * @param first    the first effect
     * @param second   the second effect
     * @param third    the third effect
     * @param combiner combines the values
     * @param <A>      the type of the first value
     * @param <B>      the type of the second value
     * @param <C>      the type of the third value
     * @param <R>      the type of the combined value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _, _, _ -> new", pure = true)
    @SuppressWarnings("unchecked")
    public static <A extends @Nullable Object, B extends @Nullable Object, C extends @Nullable Object, R extends @Nullable Object> Effect<R> zip(
            final Effect<? extends A> first, final Effect<? extends B> second, final Effect<? extends C> third,
            final Function3<? super A, ? super B, ? super C, ? extends R> combiner
    ) {
        Objects.requireNonNull(combiner, "combiner");
        return Effect.<@Nullable Object>all(first, second, third)
                .map(values -> combiner.apply((A) values.getFirst(), (B) values.get(1), (C) values.get(2)));
    }

    /**
     * Creates an effect that runs four effects, like {@link #all(Collection)}, and combines their values.
     *
     * @param first    the first effect
     * @param second   the second effect
     * @param third    the third effect
     * @param fourth   the fourth effect
     * @param combiner combines the values
     * @param <A>      the type of the first value
     * @param <B>      the type of the second value
     * @param <C>      the type of the third value
     * @param <D>      the type of the fourth value
     * @param <R>      the type of the combined value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _, _, _, _ -> new", pure = true)
    @SuppressWarnings("unchecked")
    public static <A extends @Nullable Object, B extends @Nullable Object, C extends @Nullable Object, D extends @Nullable Object, R extends @Nullable Object> Effect<R> zip(
            final Effect<? extends A> first, final Effect<? extends B> second, final Effect<? extends C> third, final Effect<? extends D> fourth,
            final Function4<? super A, ? super B, ? super C, ? super D, ? extends R> combiner
    ) {
        Objects.requireNonNull(combiner, "combiner");
        return Effect.<@Nullable Object>all(first, second, third, fourth)
                .map(values -> combiner.apply((A) values.getFirst(), (B) values.get(1), (C) values.get(2), (D) values.get(3)));
    }

    /**
     * Creates an effect that runs several effects and collects their values in order, like {@link #all(Collection)}.
     *
     * @param effects the effects to run
     * @param <T>     the type of the values
     * @return an effect producing all values in the order of {@code effects}
     */
    @SafeVarargs
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public static <T extends @Nullable Object> Effect<List<T>> all(final Effect<? extends T>... effects) {
        return all(Arrays.asList(effects));
    }

    /**
     * Transforms the value, where the effect currently runs.
     *
     * @param mapper the transformation
     * @param <R>    the type of the new value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final <R extends @Nullable Object> Effect<R> map(final Function<? super T, ? extends R> mapper) {
        return Op.map(this, mapper);
    }

    /**
     * Continues with the effect a function makes from the value.
     *
     * @param mapper makes the next effect
     * @param <R>    the type of the new value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final <R extends @Nullable Object> Effect<R> flatMap(final Function<? super T, ? extends Effect<? extends R>> mapper) {
        return Op.flatMap(this, mapper);
    }

    /**
     * Continues with another effect, discarding the value.
     *
     * @param next the effect to run afterwards
     * @param <R>  the type of the new value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final <R extends @Nullable Object> Effect<R> andThen(final Effect<? extends R> next) {
        Objects.requireNonNull(next, "next");
        return new Op.Then<>(this, next);
    }

    /**
     * Passes the value to an action and keeps it.
     *
     * @param action the action
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> tap(final Consumer<? super T> action) {
        Objects.requireNonNull(action, "action");
        return map(value -> {
            action.accept(value);
            return value;
        });
    }

    /**
     * Passes the throwable of a failure to an action, for example to log it, and keeps failing. Interruptions are
     * not passed.
     *
     * @param action the action
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> tapError(final Consumer<? super Throwable> action) {
        Objects.requireNonNull(action, "action");
        return new Op.Fold<>(this, cause -> {
            action.accept(cause.error());
            return new Op.Fail<>(cause);
        }, null, Op.Catch.CAUSES);
    }

    /**
     * Passes the cause of a failure to an action and keeps failing, like {@link #tapError(Consumer)}.
     *
     * @param action the action
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> tapCause(final Consumer<? super Cause> action) {
        Objects.requireNonNull(action, "action");
        return new Op.Fold<>(this, cause -> {
            action.accept(cause);
            return new Op.Fail<>(cause);
        }, null, Op.Catch.CAUSES);
    }

    /**
     * Fails if the value does not match.
     *
     * @param condition whether the value is fine
     * @param error     makes the problem from a value that does not match
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public final Effect<T> filterOrFail(final Predicate<? super T> condition, final Function<? super T, ? extends Throwable> error) {
        Objects.requireNonNull(condition, "condition");
        Objects.requireNonNull(error, "error");
        return flatMap(value -> condition.test(value) ? succeed(value) : fail(error.apply(value)));
    }

    /**
     * Runs this effect in a context. Later steps stay there unless they choose another.
     *
     * @param context where to run
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> on(final Context context) {
        return on(new Op.Shift(Objects.requireNonNull(context, "context")));
    }

    private Effect<T> on(final Op.Shift shift) {
        return new Op.Then<>(shift, this);
    }

    /**
     * Transforms the value on the main thread.
     *
     * @param mapper the transformation
     * @param <R>    the type of the new value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final <R extends @Nullable Object> Effect<R> thenSync(final Function<? super T, ? extends R> mapper) {
        return thenOn(Op.Shift.SYNC, mapper);
    }

    /**
     * Transforms the value on an async worker thread.
     *
     * @param mapper the transformation
     * @param <R>    the type of the new value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final <R extends @Nullable Object> Effect<R> thenAsync(final Function<? super T, ? extends R> mapper) {
        return thenOn(Op.Shift.ASYNC, mapper);
    }

    /**
     * Transforms the value in a context.
     *
     * @param context where to transform it
     * @param mapper  the transformation
     * @param <R>     the type of the new value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public final <R extends @Nullable Object> Effect<R> thenOn(final Context context, final Function<? super T, ? extends R> mapper) {
        return thenOn(new Op.Shift(Objects.requireNonNull(context, "context")), mapper);
    }

    private <R extends @Nullable Object> Effect<R> thenOn(final Op.Shift shift, final Function<? super T, ? extends R> mapper) {
        return Op.map(new Op.ShiftAfter<>(this, shift), mapper);
    }

    /**
     * Runs this effect and another, like {@link #all(Collection)}, and combines their values.
     *
     * @param other    the other effect
     * @param combiner combines both values
     * @param <U>      the type of the other value
     * @param <R>      the type of the combined value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    @SuppressWarnings("unchecked")
    public final <U extends @Nullable Object, R extends @Nullable Object> Effect<R> zip(
            final Effect<? extends U> other, final BiFunction<? super T, ? super U, ? extends R> combiner
    ) {
        Objects.requireNonNull(other, "other");
        Objects.requireNonNull(combiner, "combiner");
        return Effect.<@Nullable Object>all(this, other).map(values -> combiner.apply((T) values.getFirst(), (U) values.get(1)));
    }

    /**
     * Replaces any failure, except an interruption, with a value. Unexpected problems are replaced too, except
     * {@linkplain Cause#isFatal() fatal errors}, which none of the recovery operators handle but {@link #catchCause}.
     *
     * @param handler makes the value from the throwable
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> recover(final Function<? super Throwable, ? extends T> handler) {
        Objects.requireNonNull(handler, "handler");
        return catchAll(error -> succeed(handler.apply(error)));
    }

    /**
     * Replaces failures whose throwable is an instance of a type with a value; other failures stay.
     *
     * @param type    the type of throwable to recover from
     * @param handler makes the value from the throwable
     * @param <E>     the type of throwable
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public final <E extends Throwable> Effect<T> recover(final Class<E> type, final Function<? super E, ? extends T> handler) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(handler, "handler");
        return new Op.Fold<>(this, cause -> type.isInstance(cause.error())
                ? succeed(handler.apply(type.cast(cause.error())))
                : new Op.Fail<>(cause), null, Op.Catch.RECOVERABLE);
    }

    /**
     * Continues with another effect after any failure except an interruption.
     *
     * @param handler makes the effect to continue with from the throwable
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> catchAll(final Function<? super Throwable, ? extends Effect<? extends T>> handler) {
        Objects.requireNonNull(handler, "handler");
        return new Op.Fold<>(this, cause -> handler.apply(cause.error()), null, Op.Catch.RECOVERABLE);
    }

    /**
     * Continues with another effect after any failure except an interruption, like {@link #catchAll}, but knowing the
     * cause. It also handles {@linkplain Cause#isFatal() fatal errors}. To only handle expected problems:
     * <pre>{@code
     * effect.catchCause(cause -> cause.kind() == Cause.Kind.DEFECT ? Effect.failCause(cause) : fallback)
     * }</pre>
     *
     * @param handler makes the effect to continue with from the cause
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> catchCause(final Function<? super Cause, ? extends Effect<? extends T>> handler) {
        Objects.requireNonNull(handler, "handler");
        return new Op.Fold<>(this, handler::apply, null, Op.Catch.CAUSES);
    }

    /**
     * Runs another effect after any failure except an interruption.
     *
     * @param fallback the effect to run instead
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> orElse(final Effect<? extends T> fallback) {
        Objects.requireNonNull(fallback, "fallback");
        return catchAll(ignored -> fallback);
    }

    /**
     * Replaces the throwable of a failure, keeping its {@link Cause.Kind kind}. Interruptions stay as they are.
     *
     * @param mapper makes the new throwable
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> mapError(final Function<? super Throwable, ? extends Throwable> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return new Op.Fold<>(this, cause -> new Op.Fail<>(cause.withError(
                Objects.requireNonNull(mapper.apply(cause.error()), "The mapper returned null"))), null, Op.Catch.RECOVERABLE);
    }

    /**
     * Fails with {@link Cause.Kind#TIMEOUT} if this effect does not finish in time. On timeout this effect is
     * interrupted: a step that already started finishes, but none after it runs. If that step still produces a value, it
     * is dropped, so acquire resources with {@link #acquireUseRelease} inside of the limited effect. If it fails, the
     * failure goes to the {@link Reporter}.
     *
     * @param limit how long the effect may take
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> timeout(final Duration limit) {
        Objects.requireNonNull(limit, "limit");
        return new Op.Async<>("an effect with a limit", (parent, resume) -> {
            final var name = this instanceof final Op.Named<?> named ? named.name : parent.name();
            return Limit.start(this, limit, parent, resume, () -> Exit.failure(Cause.timeout(limit, name)));
        });
    }

    /**
     * Continues with another effect if this effect does not finish in time, like {@link #timeout(Duration)}. Unlike with
     * {@link #orElse}, other failures stay, also timeouts inside of this effect.
     *
     * @param limit    how long this effect may take
     * @param fallback the effect to run instead
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public final Effect<T> timeoutTo(final Duration limit, final Effect<? extends T> fallback) {
        Objects.requireNonNull(limit, "limit");
        Objects.requireNonNull(fallback, "fallback");
        final Effect<Effect<? extends T>> limited = new Op.Async<>("an effect with a limit", (parent, resume) ->
                Limit.start(this.<Effect<? extends T>>map(Effect::succeed), limit, parent, resume, () -> Exit.success(fallback)));
        return limited.flatMap(Function.identity());
    }

    /**
     * Runs this effect again after a failure, up to {@code times} more times. Interruptions are not retried.
     *
     * @param times how often to retry at most
     * @return the retrying effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> retry(final int times) {
        return retry(times, Duration.ZERO);
    }

    /**
     * Runs this effect again after a failure, up to {@code times} more times, waiting between attempts.
     * Interruptions are not retried.
     *
     * @param times how often to retry at most
     * @param delay how long to wait before each retry
     * @return the retrying effect
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public final Effect<T> retry(final int times, final Duration delay) {
        return retry(Schedule.spaced(delay).times(times));
    }

    /**
     * Runs this effect again after a failure, as long as a schedule allows. Interruptions and
     * {@linkplain Cause#isFatal() fatal errors} are not retried.
     *
     * @param schedule when to run the effect again
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> retry(final Schedule schedule) {
        return retry(schedule, cause -> true);
    }

    /**
     * Runs this effect again after certain failures, as long as a schedule allows. Interruptions and
     * {@linkplain Cause#isFatal() fatal errors} are not retried.
     *
     * @param schedule  when to run the effect again
     * @param condition whether a failure is worth another attempt
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public final Effect<T> retry(final Schedule schedule, final Predicate<? super Cause> condition) {
        Objects.requireNonNull(schedule, "schedule");
        Objects.requireNonNull(condition, "condition");
        return new Op.Inspect<>(fiber -> {
            final var clock = fiber.runtime.clock();
            return attempt(schedule, condition, clock, 0, schedule.isTimed() ? clock.nanoTime() : 0);
        });
    }

    private Effect<T> attempt(final Schedule schedule, final Predicate<? super Cause> condition, final Clock clock, final int run, final long start) {
        return new Op.Fold<>(this, cause -> {
            if (!condition.test(cause)) return new Op.Fail<>(cause);
            final var wait = schedule.next(run, schedule.isTimed() ? clock.nanoTime() - start : 0);
            return wait < 0 ? new Op.Fail<>(cause) : after(wait, attempt(schedule, condition, clock, run + 1, start));
        }, null, Op.Catch.RECOVERABLE);
    }

    /**
     * Runs this effect and then runs it again as long as a schedule allows. A failure ends it.
     *
     * @param schedule when to run the effect again
     * @return a new effect that produces the value of the last run
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> repeat(final Schedule schedule) {
        Objects.requireNonNull(schedule, "schedule");
        return new Op.Inspect<>(fiber -> {
            final var clock = fiber.runtime.clock();
            return again(schedule, clock, 0, schedule.isTimed() ? clock.nanoTime() : 0);
        });
    }

    private Effect<T> again(final Schedule schedule, final Clock clock, final int run, final long start) {
        return flatMap(value -> {
            final var wait = schedule.next(run, schedule.isTimed() ? clock.nanoTime() - start : 0);
            return wait < 0 ? succeed(value) : after(wait, again(schedule, clock, run + 1, start));
        });
    }

    private static <T extends @Nullable Object> Effect<T> after(final long nanos, final Effect<T> effect) {
        return nanos == 0 ? effect : sleep(Duration.ofNanos(nanos)).andThen(effect);
    }

    /**
     * Runs this effect again until it produces a value that matches, waiting between the runs. A failure ends it.
     * Combine it with {@link #timeout(Duration)}, there is no limit otherwise.
     *
     * @param condition whether the value is the one waited for
     * @param interval  how long to wait before each further run
     * @return a new effect that produces the matching value
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public final Effect<T> repeatUntil(final Predicate<? super T> condition, final Duration interval) {
        Objects.requireNonNull(condition, "condition");
        Objects.requireNonNull(interval, "interval");
        return flatMap(value -> condition.test(value)
                ? succeed(value)
                : sleep(interval).andThen(repeatUntil(condition, interval)));
    }

    /**
     * Waits before running this effect.
     *
     * @param duration how long to wait
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> delay(final Duration duration) {
        return sleep(duration).andThen(this);
    }

    /**
     * Performs an action after this effect, whether it succeeds, fails or is interrupted. The action cannot be
     * interrupted. If it fails, a successful effect fails with its problem; a failed effect keeps its own problem
     * and gets the action's as suppressed exception.
     *
     * @param finalizer the action
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> ensuring(final Action finalizer) {
        return ensuring(run(finalizer));
    }

    /**
     * Runs another effect after this effect, whether it succeeds, fails or is interrupted, like
     * {@link #ensuring(Action)}.
     *
     * @param finalizer the effect to run
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> ensuring(final Effect<?> finalizer) {
        Objects.requireNonNull(finalizer, "finalizer");
        final var protectedFinalizer = new Op.Uninterruptible<>(finalizer);
        return new Op.Fold<>(this,
                cause -> new Op.Uninterruptible<>(new Op.Fold<>(protectedFinalizer, problem -> {
                    if (problem.error() != cause.error()) cause.error().addSuppressed(problem.error());
                    return new Op.Fail<>(cause);
                }, ignored -> new Op.Fail<>(cause), Op.Catch.EVERYTHING)),
                value -> new Op.Uninterruptible<>(new Op.Fold<>(protectedFinalizer, Op.Fail::new, ignored -> succeed(value), Op.Catch.EVERYTHING)),
                Op.Catch.EVERYTHING);
    }

    /**
     * Performs an action if this effect is interrupted, which cannot be interrupted itself. If it fails, its problem is
     * a suppressed exception of the interruption.
     *
     * @param action the action
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> onInterrupt(final Action action) {
        Objects.requireNonNull(action, "action");
        return new Op.Fold<>(this, cause -> cause.kind() == Cause.Kind.INTERRUPTION
                ? Effect.<T>failCause(cause).ensuring(action)
                : new Op.Fail<>(cause), null, Op.Catch.EVERYTHING);
    }

    /**
     * Names this effect, so that it can be recognized in timeouts, in reports of failures nobody handled and in
     * {@link EffectRuntime#effects()}.
     *
     * @param name the name, such as {@code "load profile"}
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> named(final String name) {
        return new Op.Named<>(this, name);
    }

    /**
     * Shares this effect: it runs when the value is first needed, everyone who needs it meanwhile waits for the same
     * run, and later the value is there right away. A failure is not kept; the next one who needs the value runs the
     * effect again.
     * <p>
     * Keep the returned effect, for example in a field, because each call of this method makes a cache of its own.
     * Interrupting an effect that waits does not stop the shared run.
     *
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "-> new", pure = true)
    public final Effect<T> cached() {
        return new Op.Async<>("a shared value", new Cached<>(this, Long.MAX_VALUE));
    }

    /**
     * Shares this effect like {@link #cached()} and runs it again once the value is too old.
     *
     * @param lifetime how long the value is kept
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public final Effect<T> cached(final Duration lifetime) {
        return new Op.Async<>("a shared value", new Cached<>(this, Timer.saturatedNanos(lifetime)));
    }

    /**
     * Protects this effect from interruption: once it has started, an interruption, for example by a timeout or a
     * closing runtime, takes effect after it has ended. Use it for steps that must not be separated, such as
     * taking money from one account and adding it to another, and keep it short: closing the runtime waits for it, but
     * only for a few seconds.
     * <p>
     * An interruption inside of it can only come from something it waits for, such as a cancelled future, so
     * {@link #catchAll} and {@link #exit} handle it like any other failure.
     *
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "-> new", pure = true)
    public final Effect<T> uninterruptible() {
        return new Op.Uninterruptible<>(this);
    }

    /**
     * Produces how this effect ended as a value, so that failures can be inspected without handling exceptions.
     * Interruptions are not turned into values: an interrupted effect stays interrupted.
     *
     * @return a new effect that only fails when interrupted
     */
    @CheckReturnValue
    @Contract(value = "-> new", pure = true)
    public final Effect<Exit<T>> exit() {
        return new Op.Fold<>(this, cause -> succeed(Exit.failure(cause)), value -> succeed(Exit.success(value)), Op.Catch.CAUSES);
    }

    /**
     * Starts running this effect on the {@link EffectRuntime#current() current runtime} and returns a handle to it.
     * The effect runs on the calling thread until its first context switch or wait.
     * <p>
     * A failure is reported if the handle becomes unreachable without anyone having observed the outcome.
     *
     * @return a handle to the run
     */
    public final Handle<T> runAsync() {
        return runAsync(EffectRuntime.current());
    }

    /**
     * Starts running this effect like {@link #runAsync()}, on a runtime of your choice.
     *
     * @param runtime the runtime, which does not have to be installed
     * @return a handle to the run
     */
    public final Handle<T> runAsync(final EffectRuntime runtime) {
        final var fiber = Fiber.root(this, runtime, Fiber.Mode.HANDLE, null);
        fiber.start();
        return new FiberHandle<>(fiber);
    }

    /**
     * Starts running this effect without keeping track of it. Use this when nobody needs the value: a failure is
     * always reported to the runtime's {@link Reporter}.
     */
    public final void fork() {
        fork(EffectRuntime.current());
    }

    /**
     * Starts running this effect like {@link #fork()}, on a runtime of your choice.
     *
     * @param runtime the runtime, which does not have to be installed
     */
    public final void fork(final EffectRuntime runtime) {
        Fiber.root(this, runtime, Fiber.Mode.FORK, null).start();
    }

    /**
     * Runs this effect and blocks the calling thread until it ends, at most for {@code timeout}. Meant for
     * synchronous legacy APIs that cannot return an effect or a future.
     * <p>
     * If a step needs the context the calling thread is in, the calling thread runs it while it waits, so waiting on
     * the main thread for an effect that comes back to the main thread does not deadlock. On timeout or when the
     * calling thread is interrupted, the effect is interrupted too.
     *
     * @param timeout how long to wait at most
     * @return the value
     * @throws EffectException if the effect failed, timed out ({@link Cause.Kind#TIMEOUT}), or the calling thread was
     *                         interrupted ({@link Cause.Kind#INTERRUPTION}, with the interrupt flag restored)
     */
    public final T await(final Duration timeout) throws EffectException {
        return await(EffectRuntime.current(), timeout);
    }

    /**
     * Runs this effect like {@link #await(Duration)}, on a runtime of your choice.
     *
     * @param runtime the runtime, which does not have to be installed
     * @param timeout how long to wait at most
     * @return the value
     * @throws EffectException if there is no value, see {@link #await(Duration)}
     */
    public final T await(final EffectRuntime runtime, final Duration timeout) throws EffectException {
        Objects.requireNonNull(timeout, "timeout");
        if (this instanceof final Op.Succeed<T> succeed && !runtime.isClosed()) return succeed.value;
        if (this instanceof final Op.Call<T> call && !runtime.isClosed()) return Effects.call(call);
        final var deadline = System.nanoTime() + Timer.saturatedNanos(timeout);
        final var awaiter = new Awaiter();
        final var fiber = new Fiber<>(this, runtime, Fiber.Mode.CHILD, null, awaiter);
        fiber.startDirectly();
        final var exit = fiber.exitNow();
        if (exit == null) return Effects.await(fiber, awaiter, deadline, timeout, true);
        fiber.detach(awaiter);
        awaiter.close();
        return exit.getOrThrow();
    }

    /**
     * Starts running this effect and returns a future completed with its outcome, for APIs that still use futures.
     * Cancelling the future interrupts the effect.
     *
     * @return a new future
     */
    public final CompletableFuture<T> toFuture() {
        return toFuture(EffectRuntime.current());
    }

    /**
     * Starts running this effect like {@link #toFuture()}, on a runtime of your choice.
     *
     * @param runtime the runtime, which does not have to be installed
     * @return a new future
     */
    public final CompletableFuture<T> toFuture(final EffectRuntime runtime) {
        final var fiber = Fiber.root(this, runtime, Fiber.Mode.CHILD, null);
        final var future = Effects.toFuture(fiber);
        fiber.start();
        return future;
    }
}
