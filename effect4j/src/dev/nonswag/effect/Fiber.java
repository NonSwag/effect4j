package dev.nonswag.effect;

import org.jspecify.annotations.Nullable;

import java.lang.ref.Cleaner;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * One run of an effect: interprets the operations of {@link Op} with an explicit stack, so chains of any length run
 * without growing the thread's stack, and hops between {@link Context contexts}.
 * <p>
 * Exactly one thread owns a running fiber. Ownership moves between threads only through compare-and-set on
 * {@link #state}: a fiber that waits is parked in a {@link Suspension}, and whoever resumes it first (the callback,
 * the context's task, or an interruption) takes it over; everyone later is ignored. Before the start, the state is the
 * effect to run.
 *
 * @param <T> the type of the value
 */
final class Fiber<T extends @Nullable Object> implements Runnable {
    private static final Object RUNNING = new Object();
    private static final Object DONE = new Object();
    /**
     * Threads or fibers wait for this fiber.
     */
    private static final byte FOLLOWED = 1;
    /**
     * This fiber holds something that others may wait for, see {@link Line}.
     */
    private static final byte HOLDS = 2;
    private static final Object RESTORE = new Object();
    private static final Object MASK = new Object();
    private static final String CLOSED = "The effect runtime is closed";
    private static final Exit<@Nullable Void> ARRIVED = Exit.success(null);
    private static final @Nullable Object[] EMPTY = {};
    @SuppressWarnings("rawtypes")
    private static final AtomicReferenceFieldUpdater<Fiber, Object> STATE =
            AtomicReferenceFieldUpdater.newUpdater(Fiber.class, Object.class, "state");

    /**
     * Who looks at the outcome of a fiber, which decides whether an unobserved failure is reported.
     */
    enum Mode {
        /**
         * Fire and forget: a failure is reported unless an observer is registered by then.
         */
        FORK,
        /**
         * Started for a {@link Handle}: a failure is reported once the handle is unreachable without being observed.
         */
        HANDLE,
        /**
         * Started by another fiber or an await, which always observes it.
         */
        CHILD
    }

    final EffectRuntime runtime;
    private final boolean forked;
    private final boolean handled;
    private volatile Object state;
    private @Nullable Object[] stack = EMPTY;
    private int depth;

    private @Nullable Context context;
    private int uninterruptibleDepth;
    private volatile boolean uninterruptible;
    private final boolean shielded;
    private boolean interruptDelivered;
    private boolean stepInterrupted;
    private volatile @Nullable String interruptReason;
    volatile @Nullable Awaiter awaiter;
    private final @Nullable Fiber<?> parent;
    private @Nullable Thread interruptibleThread;
    private @Nullable String name;
    private @Nullable String failedName;
    private long registeredAt;
    FiberLocal.@Nullable Values locals;

    private @Nullable Exit<T> exit;
    /**
     * Nothing, one {@link Consumer}, or an {@link ArrayList} of them.
     */
    private @Nullable Object observers;
    /**
     * {@link #FOLLOWED} and {@link #HOLDS}, together in one byte to keep fibers small.
     */
    private volatile byte links;
    private boolean registered;
    private boolean direct;
    private boolean observed;
    private boolean abandoned;
    private boolean reported;
    private Cleaner.@Nullable Cleanable watch;

    Fiber(final Effect<T> start, final EffectRuntime runtime, final Mode mode, @Nullable final Context context, @Nullable final Awaiter awaiter) {
        this(start, runtime, mode, context, awaiter, null);
    }

    private Fiber(
            final Effect<T> start, final EffectRuntime runtime, final Mode mode, @Nullable final Context context,
            @Nullable final Awaiter awaiter, @Nullable final Fiber<?> parent
    ) {
        this.parent = parent;
        this.shielded = parent != null && parent.isProtected();
        this.state = Objects.requireNonNull(start, "start");
        this.runtime = runtime;
        this.forked = mode == Mode.FORK;
        this.handled = mode == Mode.HANDLE;
        this.context = context;
        this.awaiter = awaiter;
        this.name = parent != null ? parent.name : null;
        this.locals = parent != null ? parent.locals : FiberLocal.values();
    }

    /**
     * Creates a fiber that starts in the context the calling thread is in, if the runtime knows it.
     */
    static <T extends @Nullable Object> Fiber<T> root(final Effect<T> effect, final EffectRuntime runtime, final Mode mode, @Nullable final Awaiter awaiter) {
        return new Fiber<>(effect, runtime, mode, runtime.contextOfCurrentThread(), awaiter);
    }

    /**
     * Creates a fiber that runs part of this fiber's work and continues where this fiber currently is.
     */
    <S extends @Nullable Object> Fiber<S> child(final Effect<S> effect) {
        return new Fiber<>(effect, runtime, Mode.CHILD, context, awaiter, this);
    }

    /**
     * Makes an effect start in the context this fiber is in, for children started by another thread.
     */
    <S extends @Nullable Object> Effect<S> returning(final Effect<S> effect) {
        final var here = context;
        return Op.flatMap(here != null ? new Op.Shift(here) : Op.Shift.ASYNC, ignored -> effect);
    }

    /**
     * Returns whether the fiber belongs to an uninterruptible region of a parent. Closing the runtime does not
     * interrupt it, but the parent still can, for example when a timeout inside the region ends.
     */
    boolean isShielded() {
        return shielded;
    }

    /**
     * Returns whether the fiber has to continue although the runtime is closed.
     */
    boolean isProtected() {
        return shielded || uninterruptible;
    }

    /**
     * Runs the fiber on the calling thread until it completes or first waits.
     */
    void start() {
        final var effect = takeStart();
        registeredAt = runtime.clock().nanoTime();
        registered = runtime.register(this);
        if (registered) run(effect);
        else reject();
    }

    /**
     * Runs the fiber like {@link #start()} for a caller that waits for it. The runtime only gets to know the fiber once
     * it waits for something or must not be interrupted, and only then looks up the current context, because most awaited effects do neither and end right here.
     */
    void startDirectly() {
        final var effect = takeStart();
        direct = !runtime.isClosed();
        if (direct) run(effect);
        else reject();
    }

    private Effect<?> takeStart() {
        if (state instanceof final Effect<?> effect && STATE.compareAndSet(this, effect, RUNNING)) return effect;
        throw new IllegalStateException("Fiber already started");
    }

    private void reject() {
        interruptDelivered = true;
        complete(Exit.failure(Cause.interruption(CLOSED)));
    }

    /**
     * Makes a fiber that was {@link #startDirectly() started directly} known to the runtime.
     */
    private void register() {
        direct = false;
        if (context == null) context = runtime.contextOfCurrentThread();
        registeredAt = runtime.clock().nanoTime();
        registered = runtime.register(this);
        if (!registered) interruptByClosing();
    }

    private void interruptByClosing() {
        direct = false;
        interruptReason = CLOSED;
    }

    /**
     * Returns whether the fiber has to stop before its next step.
     */
    private boolean isInterrupted() {
        if (direct && runtime.isClosed()) interruptByClosing();
        return interruptReason != null && !interruptDelivered && !uninterruptible;
    }

    /**
     * Returns the outcome if the fiber is done, without observing it.
     */
    @Nullable
    Exit<T> exitNow() {
        synchronized (this) {
            return exit;
        }
    }

    /**
     * Registers a callback for the outcome, which counts as observing it. Runs the callback at once if the fiber
     * is already done.
     */
    void observe(final Consumer<? super Exit<T>> observer) {
        final Exit<T> done;
        final Cleaner.Cleanable watched;
        synchronized (this) {
            observed = true;
            watched = unwatch();
            done = exit;
            if (done == null) addObserver(observer);
        }
        if (watched != null) watched.clean();
        if (done != null) notify(observer, done);
    }

    /**
     * Registers a callback for the end of the fiber, which does not count as observing the outcome.
     */
    void onDone(final Consumer<? super Exit<T>> callback) {
        final Exit<T> done;
        synchronized (this) {
            done = exit;
            if (done == null) addObserver(callback);
        }
        if (done != null) notify(callback, done);
    }

    @SuppressWarnings("unchecked")
    private void addObserver(final Consumer<? super Exit<T>> observer) {
        if (observers == null) {
            observers = observer;
        } else if (observers instanceof final ArrayList<?> several) {
            ((ArrayList<Object>) several).add(observer);
        } else {
            final var several = new ArrayList<>(4);
            several.add(observers);
            several.add(observer);
            observers = several;
        }
        if ((observer instanceof Awaiter && observer != awaiter) || waiterOf(observer) != null) links |= FOLLOWED;
        else if (observer instanceof Line) links |= HOLDS;
    }

    /**
     * Connects the fiber to those that wait until it lets go of something.
     */
    void hold(final Line line) {
        synchronized (this) {
            if (exit == null) addObserver(line);
        }
    }

    /**
     * Undoes {@link #hold(Line)} once.
     */
    void release(final Line line) {
        synchronized (this) {
            removeObserver(line);
        }
    }

    private void removeObserver(final Object observer) {
        if (observers == observer) observers = null;
        else if (observers instanceof final ArrayList<?> several) several.remove(observer);
    }

    /**
     * Removes a thread that stopped waiting.
     */
    void forget(final Awaiter waiting) {
        synchronized (this) {
            removeObserver(waiting);
        }
    }

    /**
     * Returns the {@link Awaiter}, {@link Suspension} and {@link Line} objects among the observers.
     */
    private synchronized List<Object> followers() {
        final var followers = new ArrayList<>();
        final List<?> all = observers instanceof final ArrayList<?> several ? several : observers != null ? List.of(observers) : List.of();
        for (final var observer : all) {
            if (observer instanceof Awaiter || observer instanceof Line) followers.add(observer);
            else if (waiterOf(observer) instanceof final Suspension suspension) followers.add(suspension);
        }
        return followers;
    }

    private static @Nullable Suspension waiterOf(final Object observer) {
        if (observer instanceof final Suspension suspension) return suspension;
        return observer instanceof ExitFollower(final var suspension) ? suspension : null;
    }

    /**
     * Marks the outcome as observed without registering a callback, for example by cancelling.
     */
    void markObserved() {
        final Cleaner.Cleanable watched;
        synchronized (this) {
            observed = true;
            watched = unwatch();
        }
        if (watched != null) watched.clean();
    }

    /**
     * Returns whether the fiber may still have a failure nobody looked at, or already has one.
     */
    boolean canFailUnobserved() {
        synchronized (this) {
            return !observed && (exit == null || !exit.isSuccess());
        }
    }

    /**
     * Keeps what notices that the {@link Handle} became unreachable, to end it as soon as it is not needed anymore.
     */
    void watch(final Cleaner.Cleanable cleanable) {
        synchronized (this) {
            if (exit == null || !exit.isSuccess()) {
                watch = cleanable;
                return;
            }
        }
        cleanable.clean();
    }

    private Cleaner.@Nullable Cleanable unwatch() {
        final var watched = watch;
        watch = null;
        return watched;
    }

    /**
     * Hands a continuation to a blocked thread that waits for this fiber, see {@link #visitAwaiters}.
     *
     * @return {@code false} if no thread takes it, in which case the caller dispatches it normally
     */
    private boolean offer(final Context target, final Suspension suspension) {
        return visitAwaiters(target != runtime.async(), awaiter -> awaiter.offer(target, suspension, false));
    }

    /**
     * Visits the threads that are blocked until this fiber ends: those that await it, those that await the parent it
     * works for, and those that await another fiber that waits for one of these.
     *
     * @param lines   whether to include fibers that wait for a lock one of these holds. Steps for the async context do
     *                without, because a long line would be searched for every step although other workers are free
     * @param visitor returns whether to stop
     * @return whether the visitor stopped
     */
    private boolean visitAwaiters(final boolean lines, final Predicate<Awaiter> visitor) {
        Set<Fiber<?>> visited = null;
        ArrayDeque<Fiber<?>> remaining = null;
        Fiber<?> fiber = this;
        while (fiber != null) {
            final var waiting = fiber.awaiter;
            if (waiting != null && visitor.test(waiting)) return true;
            if ((fiber.links & (lines ? FOLLOWED | HOLDS : FOLLOWED)) != 0) {
                if (visited == null) {
                    visited = Collections.newSetFromMap(new IdentityHashMap<>());
                    remaining = new ArrayDeque<>();
                }
                if (visited.add(fiber)) {
                    for (final var follower : fiber.followers()) {
                        if (follower instanceof final Awaiter other) {
                            if (visitor.test(other)) return true;
                        } else if (follower instanceof final Suspension suspension && suspension.fiber.isWaitingIn(suspension)) {
                            remaining.add(suspension.fiber);
                        } else if (lines && follower instanceof final Line line) {
                            for (final var next : line.waiting())
                                if (next.fiber.isWaitingIn(next)) remaining.add(next.fiber);
                        }
                    }
                } else {
                    fiber = remaining.poll();
                    continue;
                }
            }
            fiber = fiber.parent != null || remaining == null ? fiber.parent : remaining.poll();
        }
        return false;
    }

    /**
     * Lets the threads that are blocked until this fiber ends look for steps that are queued for them already. Called
     * after a thread or another fiber started to wait for this fiber, or this fiber for a lock.
     *
     * @param where the runtime of the fibers that may have such steps
     */
    void offerQueued(final EffectRuntime where) {
        if (exitNow() != null) return;
        visitAwaiters(true, awaiter -> {
            awaiter.lookIn(where);
            return false;
        });
    }

    /**
     * Offers the continuation of this fiber that is queued for a context to a blocked thread, if the thread is in that
     * context and waits for this fiber. Called by that thread.
     */
    void offerAgain(final Awaiter awaiter) {
        final var suspension = waitingIn(state);
        if (suspension == null || suspension.arrive == null || !awaiter.isIn(suspension.arrive)) return;
        if (visitAwaiters(suspension.arrive != runtime.async(), other -> other == awaiter))
            awaiter.offer(suspension.arrive, suspension, true);
    }

    private boolean isWaitingIn(final Suspension suspension) {
        return waitingIn(state) == suspension;
    }

    private static @Nullable Suspension waitingIn(final Object state) {
        if (state instanceof final Suspension suspension) return suspension;
        return state instanceof Suspension.Registering(final var suspension) ? suspension : null;
    }

    /**
     * Stops handing continuations to the thread that started this fiber and stopped waiting.
     */
    void detach() {
        awaiter = null;
    }

    /**
     * Called when the {@link Handle} of this fiber became unreachable. The fiber itself is the action of the cleaner to
     * save an object.
     */
    @Override
    public void run() {
        final Exit<T> done;
        synchronized (this) {
            abandoned = true;
            if (exit == null || observed || reported || exit.isSuccess()) return;
            reported = true;
            done = exit;
        }
        report(done);
    }

    /**
     * Asks the fiber to stop. It stops before its next step, or at once if it is waiting; finalizers still run.
     */
    void interrupt(final String reason) {
        if (interruptReason != null) return;
        interruptReason = reason;
        while (true) {
            final var current = state;
            if (current instanceof Suspension.Registering registering) {
                if (registering.suspension().uninterruptible) return;
                if (STATE.compareAndSet(this, current, new Ready(interruption(), true))) return;
            } else if (current instanceof Suspension suspension) {
                if (suspension.uninterruptible) return;
                if (STATE.compareAndSet(this, current, RUNNING)) {
                    cancel(suspension);
                    interruptDelivered = true;
                    proceed(suspension, interruption(), true, false);
                    return;
                }
            } else {
                interruptThread();
                return;
            }
        }
    }

    private Exit<?> interruption() {
        return Exit.failure(Cause.interruption(interruptReason));
    }

    private void cancel(final Suspension suspension) {
        final var canceler = suspension.canceler;
        if (canceler == null) return;
        try {
            canceler.run();
        } catch (final Throwable t) {
            runtime.report(Cause.defect(t), name);
        }
    }

    /**
     * Delivers the outcome a suspension waited for. Only the first delivery for a suspension counts.
     */
    void resume(final Suspension suspension, final Exit<?> outcome) {
        if (suspension.arrive != null && outcome.isSuccess() && suspension.registrant != Thread.currentThread()) {
            while (isRegistering(suspension)) Thread.onSpinWait();
        } else if (deliverWhileRegistering(suspension, outcome)) return;
        if (STATE.compareAndSet(this, suspension, RUNNING)) proceed(suspension, outcome, suspension.hop, false);
    }

    private boolean isRegistering(final Suspension suspension) {
        return state instanceof Suspension.Registering(final var registering) && registering == suspension;
    }

    private boolean deliverWhileRegistering(final Suspension suspension, final Exit<?> outcome) {
        final var current = state;
        return current instanceof Suspension.Registering(final var registering) && registering == suspension
                && STATE.compareAndSet(this, current, new Ready(outcome, false));
    }

    /**
     * Delivers an outcome like {@link #resume}, but never continues the fiber on the calling thread before this
     * returns, for waking many fibers in a row.
     */
    static void resumeLater(final Consumer<Exit<?>> resume, final Exit<?> outcome) {
        final var suspension = (Suspension) resume;
        final var fiber = suspension.fiber;
        if (fiber.deliverWhileRegistering(suspension, outcome)) return;
        if (STATE.compareAndSet(fiber, suspension, RUNNING)) fiber.proceed(suspension, outcome, true, true);
    }

    /**
     * Continues a fiber this thread has just taken over, first hopping back to the fiber's context if needed.
     */
    private void proceed(final Suspension suspension, final Exit<?> outcome, final boolean hop, final boolean later) {
        final var arrived = outcome.isSuccess() && suspension.arrive != null;
        final var input = accept(suspension, outcome);
        if (hop && !arrived) {
            final var target = context != null ? context : runtime.async();
            if (!runtime.isClosed() && (later || !target.isCurrent())) {
                final var next = new Suspension(this, null, target, false, input, uninterruptible);
                final var ready = hop(next, target);
                if (ready == null) return;
                Timer.leave(() -> run(ready));
                return;
            }
        }
        if (later) Thread.startVirtualThread(() -> run(input));
        else if (Timer.isCurrent()) Timer.leave(() -> run(input));
        else run(input);
    }

    /**
     * Turns what a suspension received into the input of the run loop, and moves the fiber into the context it
     * arrived in.
     */
    private Exit<?> accept(final Suspension suspension, final Exit<?> outcome) {
        if (outcome.isSuccess()) {
            if (suspension.arrive != null) context = suspension.arrive;
            return suspension.carry != null ? suspension.carry : outcome;
        }
        if (suspension.carry != null && !suspension.carry.isSuccess()) return suspension.carry;
        return outcome;
    }

    /**
     * Parks the fiber while a registrar starts the work it waits for.
     *
     * @return the outcome if it was delivered while registering, so the caller continues on this thread;
     * {@code null} if the fiber is parked and this thread must let go of it
     */
    private @Nullable Exit<?> suspend(final Suspension suspension, final Op.Registrar registrar) {
        register(suspension);
        try {
            suspension.canceler = registrar.register(this, suspension);
        } catch (final Throwable t) {
            resume(suspension, Exit.failure(Cause.defect(t)));
        }
        return park(suspension);
    }

    /**
     * Parks the fiber until a context runs its continuation, letting a thread awaiting this fiber run it when that
     * thread is in the context itself.
     *
     * @return like {@link #suspend}
     */
    private @Nullable Exit<?> hop(final Suspension suspension, final Context target) {
        register(suspension);
        try {
            if (runtime.isClosed() && target == runtime.async())
                EffectRuntime.dispatchAfterClose(suspension, suspension::reject);
            else if (!offer(target, suspension)) target.dispatch(suspension, suspension::reject);
        } catch (final Throwable t) {
            resume(suspension, Exit.failure(Cause.defect(t)));
        }
        return park(suspension);
    }

    private void register(final Suspension suspension) {
        if (direct) register();
        suspension.registrant = Thread.currentThread();
        state = new Suspension.Registering(suspension);
    }

    private @Nullable Exit<?> park(final Suspension suspension) {
        final var current = state;
        if (current instanceof Suspension.Registering && STATE.compareAndSet(this, current, suspension)) {
            if (interruptReason != null && !interruptDelivered && !suspension.uninterruptible) interrupt0(suspension);
            return null;
        }
        final var ready = (Ready) state;
        state = RUNNING;
        if (ready.interrupted) {
            cancel(suspension);
            interruptDelivered = true;
        }
        return accept(suspension, ready.outcome);
    }

    private void interrupt0(final Suspension suspension) {
        if (STATE.compareAndSet(this, suspension, RUNNING)) {
            cancel(suspension);
            interruptDelivered = true;
            proceed(suspension, interruption(), true, false);
        }
    }

    /**
     * Moves the fiber to a context if needed.
     *
     * @param value what the fiber continues with there
     * @return like {@link #suspend}
     */
    private @Nullable Exit<?> shift(final Op.Shift shift, final Exit<?> value) {
        final Context target;
        final boolean arrived;
        try {
            target = shift == Op.Shift.YIELD && context != null ? context : shift.resolve(runtime);
            arrived = shift == Op.Shift.YIELD ? runtime.isClosed() : target.isCurrent();
        } catch (final Throwable t) {
            return Exit.failure(Cause.defect(t));
        }
        if (runtime.isClosed() && !isProtected()) {
            if (interruptReason == null) interruptReason = CLOSED;
            interruptDelivered = true;
            return Exit.failure(Cause.interruption(CLOSED));
        }
        if (!arrived) return hop(new Suspension(this, null, target, true, value, uninterruptible), target);
        context = target;
        return value;
    }

    /**
     * Interrupts the thread if the current step allows it.
     */
    private void interruptThread() {
        synchronized (this) {
            if (interruptibleThread == null) return;
            stepInterrupted = true;
            interruptibleThread.interrupt();
        }
    }

    /**
     * Runs a step whose thread is interrupted together with the fiber.
     */
    private Exit<?> block(final Op.Blocking<?> blocking) {
        if (direct) register();
        synchronized (this) {
            if (isInterrupted()) return delivered(null);
            if (!uninterruptible) interruptibleThread = Thread.currentThread();
        }
        Exit<?> result;
        Throwable thrown = null;
        try {
            result = Exit.success(blocking.callable.call());
        } catch (final Throwable t) {
            thrown = t;
            result = Exit.failure(Cause.of(t));
        }
        synchronized (this) {
            interruptibleThread = null;
            if (!stepInterrupted) return result;
            stepInterrupted = false;
            Thread.interrupted();
        }
        return thrown instanceof Exception ? delivered(thrown) : result;
    }

    private Exit<?> delivered(@Nullable final Throwable thrown) {
        interruptDelivered = true;
        final var cause = Cause.interruption(interruptReason);
        if (thrown != null) cause.error().addSuppressed(thrown);
        return Exit.failure(cause);
    }

    /**
     * Runs the fiber on this thread until it completes or waits, with its {@link FiberLocal} values.
     *
     * @param next the effect to start with, or the {@link Exit} the fiber waited for
     */
    private void run(final Object next) {
        if (!FiberLocal.isUsed()) {
            loop(next);
            return;
        }
        final var previous = FiberLocal.values();
        FiberLocal.enter(locals);
        try {
            loop(next);
        } finally {
            FiberLocal.enter(previous);
        }
    }

    private void push(final Object frame) {
        if (depth == stack.length) stack = Arrays.copyOf(stack, Math.max(4, depth * 2));
        stack[depth++] = frame;
    }

    private @Nullable Object pop() {
        if (depth == 0) return null;
        final var frame = stack[--depth];
        stack[depth] = null;
        return frame;
    }

    private boolean handles(final Op.Fold<?> fold, final Cause cause) {
        return switch (fold.catches) {
            case EVERYTHING -> true;
            case CAUSES -> uninterruptible || cause.kind() != Cause.Kind.INTERRUPTION;
            case RECOVERABLE -> !cause.isFatal() && (uninterruptible || cause.kind() != Cause.Kind.INTERRUPTION);
        };
    }

    /**
     * Undoes what a region changed once the fiber leaves it.
     *
     * @return {@code false} if the frame does not belong to a region
     */
    private boolean leave(final Object frame, final boolean failed) {
        if (frame == RESTORE) {
            uninterruptible = --uninterruptibleDepth > 0;
        } else if (frame == MASK) {
            uninterruptibleDepth++;
            uninterruptible = true;
        } else if (frame instanceof PreviousName(final var previous)) {
            if (failed && failedName == null) failedName = name;
            name = previous;
        } else if (frame instanceof PreviousLocals(final var previous)) {
            locals = previous;
            FiberLocal.enter(previous);
        } else {
            return false;
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    private void loop(final Object next) {
        Effect<?> current = null;
        @Nullable Object value = null;
        Cause failure = null;
        if (next instanceof final Effect<?> effect) {
            current = effect;
        } else if (next instanceof Exit.Success<?> success) {
            value = success.value();
        } else {
            failure = ((Exit.Failure<?>) next).cause();
        }
        while (true) {
            if (current != null) {
                if (!(current instanceof Op.Uninterruptible<?>) && isInterrupted()) {
                    interruptDelivered = true;
                    current = null;
                    value = null;
                    failure = Cause.interruption(interruptReason);
                    continue;
                }
                if (current instanceof Op.Succeed<?> succeed) {
                    value = succeed.value;
                    failure = null;
                    current = null;
                } else if (current instanceof Op.FlatMap<?> flatMap) {
                    push(flatMap);
                    current = flatMap.source;
                } else if (current instanceof Op.Map<?> map) {
                    push(map);
                    current = map.source;
                } else if (current instanceof Op.Then<?> then) {
                    push(then);
                    current = then.first;
                } else if (current instanceof Op.ShiftAfter<?> after) {
                    push(after);
                    current = after.source;
                } else if (current instanceof Op.Call<?> call) {
                    current = null;
                    try {
                        value = call.callable.call();
                        failure = null;
                    } catch (final Throwable t) {
                        value = null;
                        failure = Cause.of(t);
                        Origin.attach(t, call.origin());
                    }
                } else if (current instanceof Op.Fold<?> fold) {
                    push(fold);
                    current = fold.source;
                } else if (current instanceof Op.Fail<?> fail) {
                    value = null;
                    failure = fail.cause;
                    current = null;
                } else if (current instanceof Op.Shift shift) {
                    current = null;
                    final var ready = shift(shift, ARRIVED);
                    if (ready == null) return;
                    value = null;
                    failure = ready instanceof Exit.Failure<?> failed ? failed.cause() : null;
                } else if (current instanceof Op.Async<?> async) {
                    current = null;
                    final var suspension = new Suspension(this, async.waitsFor, null, true, null, uninterruptible);
                    final var ready = suspend(suspension, async.registrar);
                    if (ready == null) return;
                    if (ready instanceof Exit.Success<?> success) {
                        value = success.value();
                        failure = null;
                    } else {
                        value = null;
                        failure = ((Exit.Failure<?>) ready).cause();
                    }
                } else if (current instanceof Op.Uninterruptible<?> region) {
                    if (direct) register();
                    uninterruptibleDepth++;
                    uninterruptible = true;
                    push(RESTORE);
                    current = region.source;
                } else if (current instanceof Op.Unmasked<?> region) {
                    uninterruptible = --uninterruptibleDepth > 0;
                    push(MASK);
                    current = region.source;
                } else if (current instanceof Op.Inspect<?> inspect) {
                    value = null;
                    failure = null;
                    current = null;
                    try {
                        current = Objects.requireNonNull(inspect.next.apply(this), "The supplier returned null instead of an effect");
                    } catch (final Throwable t) {
                        failure = Cause.of(t);
                    }
                } else if (current instanceof Op.Blocking<?> blocking) {
                    current = null;
                    final var result = block(blocking);
                    value = result instanceof Exit.Success<?> success ? success.value() : null;
                    failure = result instanceof Exit.Failure<?> failed ? failed.cause() : null;
                } else if (current instanceof Op.Named<?> named) {
                    push(new PreviousName(name));
                    name = named.name;
                    current = named.source;
                } else if (current instanceof Op.WithLocal<?> local) {
                    push(new PreviousLocals(locals));
                    locals = new FiberLocal.Values(local.key, local.value, locals);
                    FiberLocal.enter(locals);
                    current = local.source;
                } else {
                    failure = Cause.defect(new IllegalStateException("Unknown effect " + current.getClass().getName()));
                    current = null;
                }
            } else {
                final var frame = pop();
                if (frame == null) {
                    complete(failure == null ? Exit.success((T) value) : Exit.failure(failure));
                    return;
                }
                if (leave(frame, failure != null)) continue;
                if (failure == null && isInterrupted()) {
                    interruptDelivered = true;
                    value = null;
                    failure = Cause.interruption(interruptReason);
                }
                if (failure == null) {
                    if (frame instanceof Op.Map<?> map) {
                        try {
                            value = map.mapper.apply(value);
                        } catch (final Throwable t) {
                            value = null;
                            failure = Cause.of(t);
                            Origin.attach(t, map.origin());
                        }
                    } else if (frame instanceof Op.Then<?> then) {
                        current = then.second;
                    } else if (frame instanceof Op.FlatMap<?> flatMap) {
                        try {
                            current = Objects.requireNonNull(flatMap.next.apply(value), "A step returned null instead of an effect");
                        } catch (final Throwable t) {
                            value = null;
                            failure = Cause.of(t);
                            Origin.attach(t, flatMap.origin());
                        }
                    } else if (frame instanceof Op.ShiftAfter<?> after) {
                        final var ready = shift(after.shift, Exit.success(value));
                        if (ready == null) return;
                        value = ready instanceof Exit.Success<?> success ? success.value() : null;
                        failure = ready instanceof Exit.Failure<?> failed ? failed.cause() : null;
                    } else if (((Op.Fold<?>) frame).success != null) {
                        try {
                            current = Objects.requireNonNull(((Op.Fold<?>) frame).success.apply(value), "A step returned null instead of an effect");
                        } catch (final Throwable t) {
                            value = null;
                            failure = Cause.of(t);
                        }
                    }
                } else if (frame instanceof final Op.Fold<?> fold && handles(fold, failure)) {
                    final var cause = failure;
                    failure = null;
                    failedName = null;
                    try {
                        current = Objects.requireNonNull(fold.failure.apply(cause), "A handler returned null instead of an effect");
                    } catch (final Throwable t) {
                        failure = Cause.of(t);
                    }
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void complete(final Exit<T> outcome) {
        state = DONE;
        if (registered) runtime.unregister(this);
        final Object toNotify;
        final boolean report;
        final Cleaner.Cleanable watched;
        synchronized (this) {
            exit = outcome;
            toNotify = observers;
            observers = null;
            report = !outcome.isSuccess() && !observed && (forked || (handled && abandoned));
            if (report) reported = true;
            watched = outcome.isSuccess() ? unwatch() : null;
        }
        if (watched != null) watched.clean();
        if (toNotify instanceof final ArrayList<?> several) {
            for (final var observer : several) notify((Consumer<? super Exit<T>>) observer, outcome);
        } else if (toNotify != null) {
            notify((Consumer<? super Exit<T>>) toNotify, outcome);
        }
        if (report) report(outcome);
    }

    private void notify(final Consumer<? super Exit<T>> observer, final Exit<T> outcome) {
        try {
            observer.accept(outcome);
        } catch (final Throwable t) {
            runtime.report(Cause.defect(t), name);
        }
    }

    private void report(final Exit<T> outcome) {
        if (outcome instanceof Exit.Failure<T>(
                final var cause
        )) runtime.report(cause, failedName != null ? failedName : name);
    }

    /**
     * Reports how this fiber ended although nobody waits for it anymore, because a sibling or a timeout already decided
     * the result. That it was interrupted is expected and not reported.
     */
    void reportLate(final Exit<T> outcome) {
        if (outcome instanceof Exit.Failure<T>(
                final var cause
        ) && cause.kind() != Cause.Kind.INTERRUPTION) report(outcome);
    }

    @Nullable
    String name() {
        return name;
    }

    /**
     * Returns whether this fiber is another one or started it, directly or not.
     */
    boolean isAncestorOf(final Fiber<?> other) {
        for (Fiber<?> fiber = other; fiber != null; fiber = fiber.parent) if (fiber == this) return true;
        return false;
    }

    /**
     * Describes what the fiber is doing; called by other threads, so it may be slightly outdated.
     */
    RunningEffect describe(final long now) {
        final var where = context;
        final var current = state;
        final var suspension = waitingIn(current);
        final String doing;
        if (suspension == null) doing = "running";
        else if (suspension.waitsFor != null) doing = "waiting for " + suspension.waitsFor;
        else doing = "waiting for the context " + (suspension.arrive != null ? suspension.arrive.name() : "");
        return new RunningEffect(name, where != null ? where.name() : null, Duration.ofNanos(Math.max(0, now - registeredAt)), doing);
    }

    private record PreviousName(@Nullable String name) {
    }

    private record PreviousLocals(FiberLocal.@Nullable Values values) {
    }

    /**
     * A place where a fiber waits: for a context to run its continuation, or for an asynchronous callback.
     */
    static final class Suspension implements Consumer<Exit<?>>, Runnable {
        final Fiber<?> fiber;
        final @Nullable String waitsFor;
        final @Nullable Context arrive;
        final boolean hop;
        final @Nullable Exit<?> carry;
        final boolean uninterruptible;
        volatile @Nullable Runnable canceler;
        volatile @Nullable Thread registrant;

        /**
         * @param fiber           the fiber that waits
         * @param waitsFor        what the fiber waits for if it is not a context, for {@link #describe}
         * @param arrive          the context the fiber is in once a successful outcome arrives, or {@code null}
         * @param hop             whether to hop back to the fiber's context when resumed from another thread
         * @param carry           the input to continue with on arrival, replacing the outcome, or {@code null}
         * @param uninterruptible whether an interruption must not resume this suspension
         */
        Suspension(
                final Fiber<?> fiber, @Nullable final String waitsFor, @Nullable final Context arrive, final boolean hop,
                @Nullable final Exit<?> carry, final boolean uninterruptible
        ) {
            this.fiber = fiber;
            this.waitsFor = waitsFor;
            this.arrive = arrive;
            this.hop = hop;
            this.carry = carry;
            this.uninterruptible = uninterruptible;
        }

        /**
         * Delivers the outcome.
         */
        @Override
        public void accept(final Exit<?> outcome) {
            fiber.resume(this, outcome);
        }

        /**
         * Arrives in the context.
         */
        @Override
        public void run() {
            fiber.resume(this, ARRIVED);
        }

        /**
         * Runs the continuation in its context after a thread that had taken it could not.
         */
        void dispatch(final Context context) {
            if (!fiber.offer(context, this)) context.dispatch(this, this::reject);
        }

        private void reject(final Throwable error) {
            fiber.resume(this, Exit.failure(Cause.failure(error)));
        }

        /**
         * The state of a fiber while its suspension is being registered; an outcome delivered now is handed to the
         * registering thread instead of being run by the deliverer. Arriving in another context is the exception: the
         * thread that arrived waits for the registration to end and continues the fiber itself, because the
         * registering thread is not in that context.
         */
        record Registering(Suspension suspension) {
        }
    }

    /**
     * Resumes a fiber with the outcome of another one as a value, whatever it is.
     */
    record ExitFollower(Suspension suspension) implements Consumer<Exit<?>> {
        @Override
        public void accept(final Exit<?> outcome) {
            suspension.accept(Exit.success(outcome));
        }
    }

    /**
     * The fibers that wait until another one lets go of a lock or permit. The holder keeps it among its observers.
     */
    interface Line extends Consumer<Exit<?>> {
        /**
         * Returns where the fibers wait. Must not be called while holding the monitor of a fiber.
         */
        List<Suspension> waiting();

        @Override
        default void accept(final Exit<?> outcome) {
        }
    }

    /**
     * An outcome delivered while its suspension was being registered.
     */
    private record Ready(Exit<?> outcome, boolean interrupted) {
    }
}
