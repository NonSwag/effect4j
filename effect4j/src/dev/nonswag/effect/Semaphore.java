package dev.nonswag.effect;

import org.jetbrains.annotations.CheckReturnValue;
import org.jetbrains.annotations.Contract;
import org.jspecify.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Limits how many effects run at the same time, such as those that use a connection to a database. The others wait in
 * the order they arrive, without blocking a thread:
 * <pre>{@code
 * private final Semaphore connections = new Semaphore(10);
 *
 * connections.run(Effect.async(() -> database.load(id)))
 * }</pre>
 * An effect that takes permits of the same semaphore again inside of itself can wait for itself. To limit the effects of
 * one collection only, see {@link Effect#forEach(java.util.Collection, int, java.util.function.Function)}.
 */
public final class Semaphore {
    private final Fiber.Line line = this::waiting;
    private final ArrayDeque<Ticket> queue = new ArrayDeque<>();
    private final int permits;
    private int available;

    /**
     * Creates a semaphore.
     *
     * @param permits how many permits there are, at least one
     */
    public Semaphore(final int permits) {
        if (permits < 1) throw new IllegalArgumentException("There must be at least one permit: " + permits);
        this.permits = permits;
        this.available = permits;
    }

    /**
     * Runs an effect while it holds one permit.
     *
     * @param effect the effect to run
     * @param <T>    the type of the value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_ -> new", pure = true)
    public <T extends @Nullable Object> Effect<T> run(final Effect<T> effect) {
        return run(1, effect);
    }

    /**
     * Runs an effect while it holds several permits.
     *
     * @param permits how many permits the effect needs, at most as many as there are
     * @param effect  the effect to run
     * @param <T>     the type of the value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public <T extends @Nullable Object> Effect<T> run(final int permits, final Effect<T> effect) {
        Objects.requireNonNull(effect, "effect");
        if (permits < 1 || permits > this.permits) {
            throw new IllegalArgumentException("Cannot take " + permits + " of " + this.permits + " permits");
        }
        return Effect.defer(() -> {
            final var ticket = new Ticket(permits);
            return enter(ticket).andThen(effect).ensuring(() -> leave(ticket));
        });
    }

    /**
     * Returns how many permits nobody holds right now.
     *
     * @return the number of free permits
     */
    public int available() {
        synchronized (queue) {
            return available;
        }
    }

    private Effect<@Nullable Void> enter(final Ticket ticket) {
        return new Op.Async<>("a permit", (fiber, resume) -> {
            ticket.owner = fiber;
            ticket.resume = resume;
            final boolean granted;
            synchronized (queue) {
                granted = queue.isEmpty() && ticket.permits <= available;
                ticket.granted = granted;
                if (granted) {
                    available -= ticket.permits;
                } else {
                    queue.add(ticket);
                }
            }
            if (granted) {
                fiber.hold(line);
                resume.accept(Exit.success(null));
            } else {
                fiber.offerQueued(fiber.runtime);
            }
            return null;
        });
    }

    /**
     * Also called for an effect that was interrupted while it waited, or before it started to wait. An effect that needs
     * many permits and stops waiting can make room for those behind it.
     */
    private void leave(final Ticket ticket) {
        final List<Ticket> next = new ArrayList<>(1);
        final boolean held;
        synchronized (queue) {
            held = ticket.granted;
            if (held) {
                available += ticket.permits;
            } else {
                queue.remove(ticket);
            }
            while (!queue.isEmpty() && queue.element().permits <= available) {
                final var granted = queue.remove();
                granted.granted = true;
                available -= granted.permits;
                next.add(granted);
            }
        }
        if (held) Objects.requireNonNull(ticket.owner).release(line);
        for (final var granted : next) {
            Objects.requireNonNull(granted.owner).hold(line);
            final var resume = Objects.requireNonNull(granted.resume);
            Fiber.resumeLater(resume, Exit.success(null));
        }
    }

    private List<Fiber.Suspension> waiting() {
        synchronized (queue) {
            final var waiting = new ArrayList<Fiber.Suspension>(queue.size());
            for (final var ticket : queue) waiting.add((Fiber.Suspension) Objects.requireNonNull(ticket.resume));
            return waiting;
        }
    }

    private static final class Ticket {
        private final int permits;
        private boolean granted;
        private @Nullable Fiber<?> owner;
        private @Nullable Consumer<Exit<?>> resume;

        private Ticket(final int permits) {
            this.permits = permits;
        }
    }
}
