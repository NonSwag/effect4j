package dev.nonswag.effect;

import org.jetbrains.annotations.CheckReturnValue;
import org.jetbrains.annotations.Contract;
import org.jspecify.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Runs effects with the same key one after another, in the order they arrive. Effects with different keys do not wait
 * for each other.
 * <p>
 * Use it when something is read, changed and written back in separate steps. Unlike a {@link java.util.concurrent.locks.Lock}
 * it can be held across several steps and threads, and waiting for it does not block a thread:
 * <pre>{@code
 * private final KeyedLock<UUID> locks = new KeyedLock<>();
 *
 * Effect<Integer> addPoint(UUID user) {
 *     return locks.run(user, Effect.async(() -> database.load(user))
 *             .thenAsync(points -> database.save(user, points + 1)));
 * }
 * }</pre>
 * An effect that uses its key again inside of itself fails with an {@link IllegalStateException}, because it would wait
 * for itself. This is not noticed across {@link Effect#runAsync()}. The effect may contain steps for the main thread: if
 * that thread awaits another effect with the same key, it runs them itself.
 *
 * @param <K> the type of the keys, which are compared with {@link Object#equals(Object)}
 */
public final class KeyedLock<K> {
    private final Map<K, Queue> queues = new HashMap<>();

    /**
     * Creates a lock on which nobody waits.
     */
    public KeyedLock() {
    }

    /**
     * Runs an effect once every effect that came before it with the same key has ended.
     *
     * @param key    what the effect must be alone with
     * @param effect the effect to run
     * @param <T>    the type of the value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _ -> new", pure = true)
    public <T extends @Nullable Object> Effect<T> run(final K key, final Effect<T> effect) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(effect, "effect");
        return Effect.defer(() -> {
            final var ticket = new Ticket();
            return enter(key, ticket).andThen(effect).ensuring(() -> leave(key, ticket));
        });
    }

    /**
     * Runs an effect if no other effect with the same key runs or waits, or else runs a fallback right away, which does
     * not hold the key.
     *
     * @param key      what the effect must be alone with
     * @param effect   the effect to run
     * @param fallback the effect to run if the key is taken
     * @param <T>      the type of the value
     * @return a new effect
     */
    @CheckReturnValue
    @Contract(value = "_, _, _ -> new", pure = true)
    public <T extends @Nullable Object> Effect<T> runOrElse(final K key, final Effect<T> effect, final Effect<? extends T> fallback) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(effect, "effect");
        Objects.requireNonNull(fallback, "fallback");
        return Effect.acquireUseRelease(new Op.Inspect<>(fiber -> {
            final var ticket = new Ticket();
            ticket.owner = fiber;
            final var queue = new Queue();
            queue.tickets.add(ticket);
            synchronized (queues) {
                if (queues.putIfAbsent(key, queue) != null) return Effect.<@Nullable Ticket>succeed(null);
            }
            fiber.hold(queue);
            return Effect.<@Nullable Ticket>succeed(ticket);
        }), ticket -> ticket != null ? effect : fallback, ticket -> Effect.run(() -> {
            if (ticket != null) leave(key, ticket);
        }));
    }

    private Effect<@Nullable Void> enter(final K key, final Ticket ticket) {
        return new Op.Async<>("a key", (fiber, resume) -> {
            ticket.owner = fiber;
            ticket.resume = resume;
            final boolean first;
            final Queue queue;
            synchronized (queues) {
                queue = queues.computeIfAbsent(key, ignored -> new Queue());
                first = queue.tickets.isEmpty();
                if (!first && Objects.requireNonNull(queue.tickets.element().owner).isAncestorOf(fiber)) {
                    throw new IllegalStateException("The effect already holds the key " + key + " and would wait for itself");
                }
                queue.tickets.add(ticket);
            }
            if (first) {
                fiber.hold(queue);
                resume.accept(Exit.success(null));
            } else {
                fiber.offerQueued(fiber.runtime);
            }
            return null;
        });
    }

    /**
     * Also called for an effect that was interrupted while it waited, or before it started to wait.
     * <p>
     * The next effect continues later in its context, so that a long queue neither delays the effect that leaves nor
     * grows its stack.
     */
    private void leave(final K key, final Ticket ticket) {
        final Queue queue;
        final Ticket next;
        synchronized (queues) {
            queue = queues.get(key);
            if (queue == null) return;
            final var held = queue.tickets.peek() == ticket;
            queue.tickets.remove(ticket);
            if (queue.tickets.isEmpty()) queues.remove(key);
            if (!held) return;
            next = queue.tickets.peek();
        }
        Objects.requireNonNull(ticket.owner).release(queue);
        if (next == null) return;
        Objects.requireNonNull(next.owner).hold(queue);
        Fiber.resumeLater(Objects.requireNonNull(next.resume), Exit.success(null));
    }

    /**
     * The holder of a key, followed by those that wait for it.
     */
    private final class Queue implements Fiber.Line {
        private final ArrayDeque<Ticket> tickets = new ArrayDeque<>(2);

        @Override
        public List<Fiber.Suspension> waiting() {
            synchronized (queues) {
                final var waiting = new ArrayList<Fiber.Suspension>(tickets.size());
                for (final var ticket : tickets)
                    if (ticket != tickets.peek()) waiting.add((Fiber.Suspension) Objects.requireNonNull(ticket.resume));
                return waiting;
            }
        }
    }

    private static final class Ticket {
        private @Nullable Fiber<?> owner;
        private @Nullable Consumer<Exit<?>> resume;
    }
}
