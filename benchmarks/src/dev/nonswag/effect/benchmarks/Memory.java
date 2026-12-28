package dev.nonswag.effect.benchmarks;

import dev.nonswag.effect.Effect;

import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * Prints how much memory one effect takes while it exists or waits.
 */
public final class Memory {
    private static final int COUNT = 200_000;

    private Memory() {
    }

    /**
     * Measures every case.
     *
     * @param args not used
     */
    public static void main(final String[] args) {
        measure("warmup", () -> Effect.succeed(1).runAsync());
        measure("built: async.map.map", () -> Effect.async(() -> 1).map(value -> value + 1).map(value -> value + 1));
        measure("done: runAsync handle", () -> Effect.of(() -> 1).runAsync());
        measure("done: CompletableFuture", () -> CompletableFuture.completedFuture(1).thenApply(value -> value + 1));
        measure("waiting: callback.map", () -> Effect.<Integer>callback(resume -> null).map(value -> value + 1).runAsync());
        measure("waiting: callback.map as future", () -> Effect.<Integer>callback(resume -> null).map(value -> value + 1).toFuture());
        measure("waiting: CompletableFuture.thenApply", () -> new CompletableFuture<Integer>().thenApply(value -> value + 1));
        measure("waiting: sleep", () -> Effect.sleep(Duration.ofHours(1)).runAsync());
        measure("waiting: timeout(callback)", () -> Effect.<Integer>callback(resume -> null).timeout(Duration.ofHours(1)).runAsync());
        System.exit(0);
    }

    private static void measure(final String name, final Supplier<Object> supplier) {
        final var kept = new Object[COUNT];
        final var before = used();
        for (var i = 0; i < COUNT; i++) kept[i] = supplier.get();
        final var after = used();
        System.out.printf("%-40s %5d bytes%n", name, (after - before) / COUNT);
        if (kept[COUNT - 1] == null) throw new IllegalStateException();
    }

    private static long used() {
        final var memory = ManagementFactory.getMemoryMXBean();
        var used = Long.MAX_VALUE;
        for (var stable = 0; stable < 3; ) {
            memory.gc();
            sleep();
            final var now = memory.getHeapMemoryUsage().getUsed();
            stable = now < used - 100_000 ? 0 : stable + 1;
            used = Math.min(used, now);
        }
        return used;
    }

    private static void sleep() {
        try {
            Thread.sleep(30);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
