package dev.nonswag.effect.benchmarks;

import dev.nonswag.effect.Context;
import dev.nonswag.effect.Effect;
import dev.nonswag.effect.EffectRuntime;
import dev.nonswag.effect.KeyedLock;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Pairs of the same work with an effect and with a {@link CompletableFuture}, on the same executor.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 4, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Fork(2)
public class EffectBenchmark {
    private static final Duration LIMIT = Duration.ofSeconds(10);
    private static final int STEPS = 100;
    private static final int PARALLEL = 100;

    private final KeyedLock<String> lock = new KeyedLock<>();
    private ExecutorService executor;
    private EffectRuntime runtime;
    private Effect<Integer> chain;

    @Setup
    public void install() {
        executor = Executors.newFixedThreadPool(4);
        runtime = EffectRuntime.builder().async(Context.of("async", executor)).build().install();
        chain = chain();
    }

    @TearDown
    public void close() {
        runtime.close();
        executor.shutdownNow();
    }

    private static Effect<Integer> chain() {
        Effect<Integer> effect = Effect.of(() -> 0);
        for (var i = 0; i < STEPS; i++) effect = effect.map(value -> value + 1);
        return effect;
    }

    @Benchmark
    public Integer chainEffect() {
        return chain().await(LIMIT);
    }

    @Benchmark
    public Integer chainPrebuiltEffect() {
        return chain.await(LIMIT);
    }

    @Benchmark
    public Integer chainFuture() {
        var future = CompletableFuture.completedFuture(0);
        for (var i = 0; i < STEPS; i++) future = future.thenApply(value -> value + 1);
        return future.join();
    }

    @Benchmark
    public Integer switchEffect() {
        return Effect.async(() -> 1).map(value -> value + 1).await(LIMIT);
    }

    @Benchmark
    public Integer switchFuture() throws Exception {
        return CompletableFuture.supplyAsync(() -> 1, executor).thenApply(value -> value + 1).get(10, TimeUnit.SECONDS);
    }

    @Benchmark
    public Object startEffect() {
        return Effect.of(() -> 1).map(value -> value + 1).runAsync().poll();
    }

    @Benchmark
    public Object startToFutureEffect() {
        return Effect.of(() -> 1).map(value -> value + 1).toFuture().join();
    }

    @Benchmark
    public Object startFuture() {
        return CompletableFuture.completedFuture(1).thenApply(value -> value + 1).join();
    }

    @Benchmark
    public Integer recoverEffect() {
        return Effect.<Integer>fail(FAILURE).recover(error -> 1).map(value -> value + 1).await(LIMIT);
    }

    @Benchmark
    public Integer recoverFuture() {
        return CompletableFuture.<Integer>failedFuture(FAILURE).exceptionally(error -> 1).thenApply(value -> value + 1).join();
    }

    private static final Exception FAILURE = new Exception();

    @Benchmark
    public List<Integer> allEffect() {
        final var effects = new ArrayList<Effect<Integer>>(PARALLEL);
        for (var i = 0; i < PARALLEL; i++) effects.add(Effect.async(() -> 1));
        return Effect.all(effects).await(LIMIT);
    }

    @Benchmark
    public List<Integer> allFuture() {
        final var futures = new ArrayList<CompletableFuture<Integer>>(PARALLEL);
        for (var i = 0; i < PARALLEL; i++) futures.add(CompletableFuture.supplyAsync(() -> 1, executor));
        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
        return futures.stream().map(CompletableFuture::join).toList();
    }

    @Benchmark
    public Integer timeoutEffect() {
        return Effect.of(() -> 1).timeout(LIMIT).await(LIMIT);
    }

    @Benchmark
    public Integer timeoutFuture() {
        return new CompletableFuture<Integer>().completeOnTimeout(1, 10, TimeUnit.SECONDS).copy().completeAsync(() -> 1, Runnable::run).join();
    }

    @Benchmark
    public Integer lockEffect() {
        return lock.run("key", Effect.of(() -> 1)).await(LIMIT);
    }

    @Benchmark
    public Integer contendedLockEffect() {
        final var effects = new ArrayList<Effect<Integer>>(PARALLEL);
        for (var i = 0; i < PARALLEL; i++) effects.add(lock.run("key", Effect.async(() -> 1)));
        return Effect.all(effects).await(LIMIT).size();
    }
}
