# effect4j

`Effect<T>` describes work that produces a `T` or fails. It replaces `CompletableFuture`: it handles errors in one place, says on which thread each step runs, and reports failures nobody looks at. It needs Java 21 and has no runtime dependencies. The design and its trade-offs are in [ADR 1](docs/adr/0001-effects.md), what is missing in the [roadmap](ROADMAP.md).

The package and module are `dev.nonswag.effect`. For Minecraft servers there is [`effect-paper`](https://github.com/TheNextLvl-net/service-io), a separate module.

## Install

With [jpm](https://github.com/java-package-manager/jpm):

```jsonc
"repositories": ["https://repo.thenextlvl.net/releases"],
"runtime": { "dev.nonswag:effect4j": "^0.1.0" },
"test": { "dev.nonswag:effect4j-test": "^0.1.0" }
```

With Gradle:

```kotlin
repositories {
    maven("https://repo.thenextlvl.net/releases")
}

dependencies {
    implementation("dev.nonswag:effect4j:0.1.0")
    testImplementation("dev.nonswag:effect4j-test:0.1.0")
}
```

## Three things to know

1. **An effect is a recipe, not a running task.** Building one runs nothing; run it with `runAsync()`, `fork()`, `await(timeout)` or `toFuture()`. Every run runs it again. An effect you build and drop never runs; IntelliJ warns about this ("result of method call ignored"), because every builder method is marked `@Contract(pure = true)`.
2. **Every step runs in a context.** `Effect.sync` runs on the main thread of the application, `Effect.async` on a worker, `Effect.on(context, …)` anywhere else. A step without a context runs where the previous step ended. Switching to the context you are already in costs nothing.
3. **Failures flow down the chain** until something handles them. Unhandled failures of effects nobody looks at are logged.

## Cheat sheet

| `CompletableFuture`                           | `Effect`                                        |
| --------------------------------------------- | ----------------------------------------------- |
| `completedFuture(v)`                          | `Effect.succeed(v)`                             |
| `failedFuture(e)`                             | `Effect.fail(e)`                                |
| `supplyAsync(supplier)`                       | `Effect.async(callable)`                        |
| `SwingUtilities.invokeLater(r)`               | `Effect.sync(action)`                           |
| `thenApply(f)`                                | `map(f)`                                        |
| `thenApplyAsync(f)` / back to the main thread | `thenAsync(f)` / `thenSync(f)`                  |
| `thenCompose(f)`                              | `flatMap(f)`                                    |
| `thenAccept(c)` (keeping the value)           | `tap(c)`                                        |
| `exceptionally(f)`                            | `recover(f)` or `recover(IOException.class, f)` |
| `exceptionallyCompose(f)`                     | `catchAll(f)` or `orElse(other)`                |
| `orTimeout(…)`                                | `timeout(Duration)`                             |
| `whenComplete(…)` for cleanup                 | `ensuring(action)`                              |
| `allOf(…)` + `join()` each                    | `Effect.all(…)`, `zip(other, f)`                |
| `thenCombine(other, f)`                       | `zip(other, f)`                                 |
| `join()` / `get(timeout)`                     | `await(Duration)`                               |
| `cancel(…)`                                   | `runAsync().cancel()`                           |
| a future from another library                 | `Effect.fromFuture(() -> api.load(id))`         |
| `new CompletableFuture<>()` completed later   | `Effect.callback(resume -> …)`                  |
| an API that wants a future                    | `effect.toFuture()`                             |

## Common patterns

**Load something asynchronously, then show it on the main thread.**

```java
Effect.async(() -> database.loadProfile(id))
        .thenSync(profile -> {
            label.setText(profile.name());
            return profile;
        })
        .fork();
```

If loading fails, the second step does not run, and `fork()` logs the failure. `thenOn(context, …)` runs a step in any other context; if the context refuses the step, the effect fails instead of silently dropping it.

**Bound the time something may take.**

```java
Effect.fromFuture(() -> client.loadAccount(id))
        .timeout(Duration.ofSeconds(5))
        .recover(TimeoutException.class, e -> Optional.empty())
```

Once the timeout fires, nothing after it runs, not even the rest of the timed-out effect.

**Recover from expected problems, retry flaky ones.**

```java
Effect.async(() -> http.fetch(url))
        .retry(3, Duration.ofSeconds(1))
        .recover(IOException.class, e -> cachedValue)
        .tapError(e -> logger.warn("Could not refresh", e))
```

Checked exceptions thrown inside `Effect.of`, `sync` and `async` are failures; unchecked ones are defects (bugs). Both can be recovered; interruptions cannot. `recover`, `catchAll`, `orElse` and `retry` leave out of memory and stack overflow errors alone; `catchCause` handles those too and tells failures, defects and timeouts apart.

A `Schedule` describes longer retries:

```java
Effect.async(() -> http.fetch(url))
        .retry(Schedule.exponential(Duration.ofMillis(100)).maxDelay(Duration.ofSeconds(10)).jittered().times(8),
                cause -> cause.kind() == Cause.Kind.FAILURE)
```

**Clean up no matter what.**

```java
Effect.using(Effect.async(() -> openConnection()), connection -> Effect.async(() -> connection.query(sql)))
```

`using` closes any `AutoCloseable`, `acquireUseRelease` takes the release as an effect, and `scoped` owns several resources. They also release what was acquired while the effect was interrupted or timed out. `effect.ensuring(action)` runs an action after an effect without a resource.

**Block at a legacy boundary.** Synchronous APIs cannot return an effect:

```java
public double getBalance(UUID user) {
    try {
        return loadBalance(user).await(Duration.ofSeconds(5));
    } catch (EffectException e) {
        logger.warn("Could not load the balance of {}", user, e);
        return 0;
    }
}
```

`await` never waits longer than its limit, restores the interrupt flag and cancels the effect when it gives up. Called on the main thread for an effect that needs the main thread, it runs those steps itself instead of deadlocking.

**Wait for a callback.** APIs that report through a callback, or anything else that is not an effect:

```java
Effect.<Path>callback(resume -> {
    var task = exporter.start(path -> resume.accept(Exit.success(path)),
            error -> resume.accept(Exit.failure(Cause.failure(error))));
    return task::cancel; // runs if the effect is interrupted while it waits
})
```

**Keep a separate run from interrupting you.** `exit()` turns failures into values, but an interruption stays an interruption. To wait for a run you started yourself and get every outcome, including its interruption, as a value, use its handle:

```java
Handle<Report> handle = scan.runAsync();
handle.exit().map(exit -> exit.isSuccess() ? exit.getOrThrow() : Report.unfinished())
```

**Wait for something that does not call back.**

```java
Effect.async(() -> api.isSaved(id))
        .repeatUntil(saved -> saved, Duration.ofMillis(50))
        .timeout(Duration.ofSeconds(10))
```

**Run changes of the same thing one after another.** `KeyedLock` replaces locks around code that reads, changes and writes back. It does not block a thread and may be held across steps:

```java
locks.run(uuid, Effect.async(() -> load(uuid)).thenAsync(points -> save(uuid, points + 1)))
```

**Run things in parallel.**

```java
Effect.zip(Effect.async(() -> loadA()), Effect.async(() -> loadB()), Effect.async(() -> loadC()), Result::new)
Effect.forEach(ids, 8, id -> Effect.async(() -> download(id))) // at most 8 at the same time
Effect.race(primary, secondary)                                // the first outcome, interrupts the other
Effect.firstSuccessOf(mirrorA, mirrorB)                        // the first value
Effect.allExits(jobs)                                          // every outcome, also failures
```

A `Semaphore` limits effects that have nothing else to do with each other, such as those that use the same database.

**Share a value.**

```java
private final Effect<Config> config = Effect.async(() -> loadConfig()).cached(Duration.ofMinutes(5));
```

Everyone who needs it meanwhile waits for the same run. `Deferred<T>` is a value that is set from the outside.

**Stop a call that blocks.** A step that started normally finishes. `interruptible` interrupts its thread:

```java
Effect.interruptible(() -> queue.take()).timeout(Duration.ofSeconds(10))
```

**Take a value along.** A `FiberLocal` follows an effect across threads, where a `ThreadLocal` stays behind:

```java
REQUEST.with(id, handleRequest()) // steps read REQUEST.current()
```

## Finding problems

- `effect.named("load profile")` puts a name into timeouts, reports and `EffectRuntime.effects()`.
- `EffectRuntime.current().effects()` lists what is running, where, for how long and what it waits for.
- `-Deffect4j.trace=true` attaches the place where a failed step was built to its exception. It makes building effects slow.

## Running

| Method            | Use it when                                                                                           |
| ----------------- | ----------------------------------------------------------------------------------------------------- |
| `fork()`          | nobody needs the result; failures are always logged                                                   |
| `runAsync()`      | you keep the `Handle` to await, cancel, convert or `onExit` it; dropping it unobserved logs a failure |
| `await(Duration)` | a synchronous caller needs the value now                                                              |
| `toFuture()`      | another API expects a `CompletableFuture`                                                             |
| `exit()`          | you want the outcome as an `Exit` value instead of an exception                                       |

## Setup

Without a runtime of your own, `Effect.async` uses virtual threads and `Effect.sync` fails. Install one to choose the contexts and the reporter:

```java
var runtime = EffectRuntime.builder()
        .sync(Context.of("main", mainThreadExecutor, () -> Thread.currentThread() == mainThread))
        .build()
        .install();
// ...
runtime.close(); // pending effects fail with an interruption
```

The runtime does not have to be installed: `effect.runAsync(runtime)`, `fork(runtime)`, `await(runtime, limit)` and `toFuture(runtime)` run an effect on any runtime.

## Testing

`effect4j-test` has a runtime whose clock only moves when the test says so:

```java
try (var test = new TestRuntime()) {
    var handle = job.retry(Schedule.spaced(Duration.ofHours(1)).times(1)).runAsync(test.runtime());
    test.clock().awaitScheduled(1, Duration.ofSeconds(5));
    test.clock().advance(Duration.ofHours(1));
    assertEquals("done", handle.await(Duration.ofSeconds(5)));
}
```

## Developing

```sh
jpm check                            # format, lint and tests
jpm run stress:stress                # jcstress, about a minute
jpm run benchmarks:benchmark         # JMH against CompletableFuture
jpm run benchmarks:memory            # bytes per effect
```

What the benchmarks showed is in [ADR 2](docs/adr/0002-cost-of-effects.md).

## License

MIT, see [LICENSE](LICENSE).
