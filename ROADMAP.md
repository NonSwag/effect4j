# Roadmap

What is missing in effect4j and what could be better. The sections are sorted by priority, highest first, and so are the items in them. An item is removed in the commit that finishes it.

## Bugs

Each of these was reproduced with a small program against version 0.1.0.

- [ ] **Resources leak when an effect is interrupted while it acquires them.** `Effect.async(open).flatMap(c -> use(c).ensuring(c::close))` never closes `c` if the interruption arrives while `open` runs: the step finishes, its value is dropped, and `ensuring` was never reached. Add `Effect.acquireUseRelease(acquire, use, release)`, which acquires uninterruptibly, and show it in the README instead of the current pattern.
- [ ] **`timeout` drops a value that arrives late.** If `open` finishes after the limit, nobody can close what it opened. `acquireUseRelease` solves it when it is used inside the timeout; the Javadoc of `timeout` has to say so.
- [ ] **Failures get lost, although the library promises to report them.** If two effects of `all` or `zip` fail, the second failure is neither reported nor attached to the first. The same happens to a bug in a step that `timeout` no longer waits for. Attach late failures as suppressed exceptions where possible and pass the rest to the `Reporter`.
- [ ] **Code of the user runs on the shared timer thread.** The cancel action of `Effect.callback` runs there when a timeout interrupts it, and so can a finalizer after the runtime was closed. A cancel action that blocks for a second delays every sleep and timeout of the process by a second. Run both on the context of the fiber or on a virtual thread.
- [ ] **`EffectException.reason()` returns `null` after deserialization**, because the field is transient, although it is not marked `@Nullable`. Make `Cause` serializable.

## Before the first release

These change the API or its behavior, so they are cheapest now.

- [ ] **Run on a runtime of one's own:** `runAsync(runtime)`, `fork(runtime)`, `await(runtime, timeout)` and `toFuture(runtime)`. Today only one runtime can be installed per copy of the library, so two applications or plugins that share the library cannot both have a sync context, and tests cannot run in parallel.
- [ ] **Decide what recovery does with bugs.** `recover`, `catchAll`, `orElse` and `retry` also handle defects, including `StackOverflowError` and `OutOfMemoryError`, so a bug can disappear behind a fallback value. Either only handle failures and timeouts by default, with a separate operator for defects, or at least let fatal errors through.
- [ ] **Work with causes, not only throwables:** `Effect.failCause(cause)`, `catchCause` and `tapCause`, and a way back from an `Exit` (`Effect.fromExit`). `Cause.Kind` cannot be reached from the recovery operators today.
- [ ] **Interrupt blocking steps.** Cancelling an effect waits for the running step, so `Thread.sleep` or a blocking read keeps going. Add an opt-in `Effect.interruptible(callable)` that interrupts the thread, and keep the default.
- [ ] **Remove Minecraft from the core documentation.** The Javadoc explains `sync` as "the server thread (the global region on Folia)"; describe it as the main thread of the application and keep the server as an example.
- [ ] **Publish `dev.nonswag:effect4j`:** decide on the repository (Maven Central needs developers and signatures), add release automation, then move ServiceIO from its Git dependency to the published version.
- [ ] **Decide on the license.** The code came from ServiceIO under GPL-3.0-or-later. A library that others are meant to embed usually has a permissive license.

## Missing features

- [ ] **Bounded parallelism:** `Effect.forEach(items, concurrency, mapper)` and `all(effects, concurrency)`. `all` starts everything at once; 2000 async effects meant 2000 at the same time.
- [ ] **Racing:** `race(a, b)` and `firstSuccessOf(effects)`, which interrupt the losers.
- [ ] **All outcomes instead of the first failure:** `Effect.allExits(effects)`, producing a `List<Exit<T>>`.
- [ ] **Retry policies:** exponential backoff, jitter, a maximum duration, and a condition on the cause. A small `Schedule` type could serve both `retry` and a new `repeat`.
- [ ] **`Semaphore`** for limits across separate effects, such as connections to a database. `KeyedLock` only covers one at a time per key.
- [ ] **`KeyedLock` that notices its own mistakes:** using the same key inside itself waits forever; fail with a clear message instead. Also a variant that gives up right away when the key is taken.
- [ ] **`Deferred<T>`:** a value that is completed once from outside and awaited by many effects, to replace a bare `CompletableFuture`.
- [ ] **Caching:** `cached()` and `cached(Duration)`, so that several callers share one run.
- [ ] **Small conveniences:** `Exit.map`, `Exit.fold`, `Exit.toOptional`, `Effect.when(condition, effect)`, `filterOrFail`, `onInterrupt`, `timeoutTo(limit, fallback)`, and `zip` for three and more effects.
- [ ] **Scopes** for resources whose lifetime is longer than one block, once `acquireUseRelease` exists.
- [ ] **Values that follow the fiber** across threads, for logging contexts and tracing.

## Testing

- [ ] **A clock that tests control.** `Timer` is static, so sleeps, retries and timeouts take real time. Make the clock part of `EffectRuntime` and offer a test clock that jumps ahead.
- [ ] **An `effect4j-test` module** with that clock, a recording reporter and fake contexts; every user writes what `EffectTestBase` does again today.
- [ ] **Concurrency stress tests** with jcstress for the ownership changes in `Fiber`, the most delicate code of the library: resuming against interrupting, and arriving in a context while still registering.
- [ ] **CI on Java 21**, the oldest supported version. The build only uses Java 25.

## Diagnosis and speed

- [ ] **Stack traces that show where an effect was built.** A failure after a context switch only shows `Fiber` and the failing step, not the method that built the effect. Record it when debugging is enabled.
- [ ] **Named effects:** `named("load profile")`, used in reports, timeouts and thread dumps.
- [ ] **See what is running:** `EffectRuntime.running()` only counts. List the fibers with their name, context, age and what they wait for.
- [ ] **A configurable limit for `close()`**, which always waits up to five seconds, and a result that says what did not finish.
- [ ] **Benchmarks** with JMH against `CompletableFuture`: long chains, context switches, `await` and `all`. They should also show whether the spin wait in `Fiber.resume` and one `Cleaner` registration per `runAsync` matter.
- [ ] **Fairness:** a fiber keeps its thread until it waits or switches context. Add `Effect.yieldNow()`.

## Not planned

- **Typed errors** (`Effect<T, E>`) and a requirements channel, for the reasons in [ADR 1](docs/adr/0001-effects.md).
- **Streams.** They would be a library of their own.
