# 2. What effects cost

## Status

Accepted

## Context

Effects are used for everything that may have to wait, also where the value turns out to be there already. They should not be a reason to avoid them. The module `benchmarks` compares them to `CompletableFuture`; the version before this record is the state in which the library left ServiceIO.

## Decision

- **Frequent steps are operations of their own.** `map`, `andThen` and the context switches do not go through `flatMap`, which needs a lambda when it is built and another effect for each value.
- **A waiting fiber is its own callback.** The object that parks a fiber is also the task given to the context and the consumer given to a callback, instead of four lambdas.
- **Fibers start small.** The stack is an array that is made for the first frame, and the first observer needs no list. Until it starts, the effect to run is the state of the fiber. The marker that a fiber is just being parked lives only that long, and the fiber itself is the action of the `Cleaner`.
- **An awaiting thread is only woken for steps it may run.** It remembers the context it was last found not to be in, usually the workers. Before, each switch to a worker woke the awaiting thread only to be sent on.
- **Locks and semaphores wake the next effect in its context** instead of on a virtual thread that then switches there.
- **Handles are only watched while it matters.** The `Cleaner` behind the reports of dropped handles has a single thread. Starting effects faster than it could follow filled the heap, which the stress tests found with a heap of 256 MB. A run that succeeded or was observed is not watched anymore.
- **Tracing is decided when the library is loaded.** Without `effect4j.trace` no effect has a field for it. `FiberLocal` costs nothing until the first one is created.

## Results

Measured on Linux with Java 25, 12 cores and a pool of 4 threads, before and after, next to a future that does the same. Times across threads vary by a tenth to a third between runs; the allocated bytes are exact.

| Case                               | Before         | After          | `CompletableFuture` |
| ---------------------------------- | -------------- | -------------- | ------------------- |
| Build and await 100 `map` steps    | 2.5 µs, 6808 B | 1.7 µs, 3680 B | 1.0 µs, 2424 B      |
| Await 100 `map` steps built before | 1.5 µs, 2792 B | 0.9 µs, 1264 B |                     |
| Switch to a worker and await       | 5.7 µs, 1024 B | 5.0 µs, 481 B  | 4.9 µs, 225 B       |
| 100 in parallel                    | 57 µs, 65 KB   | 49 µs, 36 KB   | 24 µs, 18 KB        |
| Start one with `runAsync`          | 655 ns, 402 B  | 160 ns, 248 B  |                     |
| Fail and recover                   | 161 ns, 400 B  | 132 ns, 336 B  | 19 ns, 40 B         |
| With a timeout                     | 834 ns, 989 B  | 820 ns, 757 B  | 335 ns, 276 B       |
| 100 waiting for the same key       | 711 µs, 178 KB | 420 µs, 97 KB  |                     |

Memory of one effect while it is kept:

| Case                                   | Before | After |
| -------------------------------------- | ------ | ----- |
| `async.map.map`, built                 | 138 B  | 88 B  |
| `runAsync handle`, done                | 284 B  | 128 B |
| `CompletableFuture`, done              | 24 B   | 24 B  |
| `callback.map`, waiting                | 451 B  | 352 B |
| `callback.map as future`, waiting      | 524 B  | 402 B |
| `CompletableFuture.thenApply`, waiting | 24 B   | 24 B  |
| `sleep`, waiting                       | 518 B  | 374 B |
| `timeout(callback)`, waiting           | 980 B  | 708 B |

## Consequences and known problems

- A future is still cheaper. It does not know its context, cannot be run again or interrupted, and tells nobody about a lost failure.
- The spin wait in `Fiber.resume`, where a context runs a step before the switch to it is registered, was not measured on its own.
- An awaiting thread that enters a context it was not in when the await began is not noticed. A blocked thread cannot do that by itself.
- Of the 352 bytes of a waiting effect, 64 are the effect itself, 96 the fiber, 40 what it waits in, 48 the entry of the `Cleaner`, 32 the stack and about 40 the entry in the list of running effects. Less would need a list of running effects with locks and a replacement for the `Cleaner` whose thread keeps the class loader of a plugin alive.
- Connecting the holder of a key or permit to those that wait for it, since 0.1.1, makes 100 effects waiting for the same key about 10 % slower. It is done outside of the monitor of the lock, because threads that wait for the monitor cost more than the connection.
