# Roadmap

What is missing in effect4j and what could be better, the highest priority first. An item is removed in the commit that finishes it.

- [ ] **Publish `dev.nonswag:effect4j` and `effect4j-test`:** decide on the repository (Maven Central needs developers and signatures), add release automation, then move ServiceIO from its Git dependency to the published version.
- [ ] **Shared runs on an awaiting thread.** If the main thread awaits a `cached()` effect that another effect already started, it does not run the steps the shared run has for the main thread, and both wait until the limit. The same goes for `Handle.exit()` and `Handle.join()`. Let every fiber that waits for another one offer its awaiting thread.
- [ ] **Memory of waiting effects.** An effect that waits takes about 400 bytes, a `CompletableFuture` 24. Look at the fiber, its entry in the runtime and the watch on its handle, see [ADR 2](docs/adr/0002-cost-of-effects.md).

## Not planned

- **Typed errors** (`Effect<T, E>`) and a requirements channel, for the reasons in [ADR 1](docs/adr/0001-effects.md).
- **Streams.** They would be a library of their own.
