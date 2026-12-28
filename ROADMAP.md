# Roadmap

What is missing in effect4j and what could be better, the highest priority first. An item is removed in the commit that finishes it.

- [ ] **Locks held by effects that need the waiting thread.** If the main thread awaits an effect that waits for a `KeyedLock` or `Semaphore`, it does not run the steps the holder has for the main thread, so both wait until the limit. Let whoever waits for a lock follow its holder, like `cached()` and handles do.

## Not planned

- **Typed errors** (`Effect<T, E>`) and a requirements channel, for the reasons in [ADR 1](docs/adr/0001-effects.md).
- **Streams.** They would be a library of their own.
