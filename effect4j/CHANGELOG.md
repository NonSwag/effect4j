# effect4j

## 0.1.1

### Patch Changes

- A thread that awaits an effect waiting for a `KeyedLock` or `Semaphore` runs the steps the holder has for that thread, instead of both waiting until the limit
