# Lock-Free Memory Pool + MPMC Queue (C++17)

A small, dependency-free C++ library implementing two classic low-latency
building blocks used in high-throughput systems (e.g. trading
infrastructure, market-data pipelines): a **lock-free fixed-size memory
pool allocator** and a **lock-free bounded multi-producer/multi-consumer
(MPMC) queue**. Includes a demo, a benchmark against a naive
mutex-based baseline, and a correctness/stress test suite verified clean
under ThreadSanitizer.

## Why this exists

Systems that move a high volume of small, fixed-size messages between
threads (order objects, market ticks, log records) pay a real cost for
every `malloc`/`free` call and every mutex lock — both can hit kernel
paths, block on contention, or trigger unpredictable latency spikes.
This project builds the two primitives needed to avoid that on the hot
path entirely:

- **`MemoryPool<T, N>`** — pre-allocates storage for `N` objects and
  hands out/reclaims slots via a lock-free stack, so no allocation calls
  `malloc`/`free` after startup.
- **`LockFreeQueue<T>`** — a bounded ring buffer (Dmitry Vyukov's
  well-known MPMC design) that lets any number of producer/consumer
  threads exchange values without a mutex.

Together they let you build a full producer → queue → consumer pipeline
where **no thread ever blocks on a lock**.

## Design notes

### `MemoryPool<T, N>` (`include/memory_pool.hpp`)

- Storage for all `N` objects is a single contiguous array, allocated
  once at construction.
- Free slots form a singly-linked list implemented over **indices**
  (not raw pointers) stored in a side array (`next_[i]`).
- The free-list head is a single `atomic<uint64_t>` packing a 32-bit
  slot index with a 32-bit tag/counter. Packing both into one word means
  `allocate()`/`deallocate()` only need a normal single-word CAS (no
  128-bit double-width CAS, no hazard pointers) while the tag still
  defeats the classic ABA problem on the stack.
- `allocate()`/`deallocate()` return raw, **uninitialized/destroyed**
  storage — `construct()`/`destroy()` are provided as placement-new /
  destructor-calling convenience wrappers when you need full object
  lifetime management (used by the tests and demo).

### `LockFreeQueue<T>` (`include/lockfree_queue.hpp`)

- Classic Vyukov bounded MPMC ring buffer: capacity must be a power of
  two, and each ring slot (`Cell`) carries its own `sequence` number
  alongside the data.
- Producers/consumers coordinate purely through per-slot sequence
  numbers plus a monotonically increasing `enqueue_pos_`/`dequeue_pos_`
  — there's no single shared "count" variable to contend on, and the
  sequence number naturally encodes which lap of the ring a slot is on,
  so there's no ABA hazard even though slots are reused.
- `push()`/`pop()` are non-blocking: they return `false` immediately on
  full/empty rather than spinning internally, so callers decide the
  retry/backoff policy (the demo and benchmark use `yield()`).

Both data structures are used together in the demo/benchmark by storing
`Message*` (pointers into the pool) in the queue — the pool owns the
memory, the queue only ever moves pointers.

## Project layout

```
lockfree_infra/
├── include/
│   ├── memory_pool.hpp      # lock-free fixed-size pool allocator
│   ├── lockfree_queue.hpp   # lock-free bounded MPMC ring buffer
│   └── message.hpp          # small POD message type used by demo/bench
├── src/main.cpp              # end-to-end producer/consumer demo
├── benchmark/benchmark.cpp   # lock-free vs mutex+new/delete baseline
├── tests/test_queue.cpp      # correctness + multithreaded stress tests
├── Makefile
└── README.md
```

## Building & running

Requires a C++17 compiler and `pthread`. No external dependencies (no
gtest, no CMake needed — plain `Makefile`).

```bash
make demo        # build + run the producer/consumer demo
make benchmark    # build + run lock-free vs mutex baseline
make test         # build + run the correctness/stress test suite
make tsan         # rerun tests under ThreadSanitizer
make clean
```

## Results

Measured on a 4-producer / 4-consumer workload (400,000 messages total),
`g++ -O2`, this container's CPU:

```
Lock-free (pool+queue):      throughput=   9,655,835 msgs/sec  p50=53.0 ns  p99=79.0 ns    p99.9=139.0 ns
Baseline (mutex+new/delete): throughput=   6,823,514 msgs/sec  p50=74.0 ns  p99=210.0 ns   p99.9=1552.0 ns

Speedup (throughput): 1.42x
Speedup (p99 latency): 2.66x
```

The throughput gap is real but modest at this thread count; the more
important number for a trading-infra context is the **tail latency**:
the mutex baseline's p99.9 is over 11x worse than the lock-free
pipeline's, because lock contention occasionally forces a thread to
sleep/reschedule, which shows up as an outlier. The lock-free design's
worst case stays close to its median — exactly the predictability that
matters for real-time systems. (Run `make benchmark` yourself — numbers
will vary by machine/core count.)

## Correctness

`tests/test_queue.cpp` covers:

- Single-threaded FIFO ordering and full/empty edge cases for the queue.
- Ring-buffer wraparound correctness.
- An 8-producer/8-consumer stress test pushing 160,000 uniquely tagged
  values through the queue, verifying **zero drops, zero duplicates,
  zero corruption**.
- Memory pool exhaustion/reuse behavior.
- An 8-thread stress test on the pool verifying no two live allocations
  ever alias the same slot.

All tests pass under a plain build and under **ThreadSanitizer**
(`make tsan`), which found zero data races.

## Known limitations / what I'd add next

- No cache-line padding around the queue's `enqueue_pos_`/`dequeue_pos_`
  — in a real latency-critical build these should be padded to avoid
  false sharing between producer and consumer threads.
- The pool is fixed-capacity (set at compile time via the `N` template
  parameter); a production version might support graceful backpressure
  or a fallback allocation path instead of spin-retrying on exhaustion.
- No NUMA-awareness; for multi-socket systems you'd want per-socket
  pools/queues.
