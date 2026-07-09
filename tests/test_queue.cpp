// test_queue.cpp
//
// Dependency-free correctness tests (no gtest needed) for MemoryPool and
// LockFreeQueue:
//   1. Single-threaded sanity: FIFO order, full/empty edge cases.
//   2. Multi-threaded stress test: N producers each push M unique ints,
//      M consumers drain them; verify total count and that every value
//      was seen exactly once (no drops, no duplicates, no corruption).
//   3. Memory pool: exhaustion returns nullptr, dealloc makes slots
//      reusable, no two live allocations ever alias the same slot.

#include <atomic>
#include <cassert>
#include <cstdio>
#include <mutex>
#include <thread>
#include <unordered_set>
#include <vector>

#include "lockfree_queue.hpp"
#include "memory_pool.hpp"

static int g_failures = 0;
#define CHECK(cond) do { \
    if (!(cond)) { \
        std::printf("  FAILED: %s (line %d)\n", #cond, __LINE__); \
        ++g_failures; \
    } \
} while (0)

void test_queue_basic_fifo() {
    std::printf("test_queue_basic_fifo...\n");
    LockFreeQueue<int> q(8);
    CHECK(q.capacity() == 8);
    for (int i = 0; i < 8; ++i) CHECK(q.push(i));
    CHECK(q.push(999) == false); // full

    for (int i = 0; i < 8; ++i) {
        int out = -1;
        CHECK(q.pop(out));
        CHECK(out == i); // FIFO order preserved
    }
    int out;
    CHECK(q.pop(out) == false); // empty
}

void test_queue_wraparound() {
    std::printf("test_queue_wraparound...\n");
    LockFreeQueue<int> q(4);
    for (int round = 0; round < 100; ++round) {
        CHECK(q.push(round));
        int out = -1;
        CHECK(q.pop(out));
        CHECK(out == round);
    }
}

void test_queue_mpmc_stress() {
    std::printf("test_queue_mpmc_stress...\n");
    constexpr int NUM_PRODUCERS = 8;
    constexpr int NUM_CONSUMERS = 8;
    constexpr int PER_PRODUCER = 20000;
    constexpr uint64_t TOTAL = static_cast<uint64_t>(NUM_PRODUCERS) * PER_PRODUCER;

    LockFreeQueue<uint64_t> q(1 << 12);
    std::atomic<uint64_t> produced{0};
    std::atomic<bool> producers_done{false};

    std::vector<uint64_t> all_consumed;
    std::mutex consumed_mutex;

    auto producer = [&](int id) {
        for (int i = 0; i < PER_PRODUCER; ++i) {
            // Encode (producer_id, i) into a single unique uint64 so we can
            // verify no duplicates/drops across all producers combined.
            uint64_t value = (static_cast<uint64_t>(id) << 32) | static_cast<uint32_t>(i);
            while (!q.push(value)) std::this_thread::yield();
            produced.fetch_add(1, std::memory_order_relaxed);
        }
    };

    auto consumer = [&]() {
        std::vector<uint64_t> local;
        uint64_t value;
        for (;;) {
            if (q.pop(value)) {
                local.push_back(value);
            } else if (producers_done.load(std::memory_order_acquire) && q.size_approx() == 0) {
                break;
            } else {
                std::this_thread::yield();
            }
        }
        std::lock_guard<std::mutex> lk(consumed_mutex);
        all_consumed.insert(all_consumed.end(), local.begin(), local.end());
    };

    std::vector<std::thread> producers, consumers;
    for (int i = 0; i < NUM_CONSUMERS; ++i) consumers.emplace_back(consumer);
    for (int i = 0; i < NUM_PRODUCERS; ++i) producers.emplace_back(producer, i);
    for (auto& t : producers) t.join();
    producers_done.store(true, std::memory_order_release);
    for (auto& t : consumers) t.join();

    CHECK(produced.load() == TOTAL);
    CHECK(all_consumed.size() == TOTAL);

    std::unordered_set<uint64_t> unique_check(all_consumed.begin(), all_consumed.end());
    CHECK(unique_check.size() == TOTAL); // no duplicates, no corruption
}

void test_pool_basic() {
    std::printf("test_pool_basic...\n");
    MemoryPool<int, 4> pool;
    CHECK(pool.capacity() == 4);
    CHECK(pool.in_use() == 0);

    int* a = pool.allocate();
    int* b = pool.allocate();
    int* c = pool.allocate();
    int* d = pool.allocate();
    CHECK(a && b && c && d);
    CHECK(pool.in_use() == 4);

    int* e = pool.allocate();
    CHECK(e == nullptr); // exhausted

    pool.deallocate(b);
    CHECK(pool.in_use() == 3);

    int* f = pool.allocate();
    CHECK(f != nullptr); // slot reused
    CHECK(pool.in_use() == 4);

    pool.deallocate(a);
    pool.deallocate(c);
    pool.deallocate(d);
    pool.deallocate(f);
    CHECK(pool.in_use() == 0);
}

void test_pool_no_aliasing_under_concurrency() {
    std::printf("test_pool_no_aliasing_under_concurrency...\n");
    constexpr std::size_t CAPACITY = 64;
    constexpr int NUM_THREADS = 8;
    constexpr int ITERS = 20000;

    MemoryPool<std::atomic<int>, CAPACITY> pool;
    std::atomic<int> violations{0};

    auto worker = [&]() {
        for (int i = 0; i < ITERS; ++i) {
            // Use construct()/destroy() rather than allocate()/deallocate()
            // so the atomic<int> is properly placement-new'd (value 0)
            // before use and destroyed before the slot is recycled --
            // calling member functions on never-constructed storage is UB
            // even though atomics are trivially usable in practice.
            std::atomic<int>* slot;
            while ((slot = pool.construct(0)) == nullptr) std::this_thread::yield();
            // Mark slot as "owned" (0 -> 1); if any other thread already
            // has this exact slot live, this exchange would fail visibly.
            int expected = 0;
            if (!slot->compare_exchange_strong(expected, 1)) {
                violations.fetch_add(1, std::memory_order_relaxed);
            }
            pool.destroy(slot);
        }
    };

    std::vector<std::thread> threads;
    for (int i = 0; i < NUM_THREADS; ++i) threads.emplace_back(worker);
    for (auto& t : threads) t.join();

    CHECK(violations.load() == 0);
    CHECK(pool.in_use() == 0);
}

int main() {
    test_queue_basic_fifo();
    test_queue_wraparound();
    test_queue_mpmc_stress();
    test_pool_basic();
    test_pool_no_aliasing_under_concurrency();

    if (g_failures == 0) {
        std::printf("\nAll tests passed.\n");
        return 0;
    } else {
        std::printf("\n%d check(s) FAILED.\n", g_failures);
        return 1;
    }
}
