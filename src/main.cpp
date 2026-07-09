// main.cpp
//
// Minimal end-to-end demo: several producer threads pull Message objects
// from a lock-free MemoryPool, push pointers to them through a
// LockFreeQueue, and several consumer threads pop, "process", and return
// them to the pool. No locks anywhere in the hot path.

#include <atomic>
#include <chrono>
#include <cstdio>
#include <thread>
#include <vector>

#include "memory_pool.hpp"
#include "lockfree_queue.hpp"
#include "message.hpp"

constexpr std::size_t POOL_CAPACITY = 4096;
constexpr std::size_t QUEUE_CAPACITY = 4096; // must be power of two
constexpr int NUM_PRODUCERS = 4;
constexpr int NUM_CONSUMERS = 4;
constexpr int MESSAGES_PER_PRODUCER = 50000;

int main() {
    MemoryPool<Message, POOL_CAPACITY> pool;
    LockFreeQueue<Message*> queue(QUEUE_CAPACITY);

    std::atomic<uint64_t> produced{0};
    std::atomic<uint64_t> consumed{0};
    std::atomic<bool> producers_done{false};
    std::atomic<uint64_t> alloc_failures{0};

    auto producer = [&](int id) {
        for (int i = 0; i < MESSAGES_PER_PRODUCER; ++i) {
            Message* msg = nullptr;
            // Spin briefly if the pool is momentarily exhausted -- in a
            // real system you'd size the pool for worst-case in-flight
            // messages so this is rare.
            while ((msg = pool.allocate()) == nullptr) {
                alloc_failures.fetch_add(1, std::memory_order_relaxed);
                std::this_thread::yield();
            }
            msg->symbol_id = static_cast<uint32_t>(id);
            msg->price = 100.0 + i * 0.01;
            msg->quantity = 100;
            msg->timestamp_ns = static_cast<uint64_t>(
                std::chrono::high_resolution_clock::now().time_since_epoch().count());

            while (!queue.push(msg)) {
                std::this_thread::yield(); // queue momentarily full
            }
            produced.fetch_add(1, std::memory_order_relaxed);
        }
    };

    auto consumer = [&]() {
        Message* msg = nullptr;
        for (;;) {
            if (queue.pop(msg)) {
                // "process" the message
                volatile double touch = msg->price * msg->quantity;
                (void)touch;
                pool.destroy(msg);
                consumed.fetch_add(1, std::memory_order_relaxed);
            } else if (producers_done.load(std::memory_order_acquire) &&
                       queue.size_approx() == 0) {
                break;
            } else {
                std::this_thread::yield();
            }
        }
    };

    std::vector<std::thread> producers, consumers;
    auto start = std::chrono::high_resolution_clock::now();

    for (int i = 0; i < NUM_CONSUMERS; ++i) consumers.emplace_back(consumer);
    for (int i = 0; i < NUM_PRODUCERS; ++i) producers.emplace_back(producer, i);

    for (auto& t : producers) t.join();
    producers_done.store(true, std::memory_order_release);
    for (auto& t : consumers) t.join();

    auto end = std::chrono::high_resolution_clock::now();
    double secs = std::chrono::duration<double>(end - start).count();

    std::printf("Produced: %llu  Consumed: %llu\n",
                (unsigned long long)produced.load(), (unsigned long long)consumed.load());
    std::printf("Pool allocation retries (transient full): %llu\n",
                (unsigned long long)alloc_failures.load());
    std::printf("Pool objects still in use (should be 0): %zu\n", pool.in_use());
    std::printf("Elapsed: %.4f s  |  Throughput: %.0f msgs/sec\n",
                secs, produced.load() / secs);

    return 0;
}
