// benchmark.cpp
//
// Compares the lock-free MemoryPool + LockFreeQueue pipeline against a
// naive baseline that uses `new`/`delete` for allocation and a
// std::mutex-guarded std::queue for message passing. Same workload, same
// thread counts -- only the synchronization primitive differs.
//
// Reports throughput (messages/sec) and per-operation latency
// percentiles (p50/p99/p99.9) for the push+pop round trip, sampled from
// one designated producer/consumer pair while all other threads run the
// same workload in the background to create realistic contention.

#include <atomic>
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

#include "memory_pool.hpp"
#include "lockfree_queue.hpp"
#include "message.hpp"

using Clock = std::chrono::high_resolution_clock;

struct BenchResult {
    double throughput_msgs_per_sec = 0.0;
    double p50_ns = 0.0;
    double p99_ns = 0.0;
    double p999_ns = 0.0;
};

static BenchResult summarize(std::vector<double>& latencies_ns, double elapsed_sec, uint64_t total_msgs) {
    BenchResult r;
    r.throughput_msgs_per_sec = total_msgs / elapsed_sec;
    if (!latencies_ns.empty()) {
        std::sort(latencies_ns.begin(), latencies_ns.end());
        auto pct = [&](double p) {
            std::size_t idx = static_cast<std::size_t>(p * (latencies_ns.size() - 1));
            return latencies_ns[idx];
        };
        r.p50_ns = pct(0.50);
        r.p99_ns = pct(0.99);
        r.p999_ns = pct(0.999);
    }
    return r;
}

// ---------------------------------------------------------------------
// Lock-free pipeline
// ---------------------------------------------------------------------
BenchResult run_lockfree(int num_producers, int num_consumers, int msgs_per_producer) {
    constexpr std::size_t QUEUE_CAPACITY = 1 << 16; // power of two, generously sized
    MemoryPool<Message, 1 << 16> pool; // pool capacity fixed as a template param
    LockFreeQueue<Message*> queue(QUEUE_CAPACITY);

    std::atomic<uint64_t> produced{0}, consumed{0};
    std::atomic<bool> producers_done{false};
    std::vector<double> sample_latencies;
    std::mutex sample_mutex;

    auto producer = [&](int id, bool sample) {
        std::vector<double> local_samples;
        for (int i = 0; i < msgs_per_producer; ++i) {
            auto t0 = Clock::now();
            Message* msg;
            while ((msg = pool.allocate()) == nullptr) std::this_thread::yield();
            msg->symbol_id = static_cast<uint32_t>(id);
            msg->price = 100.0 + i * 0.01;
            msg->quantity = 100;
            while (!queue.push(msg)) std::this_thread::yield();
            if (sample) {
                auto t1 = Clock::now();
                local_samples.push_back(std::chrono::duration<double, std::nano>(t1 - t0).count());
            }
            produced.fetch_add(1, std::memory_order_relaxed);
        }
        if (sample) {
            std::lock_guard<std::mutex> lk(sample_mutex);
            sample_latencies.insert(sample_latencies.end(), local_samples.begin(), local_samples.end());
        }
    };

    auto consumer = [&]() {
        Message* msg;
        for (;;) {
            if (queue.pop(msg)) {
                pool.destroy(msg);
                consumed.fetch_add(1, std::memory_order_relaxed);
            } else if (producers_done.load(std::memory_order_acquire) && queue.size_approx() == 0) {
                break;
            } else {
                std::this_thread::yield();
            }
        }
    };

    std::vector<std::thread> producers, consumers;
    auto start = Clock::now();
    for (int i = 0; i < num_consumers; ++i) consumers.emplace_back(consumer);
    for (int i = 0; i < num_producers; ++i) producers.emplace_back(producer, i, i == 0);
    for (auto& t : producers) t.join();
    producers_done.store(true, std::memory_order_release);
    for (auto& t : consumers) t.join();
    auto end = Clock::now();

    double elapsed = std::chrono::duration<double>(end - start).count();
    return summarize(sample_latencies, elapsed, produced.load());
}

// ---------------------------------------------------------------------
// Baseline: mutex + std::queue + new/delete
// ---------------------------------------------------------------------
BenchResult run_baseline(int num_producers, int num_consumers, int msgs_per_producer) {
    std::queue<Message*> q;
    std::mutex q_mutex;
    std::atomic<uint64_t> produced{0}, consumed{0};
    std::atomic<bool> producers_done{false};
    std::vector<double> sample_latencies;
    std::mutex sample_mutex;

    auto producer = [&](int id, bool sample) {
        std::vector<double> local_samples;
        for (int i = 0; i < msgs_per_producer; ++i) {
            auto t0 = Clock::now();
            Message* msg = new Message();
            msg->symbol_id = static_cast<uint32_t>(id);
            msg->price = 100.0 + i * 0.01;
            msg->quantity = 100;
            {
                std::lock_guard<std::mutex> lk(q_mutex);
                q.push(msg);
            }
            if (sample) {
                auto t1 = Clock::now();
                local_samples.push_back(std::chrono::duration<double, std::nano>(t1 - t0).count());
            }
            produced.fetch_add(1, std::memory_order_relaxed);
        }
        if (sample) {
            std::lock_guard<std::mutex> lk(sample_mutex);
            sample_latencies.insert(sample_latencies.end(), local_samples.begin(), local_samples.end());
        }
    };

    auto consumer = [&]() {
        for (;;) {
            Message* msg = nullptr;
            {
                std::lock_guard<std::mutex> lk(q_mutex);
                if (!q.empty()) {
                    msg = q.front();
                    q.pop();
                }
            }
            if (msg) {
                delete msg;
                consumed.fetch_add(1, std::memory_order_relaxed);
            } else {
                std::lock_guard<std::mutex> lk(q_mutex);
                bool empty = q.empty();
                if (producers_done.load(std::memory_order_acquire) && empty) break;
                if (!empty) continue;
                std::this_thread::yield();
            }
        }
    };

    std::vector<std::thread> producers, consumers;
    auto start = Clock::now();
    for (int i = 0; i < num_consumers; ++i) consumers.emplace_back(consumer);
    for (int i = 0; i < num_producers; ++i) producers.emplace_back(producer, i, i == 0);
    for (auto& t : producers) t.join();
    producers_done.store(true, std::memory_order_release);
    for (auto& t : consumers) t.join();
    auto end = Clock::now();

    double elapsed = std::chrono::duration<double>(end - start).count();
    return summarize(sample_latencies, elapsed, produced.load());
}

static void print_result(const char* label, const BenchResult& r) {
    std::printf("%-28s throughput=%12.0f msgs/sec  p50=%8.1f ns  p99=%9.1f ns  p99.9=%9.1f ns\n",
                label, r.throughput_msgs_per_sec, r.p50_ns, r.p99_ns, r.p999_ns);
}

int main(int argc, char** argv) {
    int num_producers = 4;
    int num_consumers = 4;
    int msgs_per_producer = 100000;

    std::printf("Config: %d producers, %d consumers, %d msgs/producer (%d total)\n\n",
                num_producers, num_consumers, msgs_per_producer,
                num_producers * msgs_per_producer);

    auto lf = run_lockfree(num_producers, num_consumers, msgs_per_producer);
    print_result("Lock-free (pool+queue):", lf);

    auto base = run_baseline(num_producers, num_consumers, msgs_per_producer);
    print_result("Baseline (mutex+new/delete):", base);

    std::printf("\nSpeedup (throughput): %.2fx\n",
                lf.throughput_msgs_per_sec / base.throughput_msgs_per_sec);
    std::printf("Speedup (p99 latency): %.2fx\n", base.p99_ns / lf.p99_ns);

    (void)argc; (void)argv;
    return 0;
}
