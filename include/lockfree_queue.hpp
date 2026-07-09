// lockfree_queue.hpp
//
// A bounded, lock-free multi-producer multi-consumer (MPMC) queue.
//
// This is Dmitry Vyukov's well-known ring-buffer design: each slot in the
// ring carries its own "sequence number" alongside the data, which lets
// producers and consumers coordinate on which slot is next without any
// single shared "size" counter and without ABA issues -- the sequence
// number itself encodes which "lap" around the ring a slot is on.
//
// Properties:
//  - Bounded capacity, fixed at construction (must be a power of two).
//  - Lock-free: no mutexes; progress is guaranteed for the system even if
//    an individual thread stalls between load and CAS.
//  - Safe for any number of concurrent producers and consumers.
//  - push()/pop() are non-blocking: they return false immediately if the
//    queue is full/empty instead of waiting.
//
// This queue only moves values of type T by copy/move -- it does not own
// heap memory for T itself, so pairing it with MemoryPool<T> (allocate a
// T*, push the pointer, pop the pointer, deallocate) keeps the whole
// pipeline free of malloc/free on the hot path.

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <type_traits>
#include <new>
#include <stdexcept>

template <typename T>
class LockFreeQueue {
public:
    explicit LockFreeQueue(std::size_t capacity_pow2)
        : mask_(capacity_pow2 - 1) {
        // Capacity must be a power of two so `pos & mask_` wraps cleanly.
        if (capacity_pow2 == 0 || (capacity_pow2 & (capacity_pow2 - 1)) != 0) {
            throw std::invalid_argument("LockFreeQueue capacity must be a power of two");
        }
        buffer_ = static_cast<Cell*>(::operator new[](sizeof(Cell) * capacity_pow2));
        for (std::size_t i = 0; i < capacity_pow2; ++i) {
            ::new (&buffer_[i]) Cell();
            buffer_[i].sequence.store(i, std::memory_order_relaxed);
        }
        enqueue_pos_.store(0, std::memory_order_relaxed);
        dequeue_pos_.store(0, std::memory_order_relaxed);
    }

    ~LockFreeQueue() {
        for (std::size_t i = 0; i <= mask_; ++i) {
            buffer_[i].~Cell();
        }
        ::operator delete[](buffer_);
    }

    LockFreeQueue(const LockFreeQueue&) = delete;
    LockFreeQueue& operator=(const LockFreeQueue&) = delete;

    // Returns false if the queue is currently full.
    bool push(const T& value) noexcept(std::is_nothrow_copy_constructible<T>::value) {
        return emplace(value);
    }
    bool push(T&& value) noexcept(std::is_nothrow_move_constructible<T>::value) {
        return emplace(std::move(value));
    }

    // Returns false if the queue is currently empty.
    bool pop(T& out) noexcept(std::is_nothrow_move_assignable<T>::value) {
        Cell* cell;
        std::size_t pos = dequeue_pos_.load(std::memory_order_relaxed);
        for (;;) {
            cell = &buffer_[pos & mask_];
            std::size_t seq = cell->sequence.load(std::memory_order_acquire);
            intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos + 1);

            if (diff == 0) {
                if (dequeue_pos_.compare_exchange_weak(pos, pos + 1,
                                                         std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                return false; // empty
            } else {
                pos = dequeue_pos_.load(std::memory_order_relaxed);
            }
        }
        out = std::move(cell->data);
        cell->sequence.store(pos + mask_ + 1, std::memory_order_release);
        return true;
    }

    std::size_t capacity() const noexcept { return mask_ + 1; }

    // Approximate size; only meaningful as a snapshot under concurrency.
    std::size_t size_approx() const noexcept {
        std::size_t e = enqueue_pos_.load(std::memory_order_relaxed);
        std::size_t d = dequeue_pos_.load(std::memory_order_relaxed);
        return e >= d ? (e - d) : 0;
    }

private:
    struct Cell {
        std::atomic<std::size_t> sequence;
        T data;
    };

    template <typename U>
    bool emplace(U&& value) {
        Cell* cell;
        std::size_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        for (;;) {
            cell = &buffer_[pos & mask_];
            std::size_t seq = cell->sequence.load(std::memory_order_acquire);
            intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos);

            if (diff == 0) {
                if (enqueue_pos_.compare_exchange_weak(pos, pos + 1,
                                                         std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                return false; // full
            } else {
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }
        cell->data = std::forward<U>(value);
        cell->sequence.store(pos + 1, std::memory_order_release);
        return true;
    }

    // Padding is omitted for brevity; in a latency-critical build you'd
    // add cache-line padding around enqueue_pos_/dequeue_pos_ to avoid
    // false sharing between producer and consumer threads.
    Cell* buffer_;
    const std::size_t mask_;
    std::atomic<std::size_t> enqueue_pos_;
    std::atomic<std::size_t> dequeue_pos_;
};
