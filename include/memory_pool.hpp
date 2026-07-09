// memory_pool.hpp
//
// A fixed-capacity, lock-free memory pool allocator for objects of type T.
//
// Design
// ------
// The pool pre-allocates storage for N objects up front. Free slots are
// tracked with a lock-free singly-linked stack (a "Treiber stack") built
// on top of an *index* free-list rather than raw pointers. Using 32-bit
// indices packed together with a 32-bit ABA-guard counter into a single
// 64-bit word lets the whole stack operate with a single word-sized
// compare_exchange, which is lock-free on every mainstream 64-bit target
// (no need for a 128-bit / double-width CAS).
//
// alloc() and dealloc() are both wait-free-ish lock-free operations:
// they retry a CAS loop but never block on a mutex, never sleep, and
// never allocate/free memory dynamically after construction.
//
// This is the kind of allocator used to avoid touching malloc/free (and
// their internal locks) on a hot path -- e.g. handing out fixed-size
// message objects between producer and consumer threads in a trading
// system, where predictable, low-latency allocation matters more than
// general-purpose flexibility.

#pragma once

#include <atomic>
#include <cstdint>
#include <cstddef>
#include <new>
#include <type_traits>
#include <stdexcept>

template <typename T, std::size_t N>
class MemoryPool {
    static_assert(N > 0 && N < (1u << 31), "N must fit in 31 bits (index sentinel reserved)");

public:
    MemoryPool() noexcept {
        // Build the initial free list: 0 -> 1 -> 2 -> ... -> N-1 -> NIL
        for (std::size_t i = 0; i + 1 < N; ++i) {
            next_[i].store(static_cast<uint32_t>(i + 1), std::memory_order_relaxed);
        }
        next_[N - 1].store(NIL, std::memory_order_relaxed);
        head_.store(pack(0, 0), std::memory_order_relaxed);
        in_use_.store(0, std::memory_order_relaxed);
    }

    MemoryPool(const MemoryPool&) = delete;
    MemoryPool& operator=(const MemoryPool&) = delete;

    // Acquire raw, uninitialized storage for one T. Returns nullptr if the
    // pool is exhausted. Lock-free CAS retry loop.
    T* allocate() noexcept {
        uint64_t old_head = head_.load(std::memory_order_acquire);
        for (;;) {
            uint32_t idx = index_of(old_head);
            if (idx == NIL) {
                return nullptr; // pool exhausted
            }
            uint32_t next_idx = next_[idx].load(std::memory_order_relaxed);
            uint64_t new_head = pack(next_idx, tag_of(old_head) + 1);

            if (head_.compare_exchange_weak(old_head, new_head,
                                             std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
                in_use_.fetch_add(1, std::memory_order_relaxed);
                return slot_ptr(idx);
            }
            // old_head was updated by compare_exchange_weak on failure; retry.
        }
    }

    // Return raw storage previously obtained from allocate(). Does NOT run
    // T's destructor -- callers should destroy the object first (see
    // construct()/destroy() helpers below) if they used placement-new.
    void deallocate(T* ptr) noexcept {
        uint32_t idx = index_of_ptr(ptr);
        uint64_t old_head = head_.load(std::memory_order_acquire);
        for (;;) {
            next_[idx].store(index_of(old_head), std::memory_order_relaxed);
            uint64_t new_head = pack(idx, tag_of(old_head) + 1);
            if (head_.compare_exchange_weak(old_head, new_head,
                                             std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
                in_use_.fetch_sub(1, std::memory_order_relaxed);
                return;
            }
        }
    }

    // Convenience: allocate + placement-construct in one call.
    template <typename... Args>
    T* construct(Args&&... args) noexcept(std::is_nothrow_constructible<T, Args...>::value) {
        T* mem = allocate();
        if (!mem) return nullptr;
        return ::new (static_cast<void*>(mem)) T(std::forward<Args>(args)...);
    }

    // Convenience: destroy + deallocate in one call.
    void destroy(T* ptr) noexcept {
        if (!ptr) return;
        ptr->~T();
        deallocate(ptr);
    }

    std::size_t capacity() const noexcept { return N; }
    std::size_t in_use() const noexcept { return in_use_.load(std::memory_order_relaxed); }

private:
    static constexpr uint32_t NIL = 0xFFFFFFFFu;

    // storage_[i] holds raw bytes for slot i; next_[i] is the free-list link
    // for slot i when it is free (undefined/unused while the slot is live).
    alignas(T) unsigned char storage_[N][sizeof(T)];
    std::atomic<uint32_t> next_[N];
    std::atomic<uint64_t> head_;
    std::atomic<std::size_t> in_use_;

    static uint64_t pack(uint32_t idx, uint32_t tag) noexcept {
        return (static_cast<uint64_t>(tag) << 32) | static_cast<uint64_t>(idx);
    }
    static uint32_t index_of(uint64_t packed) noexcept {
        return static_cast<uint32_t>(packed & 0xFFFFFFFFu);
    }
    static uint32_t tag_of(uint64_t packed) noexcept {
        return static_cast<uint32_t>(packed >> 32);
    }

    T* slot_ptr(uint32_t idx) noexcept {
        return reinterpret_cast<T*>(&storage_[idx][0]);
    }
    uint32_t index_of_ptr(T* ptr) const noexcept {
        auto byte_ptr = reinterpret_cast<const unsigned char*>(ptr);
        auto base = reinterpret_cast<const unsigned char*>(&storage_[0][0]);
        return static_cast<uint32_t>((byte_ptr - base) / sizeof(T));
    }
};
