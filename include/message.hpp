// message.hpp
//
// A small fixed-size POD-like struct standing in for a market-data tick /
// order message. Kept trivially copyable so the memory pool and queue
// benchmarks measure allocator/queue overhead, not the cost of copying
// something complicated.

#pragma once

#include <cstdint>

struct Message {
    uint32_t symbol_id = 0;
    double price = 0.0;
    uint32_t quantity = 0;
    uint64_t timestamp_ns = 0;
};
