CXX := g++
CXXFLAGS := -std=c++17 -O2 -Wall -Wextra -pthread -Iinclude
SANITIZE_FLAGS := -fsanitize=thread -g -O1

.PHONY: all demo benchmark test tsan clean

all: demo benchmark test

demo: bin/demo
	./bin/demo

benchmark: bin/benchmark
	./bin/benchmark

test: bin/test_queue
	./bin/test_queue

# Run the test suite under ThreadSanitizer to catch data races /
# synchronization bugs that plain execution might not surface.
tsan: bin/test_queue_tsan
	./bin/test_queue_tsan

bin:
	mkdir -p bin

bin/demo: src/main.cpp include/memory_pool.hpp include/lockfree_queue.hpp include/message.hpp | bin
	$(CXX) $(CXXFLAGS) src/main.cpp -o bin/demo

bin/benchmark: benchmark/benchmark.cpp include/memory_pool.hpp include/lockfree_queue.hpp include/message.hpp | bin
	$(CXX) $(CXXFLAGS) benchmark/benchmark.cpp -o bin/benchmark

bin/test_queue: tests/test_queue.cpp include/memory_pool.hpp include/lockfree_queue.hpp | bin
	$(CXX) $(CXXFLAGS) tests/test_queue.cpp -o bin/test_queue

bin/test_queue_tsan: tests/test_queue.cpp include/memory_pool.hpp include/lockfree_queue.hpp | bin
	$(CXX) -std=c++17 $(SANITIZE_FLAGS) -Wall -Wextra -pthread -Iinclude tests/test_queue.cpp -o bin/test_queue_tsan

clean:
	rm -rf bin
