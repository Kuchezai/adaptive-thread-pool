CXX ?= c++
FLAGS = -std=c++17 -pthread -Wall -Wextra -Wpedantic

.PHONY: run bench

run: build/main
	./build/main

bench: build/benchmark
	./build/benchmark

build/benchmark: FLAGS += -O2

build/%: %.cpp thread_pool.hpp
	mkdir -p build
	$(CXX) $(FLAGS) $(CXXFLAGS) $< -o $@
