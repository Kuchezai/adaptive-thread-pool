#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace adaptive {

enum class Workload { General, Independent };

struct PoolStats {
    std::size_t liveThreads = 0;
    std::size_t parkedThreads = 0;
    std::size_t idleThreads = 0;
    std::size_t active = 0;
    std::size_t queued = 0;
    std::size_t completed = 0;
    std::size_t failed = 0;
    std::size_t rejected = 0;
    std::size_t peakThreads = 0;
    std::size_t peakActive = 0;
    std::size_t peakQueueSize = 0;
    std::size_t startFailures = 0;
};

class ThreadPool {
    using Task = std::function<void()>;
    using Clock = std::chrono::steady_clock;

    struct Slot {
        std::thread thread;
        std::condition_variable resume;
        bool parked = false;
    };

    struct Sample {
        static constexpr std::size_t window = 128;
        static constexpr auto timeLimit = std::chrono::microseconds(500);
        Clock::time_point start{};
        std::size_t remaining = 0;
        std::size_t submitted = 0;
    };

    const std::size_t minThreads;
    const std::chrono::milliseconds idleTimeout;
    const std::size_t maxQueueSize;
    const bool tuneParallelism;
    bool filling = false;
    Sample sample;
    std::vector<Slot> slots;
    std::queue<Task> tasks;
    mutable std::mutex mutex;
    std::condition_variable ready;
    std::condition_variable idle;
    bool closed = false;
    PoolStats stats;

    std::size_t freeThreads() const {
        return stats.liveThreads - stats.parkedThreads - stats.active;
    }

    void park(Slot& slot, std::unique_lock<std::mutex>& lock) {
        slot.parked = true;
        ++stats.parkedThreads;
        slot.resume.wait(lock, [&slot] { return !slot.parked; });
    }

    void unpark(Slot& slot) {
        slot.parked = false;
        --stats.parkedThreads;
        slot.resume.notify_one();
    }

    void activateWorker() {
        if (stats.parkedThreads > 0) {
            for (auto& slot : slots) {
                if (slot.parked) {
                    unpark(slot);
                    return;
                }
            }
        }
        if (stats.liveThreads == slots.size()) {
            return;
        }
        const auto index = stats.liveThreads;
        slots[index].thread = std::thread(&ThreadPool::worker, this, index);
        ++stats.liveThreads;
        stats.peakThreads = stats.liveThreads;
    }

    void adjustParallelism() {
        if (sample.remaining == 0) {
            sample.start = Clock::now();
            sample.remaining = Sample::window;
            sample.submitted = 0;
            return;
        }
        if (--sample.remaining != 0) {
            return;
        }
        const bool fast = Clock::now() - sample.start < Sample::timeLimit;
        const bool receiving = sample.submitted >= Sample::window / 2;
        const bool hasSpace = maxQueueSize - tasks.size() >= Sample::window;

        if (fast && receiving && hasSpace) {
            filling = true;
        } else if (filling) {
            filling = false;
            for (auto& slot : slots) {
                if (slot.parked && tasks.size() > freeThreads()) {
                    unpark(slot);
                }
            }
        }
    }

    void worker(std::size_t index) {
        const auto wakeUp = [this] { return closed || !tasks.empty(); };
        std::unique_lock lock(mutex);
        while (true) {
            if (filling && index >= minThreads && !closed) {
                park(slots[index], lock);
                continue;
            }
            if (!wakeUp()) {
                if (index < minThreads) {
                    ready.wait(lock, wakeUp);
                } else if (!ready.wait_for(lock, idleTimeout, wakeUp)) {
                    park(slots[index], lock);
                    continue;
                }
            }
            if (closed && tasks.empty()) {
                --stats.liveThreads;
                return;
            }
            Task task;
            task.swap(tasks.front());
            tasks.pop();
            ++stats.active;
            stats.peakActive = std::max(stats.peakActive, stats.active);
            lock.unlock();

            bool failed = false;
            try {
                task();
            } catch (...) {
                failed = true;
            }
            task = nullptr;

            lock.lock();
            --stats.active;
            if (failed) {
                ++stats.failed;
            } else {
                ++stats.completed;
            }
            if (tasks.empty() && stats.active == 0) {
                filling = false;
                sample = {};
                idle.notify_all();
            } else if (tuneParallelism && !closed) {
                adjustParallelism();
            }
        }
    }

public:
    ThreadPool(std::size_t minimum, std::size_t maximum,
               std::chrono::milliseconds timeout, std::size_t queueLimit,
               Workload workload = Workload::General)
        : minThreads(minimum), idleTimeout(timeout), maxQueueSize(queueLimit),
          tuneParallelism(workload == Workload::Independent && minimum < maximum),
          slots(maximum) {
        if (minimum == 0 || minimum > maximum || timeout.count() <= 0 || queueLimit == 0) {
            throw std::invalid_argument("Нужны 0 < min <= max, положительные таймаут и размер очереди");
        }
        try {
            std::lock_guard lock(mutex);
            for (std::size_t i = 0; i < minThreads; ++i) {
                activateWorker();
            }
        } catch (...) {
            shutdown();
            throw;
        }
    }

    bool enqueue(Task task) {
        bool notify;
        {
            std::lock_guard lock(mutex);
            if (closed || !task || tasks.size() >= maxQueueSize) {
                ++stats.rejected;
                return false;
            }
            tasks.push(std::move(task));
            if (tuneParallelism) {
                ++sample.submitted;
            }
            stats.peakQueueSize = std::max(stats.peakQueueSize, tasks.size());

            const auto free = freeThreads();
            notify = free > 0;
            if (!filling && tasks.size() > free) {
                try {
                    activateWorker();
                } catch (...) {
                    ++stats.startFailures;
                }
            }
        }
        if (notify) {
            ready.notify_one();
        }
        return true;
    }

    void waitIdle() {
        std::unique_lock lock(mutex);
        idle.wait(lock, [this] { return tasks.empty() && stats.active == 0; });
    }

    PoolStats getStats() const {
        std::lock_guard lock(mutex);
        auto snapshot = stats;
        snapshot.queued = tasks.size();
        snapshot.idleThreads = freeThreads();
        return snapshot;
    }

    void shutdown() {
        {
            std::lock_guard lock(mutex);
            if (closed) {
                return;
            }
            closed = true;
            for (auto& slot : slots) {
                if (slot.parked) {
                    unpark(slot);
                }
            }
        }
        ready.notify_all();
        for (auto& slot : slots) {
            if (slot.thread.joinable()) {
                slot.thread.join();
            }
        }
    }

    ~ThreadPool() {
        shutdown();
    }
};

}
