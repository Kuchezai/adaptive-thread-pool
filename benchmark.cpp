#include "thread_pool.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {
using Clock = std::chrono::steady_clock;
using Milliseconds = std::chrono::duration<double, std::milli>;
using Results = std::vector<std::uint64_t>;
constexpr std::size_t runs = 15;

struct Scenario {
    std::size_t tasks;
    unsigned iterations;
    unsigned sleepMs;
};

std::uint64_t work(std::size_t id, const Scenario& scenario) {
    if (scenario.sleepMs > 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(scenario.sleepMs));
    }
    std::uint64_t value = id + 1;
    for (unsigned i = 0; i < scenario.iterations; ++i) {
        value *= 1'664'525;
        value = (value << 7) | (value >> 57);
    }
    return value;
}

double measurePool(const Scenario& scenario, const Results& expected,
                   unsigned minThreads, unsigned maxThreads) {
    Results results(scenario.tasks);
    for (std::size_t id = 0; id < scenario.tasks; ++id) {
        results[id] = ~expected[id];
    }

    const auto start = Clock::now();
    adaptive::ThreadPool pool(minThreads, maxThreads, std::chrono::milliseconds(100),
                              scenario.tasks, adaptive::Workload::Independent);
    for (std::size_t id = 0; id < scenario.tasks; ++id) {
        const bool accepted = pool.enqueue([&results, &scenario, id] {
            results[id] = work(id, scenario);
        });
        if (!accepted) {
            throw std::runtime_error("Пул отклонил задачу");
        }
    }
    pool.shutdown();
    const double elapsed = Milliseconds(Clock::now() - start).count();

    if (results != expected) {
        throw std::runtime_error("Результаты пула и последовательного цикла различаются");
    }
    const auto stats = pool.getStats();
    if (stats.startFailures || stats.failed || stats.completed != scenario.tasks) {
        throw std::runtime_error("Ошибка запуска потока или выполнения задачи");
    }
    return elapsed;
}

double median(std::array<double, runs> samples) {
    std::sort(samples.begin(), samples.end());
    return samples[runs / 2];
}
}

int main() {
    const unsigned workers = std::clamp(std::thread::hardware_concurrency(), 1u, 4u);
    const Scenario scenarios[] = {
        {4096, 16, 0}, {4096, 1024, 0}, {4096, 16'384, 0}, {32, 0, 5}, {1'000'000, 1024, 0}
    };
    std::cout << "Потоков в фиксированном пуле — " << workers
              << ", в адаптивном — от 1 до " << workers << ". Медиана по " << runs << " запускам\n"
              << "Итерации и сон указаны на одну задачу, время — на всю партию\n"
              << "  Задач | Итераций | Сон, мс | Цикл, мс | Фиксированный, мс | Адаптивный, мс"
              << " | Адаптивный быстрее фиксированного\n";

    for (const auto& scenario : scenarios) {
        std::array<double, runs> serial{}, fixed{}, adaptiveTimes{};
        std::size_t wins = 0;
        for (std::size_t run = 0; run < runs; ++run) {
            Results expected(scenario.tasks);
            const auto start = Clock::now();
            for (std::size_t id = 0; id < scenario.tasks; ++id) {
                expected[id] = work(id, scenario);
            }
            serial[run] = Milliseconds(Clock::now() - start).count();

            if (run % 2 == 0) {
                fixed[run] = measurePool(scenario, expected, workers, workers);
                adaptiveTimes[run] = measurePool(scenario, expected, 1, workers);
            } else {
                adaptiveTimes[run] = measurePool(scenario, expected, 1, workers);
                fixed[run] = measurePool(scenario, expected, workers, workers);
            }
            if (adaptiveTimes[run] < fixed[run]) {
                ++wins;
            }
        }

        std::cout << std::setw(7) << scenario.tasks << " | " << std::setw(8) << scenario.iterations
                  << " | " << std::setw(7) << scenario.sleepMs << " | " << std::fixed
                  << std::setprecision(3) << std::setw(8) << median(serial) << " | "
                  << std::setw(17) << median(fixed) << " | " << std::setw(14) << median(adaptiveTimes)
                  << " | " << wins << " из " << runs << '\n';
    }
}
