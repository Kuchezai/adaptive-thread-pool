#include "thread_pool.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <iomanip>
#include <iostream>
#include <thread>
#include <vector>

using adaptive::ThreadPool;
using namespace std::chrono_literals;

constexpr std::size_t minThreads = 2;
constexpr std::size_t maxThreads = 8;
using ThreadIds = std::array<std::thread::id, maxThreads>;

bool checkMillionTasks() {
    constexpr std::size_t count = 1'000'000;
    std::vector<std::atomic<unsigned>> runs(count);
    for (auto& counter : runs) {
        std::atomic_init(&counter, 0u);
    }

    ThreadPool pool(minThreads, maxThreads, 600ms, count, adaptive::Workload::Independent);
    for (std::size_t id = 0; id < count; ++id) {
        if (!pool.enqueue([&runs, id] { ++runs[id]; })) {
            std::cerr << "Пул отклонил задачу " << id << '\n';
            break;
        }
    }
    pool.waitIdle();

    const auto stats = pool.getStats();
    const auto once = std::count_if(runs.begin(), runs.end(), [](const auto& counter) {
        return counter.load() == 1;
    });
    std::cout << "Выполнено " << stats.completed << " из " << count
              << ", ровно один раз — " << once << '\n'
              << "Ошибок " << stats.failed << ", отклонено " << stats.rejected << '\n';
    return once == count && stats.completed == count && stats.failed == 0 &&
           stats.rejected == 0 && stats.queued == 0 && stats.active == 0;
}

void show(ThreadPool& pool, const char* stage) {
    const auto s = pool.getStats();
    for (std::size_t i = 0; i < maxThreads; ++i) {
        if (i < s.active) {
            std::cout << "█";
        } else if (i < s.active + s.idleThreads) {
            std::cout << "□";
        } else {
            std::cout << (i < s.liveThreads ? "▒" : "·");
        }
    }
    std::cout << std::setw(6) << s.liveThreads << std::setw(8) << s.active
              << std::setw(10) << s.idleThreads << std::setw(10) << s.parkedThreads
              << std::setw(9) << s.queued << std::setw(8) << s.completed
              << "   " << stage << std::endl;
}

bool waitFor(ThreadPool& pool, std::size_t active, std::size_t parked) {
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (std::chrono::steady_clock::now() < deadline) {
        const auto s = pool.getStats();
        if (s.liveThreads == maxThreads && s.active == active && s.parkedThreads == parked &&
            s.idleThreads == maxThreads - active - parked) {
            return true;
        }
        std::this_thread::sleep_for(5ms);
    }
    std::cerr << "Пул не достиг ожидаемого состояния за 2 секунды. Показываю фактическое\n";
    return false;
}

bool burst(ThreadPool& pool, std::size_t count, const char* stage, ThreadIds& ids) {
    std::promise<void> start;
    const auto signal = start.get_future().share();
    for (std::size_t i = 0; i < count; ++i) {
        const auto task = [signal, i, &ids] {
            if (i < maxThreads) {
                ids[i] = std::this_thread::get_id();
            }
            signal.wait();
            std::this_thread::sleep_for(150ms);
        };
        if (!pool.enqueue(task)) {
            break;
        }
    }
    const bool ready = waitFor(pool, maxThreads, 0);
    show(pool, stage);
    start.set_value();
    pool.waitIdle();
    std::sort(ids.begin(), ids.end());
    show(pool, "Партия завершена");
    return ready;
}

bool showParking() {
    constexpr std::size_t first = 24;
    constexpr std::size_t second = 16;
    ThreadIds firstIds{}, secondIds{};
    ThreadPool pool(minThreads, maxThreads, 600ms, 32);
    std::cout << "█ занят   □ свободен   ▒ припаркован   · нет потока\n"
              << "Потоки    Живы  Заняты  Свободны  Парковка  Очередь  Готово   Этап\n";
    show(pool, "Старт");
    const bool started = pool.getStats().idleThreads == minThreads;
    const bool firstReady = burst(pool, first, "Первая партия", firstIds);
    const bool parked = waitFor(pool, 0, maxThreads - minThreads);
    show(pool, "После 600 мс простоя");
    const bool secondReady = burst(pool, second, "Вторая партия", secondIds);
    pool.shutdown();
    show(pool, "Остановка");

    const auto s = pool.getStats();
    const bool reused = firstReady && parked && secondReady && firstIds == secondIds;
    if (reused) {
        std::cout << "Во второй партии работали те же " << maxThreads << " потоков\n";
    } else {
        std::cerr << "Повторное использование потоков не подтверждено\n";
    }
    std::cout << "Выполнено " << s.completed << ", ошибок " << s.failed
              << ", отклонено " << s.rejected << ". Пик потоков " << s.peakThreads << '\n';
    const bool stopped = s.liveThreads == 0 && s.parkedThreads == 0 && s.active == 0 && s.queued == 0;
    const bool done = s.completed == first + second && s.failed == 0 && s.rejected == 0;
    return started && reused && stopped && done;
}

int main() {
    std::cout << "Проверка 1 000 000 задач" << std::endl;
    if (!checkMillionTasks()) {
        return 1;
    }

    std::cout << "\nДемонстрация парковки потоков\n";
    return showParking() ? 0 : 1;
}
