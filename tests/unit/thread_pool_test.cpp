#include "common/thread_pool.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <stdexcept>
#include <thread>
#include <vector>

namespace dbrs {
namespace {

TEST(ThreadPoolTest, ExecutesAllSubmittedTasks) {
    ThreadPool pool(4, 32);
    std::atomic<int> counter{0};
    std::vector<std::future<int>> futures;

    for (int i = 0; i < 100; ++i) {
        futures.push_back(pool.Submit([&counter, i]() {
            counter.fetch_add(1, std::memory_order_relaxed);
            return i * 2;
        }));
    }

    for (int i = 0; i < 100; ++i) {
        EXPECT_EQ(futures[static_cast<size_t>(i)].get(), i * 2);
    }
    EXPECT_EQ(counter.load(), 100);
}

TEST(ThreadPoolTest, ExceptionsDoNotKillWorkerThreads) {
    ThreadPool pool(2, 8);
    auto f1 = pool.Submit([]() -> int {
        throw std::runtime_error("intentional failure");
    });
    auto f2 = pool.Submit([]() -> int {
        throw std::logic_error("another failure");
    });

    EXPECT_THROW(f1.get(), std::runtime_error);
    EXPECT_THROW(f2.get(), std::logic_error);

    // Workers should still be alive and execute subsequent tasks.
    std::vector<std::future<int>> ok_futures;
    for (int i = 0; i < 10; ++i) {
        ok_futures.push_back(pool.Submit([i]() { return i + 1; }));
    }
    for (int i = 0; i < 10; ++i) {
        EXPECT_EQ(ok_futures[static_cast<size_t>(i)].get(), i + 1);
    }
}

TEST(ThreadPoolTest, BoundedQueueAppliesBackpressure) {
    ThreadPool pool(1, 2);
    std::promise<void> gate_promise;
    std::shared_future<void> gate = gate_promise.get_future().share();
    std::promise<void> started_promise;
    auto started = started_promise.get_future();

    // Task 0 occupies the sole worker thread.
    auto t0 = pool.Submit([&]() {
        started_promise.set_value();
        gate.wait();
    });
    started.wait();

    // Tasks 1 and 2 fill the bounded queue of size 2.
    auto t1 = pool.Submit([]() { return 1; });
    auto t2 = pool.Submit([]() { return 2; });

    // Task 3 must block until Task 0 finishes and a queue slot opens.
    std::atomic<bool> t3_submitted{false};
    std::future<int> t3_future;
    std::thread producer([&]() {
        t3_future = pool.Submit([]() { return 3; });
        t3_submitted.store(true);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_FALSE(t3_submitted.load());

    gate_promise.set_value();
    producer.join();
    EXPECT_TRUE(t3_submitted.load());

    t0.get();
    EXPECT_EQ(t1.get(), 1);
    EXPECT_EQ(t2.get(), 2);
    EXPECT_EQ(t3_future.get(), 3);
}

TEST(ThreadPoolTest, ShutdownDrainsQueuedWorkAndRejectsNewWork) {
    ThreadPool pool(2, 16);
    std::atomic<int> completed{0};
    for (int i = 0; i < 20; ++i) {
        pool.Submit([&completed]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            completed.fetch_add(1);
        });
    }

    pool.Shutdown();
    EXPECT_TRUE(pool.is_stopped());
    EXPECT_EQ(completed.load(), 20);
    EXPECT_THROW(pool.Submit([]() { return 1; }), std::runtime_error);
}

}  // namespace
}  // namespace dbrs
