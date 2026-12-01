#pragma once

#include <condition_variable>
#include <cstddef>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <vector>

#include "common/status.h"

namespace dbrs {

// Bounded fixed-size worker thread pool with queue backpressure and clean shutdown.
class ThreadPool {
public:
    explicit ThreadPool(size_t num_threads, size_t max_queue_size = 0);
    ~ThreadPool();

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;
    ThreadPool(ThreadPool&&) = delete;
    ThreadPool& operator=(ThreadPool&&) = delete;

    // Submits a callable and returns a future for its result.
    // Blocks if max_queue_size > 0 and the queue is full until space opens or Shutdown() begins.
    // Throws std::runtime_error if the pool has been shut down.
    template <typename F, typename... Args>
    auto Submit(F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<F, Args...>> {
        using ReturnType = std::invoke_result_t<F, Args...>;

        auto task = std::make_shared<std::packaged_task<ReturnType()>>(
            std::bind(std::forward<F>(f), std::forward<Args>(args)...));
        std::future<ReturnType> result = task->get_future();

        Enqueue([task]() { (*task)(); });
        return result;
    }

    // Stops accepting new work, drains queued tasks, and joins all worker threads.
    void Shutdown();

    size_t num_threads() const { return workers_.size(); }
    size_t max_queue_size() const { return max_queue_size_; }
    bool is_stopped() const;

private:
    void Enqueue(std::function<void()> task);
    void WorkerLoop();

    size_t max_queue_size_;
    mutable std::mutex mutex_;
    std::mutex shutdown_mutex_;
    std::condition_variable cv_not_empty_;
    std::condition_variable cv_not_full_;
    std::queue<std::function<void()>> queue_;
    std::vector<std::thread> workers_;
    bool stopping_ = false;
};

}  // namespace dbrs
