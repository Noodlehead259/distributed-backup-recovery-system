#include "common/thread_pool.h"

#include <algorithm>

namespace dbrs {

ThreadPool::ThreadPool(size_t num_threads, size_t max_queue_size)
    : max_queue_size_(max_queue_size) {
    const size_t count = std::max<size_t>(1, num_threads);
    workers_.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        workers_.emplace_back(&ThreadPool::WorkerLoop, this);
    }
}

ThreadPool::~ThreadPool() {
    Shutdown();
}

void ThreadPool::Enqueue(std::function<void()> task) {
    std::unique_lock<std::mutex> lock(mutex_);
    if (max_queue_size_ > 0) {
        cv_not_full_.wait(lock, [this]() {
            return stopping_ || queue_.size() < max_queue_size_;
        });
    }
    if (stopping_) {
        throw std::runtime_error("ThreadPool is shutting down");
    }
    queue_.push(std::move(task));
    lock.unlock();
    cv_not_empty_.notify_one();
}

void ThreadPool::WorkerLoop() {
    while (true) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_not_empty_.wait(lock, [this]() {
                return stopping_ || !queue_.empty();
            });
            if (stopping_ && queue_.empty()) {
                return;
            }
            task = std::move(queue_.front());
            queue_.pop();
            if (max_queue_size_ > 0) {
                cv_not_full_.notify_one();
            }
        }
        task();
    }
}

void ThreadPool::Shutdown() {
    std::lock_guard<std::mutex> shutdown_lock(shutdown_mutex_);
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) {
            return;
        }
        stopping_ = true;
    }
    cv_not_empty_.notify_all();
    cv_not_full_.notify_all();

    for (std::thread& worker : workers_) {
        if (worker.joinable()) {
            worker.join();
        }
    }
}

bool ThreadPool::is_stopped() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return stopping_;
}

}  // namespace dbrs
