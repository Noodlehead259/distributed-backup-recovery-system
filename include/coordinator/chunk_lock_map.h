#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

namespace dbrs {

// Per-chunk mutex registry that serializes concurrent operations on the same chunk hash
// without holding a global lock during slow network RPCs.
// Unused chunk mutex entries are cleaned up automatically when the last guard releases.
class ChunkLockMap {
public:
    class Guard {
    public:
        explicit Guard(std::shared_ptr<std::mutex> mutex)
            : mutex_(std::move(mutex)), lock_(*mutex_) {}

        Guard(const Guard&) = delete;
        Guard& operator=(const Guard&) = delete;
        Guard(Guard&&) = delete;
        Guard& operator=(Guard&&) = delete;

    private:
        std::shared_ptr<std::mutex> mutex_;
        std::unique_lock<std::mutex> lock_;
    };

    Guard Acquire(const std::string& chunk_hash) {
        std::shared_ptr<std::mutex> chunk_mutex;
        {
            std::lock_guard<std::mutex> map_lock(map_mutex_);
            auto& weak = locks_[chunk_hash];
            chunk_mutex = weak.lock();
            if (!chunk_mutex) {
                chunk_mutex = std::shared_ptr<std::mutex>(
                    new std::mutex(), [this, chunk_hash](std::mutex* m) {
                        delete m;
                        std::lock_guard<std::mutex> cleanup_lock(map_mutex_);
                        auto it = locks_.find(chunk_hash);
                        if (it != locks_.end() && it->second.expired()) {
                            locks_.erase(it);
                        }
                    });
                weak = chunk_mutex;
            }
        }
        return Guard(std::move(chunk_mutex));
    }

    size_t ActiveLockCount() const {
        std::lock_guard<std::mutex> map_lock(map_mutex_);
        return locks_.size();
    }

private:
    mutable std::mutex map_mutex_;
    std::unordered_map<std::string, std::weak_ptr<std::mutex>> locks_;
};

}  // namespace dbrs
