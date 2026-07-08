#include "WorkerPool.h"

#include <algorithm>

namespace common {

WorkerPool::WorkerPool(size_t numThreads)
    : maxQueueSize_(10000) {
    if (numThreads == 0) {
        numThreads = 1;
    }

    workers_.reserve(numThreads);
    for (size_t i = 0; i < numThreads; ++i) {
        workers_.emplace_back(&WorkerPool::workerLoop, this);
    }
}

WorkerPool::~WorkerPool() {
    stop();
}

bool WorkerPool::submit(Task task) {
    if (!task) {
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_.load()) {
            return false;
        }
        if (tasks_.size() >= maxQueueSize_) {
            return false;
        }
        tasks_.push(std::move(task));
        ++pending_;
    }

    condition_.notify_one();
    return true;
}

void WorkerPool::stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_.exchange(false)) {
            return;
        }
    }

    condition_.notify_all();

    for (std::thread& worker : workers_) {
        if (worker.joinable()) {
            worker.join();
        }
    }
    workers_.clear();
}

size_t WorkerPool::threadCount() const {
    return workers_.size();
}

size_t WorkerPool::pendingTasks() const {
    return pending_.load();
}

size_t WorkerPool::maxQueueSize() const {
    return maxQueueSize_;
}

bool WorkerPool::isRunning() const {
    return running_.load();
}

void WorkerPool::workerLoop() {
    while (true) {
        Task task;

        {
            std::unique_lock<std::mutex> lock(mutex_);
            condition_.wait(lock, [this]() {
                return !running_.load() || !tasks_.empty();
            });

            if (!running_.load() && tasks_.empty()) {
                return;
            }

            if (tasks_.empty()) {
                continue;
            }

            task = std::move(tasks_.front());
            tasks_.pop();
        }

        if (task) {
            task();
            pending_.fetch_sub(1);
        }
    }
}

} // namespace common
