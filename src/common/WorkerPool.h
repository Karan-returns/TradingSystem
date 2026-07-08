#pragma once

#include <atomic>
#include <condition_variable>
#include <functional>
#include <future>
#include <mutex>
#include <queue>
#include <thread>
#include <type_traits>
#include <vector>

namespace common {

/**
 * Fixed-size thread pool for dispatching work across worker threads.
 */
class WorkerPool {
public:
    using Task = std::function<void()>;

    explicit WorkerPool(size_t numThreads = std::thread::hardware_concurrency());
    ~WorkerPool();

    WorkerPool(const WorkerPool&) = delete;
    WorkerPool& operator=(const WorkerPool&) = delete;

    /**
     * Enqueue a task for execution.
     * @return false if the pool is stopped or the queue is full.
     */
    bool submit(Task task);

    template <typename F, typename... Args>
    auto submitWithFuture(F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<std::decay_t<F>, std::decay_t<Args>...>>;

    void stop();
    size_t threadCount() const;
    size_t pendingTasks() const;
    size_t maxQueueSize() const;
    bool isRunning() const;

private:
    void workerLoop();

    std::vector<std::thread> workers_;
    std::queue<Task> tasks_;
    mutable std::mutex mutex_;
    std::condition_variable condition_;
    std::atomic<bool> running_{true};
    std::atomic<size_t> pending_{0};
    size_t maxQueueSize_;
};

template <typename F, typename... Args>
auto WorkerPool::submitWithFuture(F&& f, Args&&... args)
    -> std::future<std::invoke_result_t<std::decay_t<F>, std::decay_t<Args>...>> {
    using ReturnType = std::invoke_result_t<std::decay_t<F>, std::decay_t<Args>...>;

    auto task = std::make_shared<std::packaged_task<ReturnType()>>(
        std::bind(std::forward<F>(f), std::forward<Args>(args)...));
    std::future<ReturnType> future = task->get_future();

    submit([task]() { (*task)(); });
    return future;
}

} // namespace common
