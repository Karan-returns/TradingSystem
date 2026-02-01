#pragma once

#include <queue>
#include <mutex>
#include <condition_variable>
#include <optional>
#include <chrono>

namespace orchestrator::common {

/**
 * Thread-safe queue manager for producer-consumer patterns.
 * Provides thread-safe push/pop operations with optional blocking support.
 * 
 * @tparam T Type of elements stored in the queue
 */
template<typename T>
class QueueManager {
public:
    /**
     * Constructor
     * 
     * @param maxSize Maximum queue size (0 = unlimited)
     */
    explicit QueueManager(size_t maxSize = 0);

    /**
     * Destructor
     */
    ~QueueManager();

    // Delete copy and move constructors
    QueueManager(const QueueManager&) = delete;
    QueueManager& operator=(const QueueManager&) = delete;
    QueueManager(QueueManager&&) = delete;
    QueueManager& operator=(QueueManager&&) = delete;

    /**
     * Push an item to the queue.
     * Thread-safe operation.
     * 
     * @param item Item to push
     * @return true if item was pushed, false if queue is full
     */
    bool push(const T& item);

    /**
     * Push an item to the queue (move version).
     * Thread-safe operation.
     * 
     * @param item Item to push (will be moved)
     * @return true if item was pushed, false if queue is full
     */
    bool push(T&& item);

    /**
     * Pop an item from the queue (non-blocking).
     * Thread-safe operation.
     * 
     * @return Optional containing the item if available, empty if queue is empty
     */
    std::optional<T> tryPop();

    /**
     * Pop an item from the queue (blocking).
     * Thread-safe operation. Blocks until an item is available.
     * 
     * @return Item from the queue
     */
    T pop();

    /**
     * Pop an item from the queue with timeout (blocking).
     * Thread-safe operation. Blocks until an item is available or timeout occurs.
     * 
     * @param timeout Timeout duration
     * @return Optional containing the item if available, empty if timeout occurred
     */
    template<typename Rep, typename Period>
    std::optional<T> popWithTimeout(const std::chrono::duration<Rep, Period>& timeout);

    /**
     * Get the current size of the queue.
     * Thread-safe operation.
     * 
     * @return Number of items in the queue
     */
    size_t size() const;

    /**
     * Check if the queue is empty.
     * Thread-safe operation.
     * 
     * @return true if queue is empty
     */
    bool empty() const;

    /**
     * Clear all items from the queue.
     * Thread-safe operation.
     */
    void clear();

    /**
     * Get the maximum queue size.
     * 
     * @return Maximum size (0 = unlimited)
     */
    size_t maxSize() const;

private:
    mutable std::mutex mutex_;
    std::condition_variable condition_;
    std::queue<T> queue_;
    size_t maxSize_;
};

} // namespace orchestrator::common

// Include implementation
#include "QueueManager.cpp"
